package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// The ordinary test ledger is single-threaded. Serialize only its transactions.
type columnBridge struct {
	tableAdoptionBridge
	lock sync.Mutex
}

func (b *columnBridge) Reserve(ctx context.Context, r orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.Ledger.Reserve(ctx, r)
}
func (b *columnBridge) Dispatch(ctx context.Context, id uuid.UUID, h string, d time.Duration, n int64) error {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.Ledger.Dispatch(ctx, id, h, d, n)
}
func (b *columnBridge) Reconcile(ctx context.Context, id uuid.UUID, c orchestration.Cost, o orchestration.AttemptOutcome) error {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.Ledger.Reconcile(ctx, id, c, o)
}
func (b *columnBridge) Execute(_ context.Context, r orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	return b.execute(r)
}

func columnRun(t *testing.T, count int) (Coordinator, pipelineStore, orchestration.Identity, context.Context, *columnBridge) {
	t.Helper()
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.ColumnMeaningSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	b := d.Start.CSV
	if !manifest.ColumnMeaningEnabled() {
		t.Fatal("disabled")
	}
	b.ColumnMeaningRule = columnRule
	src := previewObject(b.Source)
	proj := src["projection"].(csvObject)
	for n := len(items); n < count; n++ {
		name := fmt.Sprintf("c%d", n)
		for _, section := range []csvObject{proj, src["observed"].(csvObject)} {
			cols := section["columns"].(csvObject)
			cols[name] = cols[items[0].Name]
		}
		proj["header"] = append(proj["header"].([]any), name)
		items = append(items, TableReviewItem{Ordinal: n, Name: name})
	}
	src["schemaHash"], _ = rowHash(csvObject{"schemaVersion": src["schemaVersion"], "projection": proj})
	b.Pin.ProfileHash, _ = rowHash(src)
	b.Source, _ = json.Marshal(src)
	d.Start.Profile.ColumnCount = len(items)
	if err := b.Validate(i.TenantID, d.Start.Profile); err != nil {
		t.Fatal("fixture", err)
	}
	for k := range items {
		items[k].Search = TableWorkState{PublishedSearch: true}
		items[k].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: CSVLocalMiss}
		items[k].InvalidCount = new(int64)
	}
	i.Scopes = append(i.Scopes, "ouf.semantic.search")
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := new(columnBridge)
	bridge.decision = orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	store := pipelineStore{&liveStore{draft: d, items: items}}
	service := &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}
	return Coordinator{Store: store, Manifest: snap, Service: service}, store, i, ctx, bridge
}

func columnReply(q columnRequest, rows []columnResult) orchestration.GatewayResponse {
	return liveResponse(csvObject{"contract": columnContract, "publicationSetId": q.Publication, "ruleVersion": columnRule, "results": rows})
}

func TestColumnMeaningTwentyByFive(t *testing.T) {
	c, store, i, ctx, b := columnRun(t, 20)
	d := store.draft
	pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	var batches []int
	var running, peak atomic.Int32
	calls := make([]int, 20)
	var mutex sync.Mutex
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.CapabilityID {
		case "ouf.semantic.search.batch":
			var q columnRequest
			if json.Unmarshal(r.Arguments, &q) != nil || q.Contract != columnContract || q.Limit != 5 || q.Depth != 3 || q.Publication != pub.PublicationSetID || q.Class != d.RowClass.ClassRef {
				t.Error("wrong query")
			}
			batches = append(batches, len(q.Intents))
			rows := make([]columnResult, len(q.Intents))
			for n, in := range q.Intents {
				rows[n] = columnResult{ID: in.ID, Complete: true, State: "PROPOSALS"}
				for k := range 5 {
					path := []string{fmt.Sprintf("urn:test:r%d", k), pub.SemanticID}
					rows[n].Hits = append(rows[n].Hits, columnHit{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Path: path, Score: 100 - k, Label: "Proposta", Reasons: []string{"LINK_LABEL"}, Reader: textReader})
				}
			}
			return columnReply(q, rows), nil
		case "ouf.semantic.discovery.assess":
			var in TableAssessInput
			if json.Unmarshal(r.Arguments, &in) != nil || in.Candidate.TermRef != pub.RevisionID || in.Target.Transform.ID != textReader {
				t.Error("wrong assessment")
			}
			n := in.Target.Ordinal
			mutex.Lock()
			k := calls[n]
			calls[n]++
			mutex.Unlock()
			if !slices.Equal(in.Target.Path, []string{fmt.Sprintf("urn:test:r%d", k), pub.SemanticID}) {
				t.Error("out of order", n, k)
			}
			live := running.Add(1)
			for old := peak.Load(); live > old; old = peak.Load() {
				if peak.CompareAndSwap(old, live) {
					break
				}
			}
			time.Sleep(40 * time.Millisecond)
			running.Add(-1)
			active := map[string]PublishedMatch{pub.SemanticID: pub}
			a := liveAssessment(d.RowClass.ClassRef, pub.SemanticID, active)
			hop := liveAssessment("urn:test:node", in.Target.Path[0], nil)
			hop.Terms[1].Role, hop.Terms[0].Role = "LINK", "RANGE_CLASS"
			a.Terms = []CSVTerm{a.Terms[0], hop.Terms[1], hop.Terms[0], a.Terms[1]}
			return liveResponse(a), nil
		default:
			t.Error("unexpected operation")
			return orchestration.GatewayResponse{}, ErrProfile
		}
	}
	start := time.Now()
	for turn := range 12 {
		changed, err := c.AdvanceCSVSearch(ctx, i, "sum", store.draft)
		if !changed || err != nil {
			t.Fatal("advance", turn, err)
		}
		p := restartPipeline(t, store.draft.RowClass.Pipeline)
		store.draft.RowClass.Pipeline = p
		if p.Retry.Stop != "" || time.Now().Before(p.Retry.Due) {
			t.Fatal("paused", p.Retry.Stop, p.Journal.CatalogReads, p.Journal.CatalogChecks)
		}
		if !p.Pending() {
			break
		}
	}
	elapsed := time.Since(start)
	p := store.draft.RowClass.Pipeline
	t.Logf("batches %v, assessments %d, peak %d, duration %v", batches, p.Journal.CatalogChecks, peak.Load(), elapsed)
	if p.Pending() || len(p.Columns) != 20 || !slices.Equal(batches, []int{8, 8, 4}) || peak.Load() < 2 || peak.Load() > 8 || elapsed > 4*time.Second || p.Journal.CatalogChecks != 100 {
		t.Fatal("bounded assessment")
	}
	for n, s := range p.Columns {
		if calls[n] != 5 || len(s.Fits) != 5 || store.items[n].Disposition.ReasonCode != CSVMeaningRequired {
			t.Fatal("lost offer", n)
		}
		for k, f := range s.Fits {
			if f.Search == nil || f.Search.Score != 100-k || len(f.Search.Reasons) != 1 || f.Search.Explanation == "" || f.Label != "Proposta" || f.Search.PathLabel != fmt.Sprintf("r%d → Proposta", k) || len(f.Path) != 1 {
				t.Fatal("lost path", n, k)
			}
		}
	}
}
