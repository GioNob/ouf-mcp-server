package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type tableWorkerFixtureStore struct {
	TableWorkerStore
	recorded TableWork
	busy     bool
}

func (s *tableWorkerFixtureStore) BeginTableDispatch(_ context.Context, job TableWork, _ string, _ time.Time) error {
	s.recorded = job
	if s.busy {
		return ErrBatchDispatchBudget
	}
	return nil
}
func (s *tableWorkerFixtureStore) TableProfileSummary(context.Context, TableWork) ([]TableWorkItem, error) {
	return []TableWorkItem{{Ordinal: 0, Name: "Istituto"}}, nil
}

type tableWorkerFixtureGateway struct {
	BatchMandateGateway
	view     BatchMandateView
	requests int
	response orchestration.GatewayResponse
}

func (g *tableWorkerFixtureGateway) Read(context.Context, BatchMandateKey) (BatchMandateView, error) {
	return g.view, nil
}
func (g *tableWorkerFixtureGateway) Dispatch(_ context.Context, in BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	g.requests++
	if in.Operation != TableRowClasses && in.Operation != "semantic.discovery.status" {
		panic(in.Operation)
	}
	return g.response, "", nil
}

func TestTableWorkerHoursLongOutageAndRevocation(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	catalog := strings.Repeat("a", 64)
	t.Setenv(TableCatalogSetting, catalog)
	now := time.Now().UTC()
	first := now
	id := strings.Repeat("b", 64)
	signed := BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: id, ExpiresAtMs: now.Add(72 * time.Hour).UnixMilli()}
	m := BatchMandate{StartRef: uuid.NewString(), Ref: signed.Ref, Generation: 1, Version: 1, State: "ACTIVE"}
	raw, _ := json.Marshal(struct {
		BatchMandateView
		StartRef string
	}{signed, m.StartRef})
	m.Binding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	g := &tableWorkerFixtureGateway{view: signed, response: orchestration.GatewayResponse{
		Problem:    &orchestration.Problem{Status: http.StatusServiceUnavailable, Code: "SEM_ROW_CLASSES_UNAVAILABLE"},
		RetryAfter: "10800",
	}}
	store := new(tableWorkerFixtureStore)
	job := TableWork{Start: BatchStart{ID: id, Mandate: m}, CatalogHash: catalog, Lease: now.Add(BatchLease),
		Columns: []TableWorkItem{{Ordinal: -1, State: TableWorkState{Stage: TableRowClasses}}}}
	worker := BatchWorker{Manifest: snapshot, Mandates: g, Now: func() time.Time { return now }}
	t.Run("FrameMaintenance", func(t *testing.T) {
		const request = "f61504c7-839c-4654-82dc-d25ad6323324"
		gateway := &tableWorkerFixtureGateway{view: signed, response: orchestration.GatewayResponse{Status: 200, RetryAfter: "90", Body: []byte(`{"requestId":"` + request + `","state":"FAILED","recoveryState":"BLOCKED","errorCode":"SEM_DISCOVERY_FRAME_NOT_DRAINED"}`)}}
		w, work := worker, job
		w.Mandates = gateway
		work.Columns = []TableWorkItem{{State: TableWorkState{Stage: BatchStatus, RequestID: request, Intent: "test", Reformulations: 1, Started: first, Attempts: 3}}}
		before := string(csvRemote(work, work.Columns[0], nil, "test"))
		results, err := w.tableWork(t.Context(), store, work, BatchLimits{})
		if err != nil || len(results) != 1 {
			t.Fatal(err, results)
		}
		r := results[0]
		if r.BlockCode != "" || r.State.Stage != BatchRequest || r.State.RequestID != "" || r.Due.Before(now.Add(90*time.Second)) || r.State.Reformulations != 1 || r.State.Attempts != 4 || r.State.Intent != "test" {
			t.Fatal(r)
		}
		work.Columns[0].State = r.State
		if string(csvRemote(work, work.Columns[0], nil, "test")) == before {
			t.Fatal("reused closed request")
		}
	})
	for range 7 {
		job.Lease = now.Add(BatchLease)
		result, err := worker.tableWork(t.Context(), store, job, BatchLimits{})
		if err != nil || len(result) != 1 || result[0].BlockCode != "" || result[0].Due.Before(now.Add(3*time.Hour)) {
			t.Fatal(result, err)
		}
		job.Columns[0].State = result[0].State
		if !job.Columns[0].State.Started.Equal(first) {
			t.Fatalf("budget reset: %v", job.Columns[0].State)
		}
		now = result[0].Due
		// Replace the worker, keeping only the persisted stage, clock and attempts.
		worker = BatchWorker{Manifest: snapshot, Mandates: g, Now: func() time.Time { return now }}
	}
	g.view.State = "REVOKED"
	g.view.Version++
	job.Lease = now.Add(BatchLease)
	revoked, err := worker.tableWork(t.Context(), store, job, BatchLimits{})
	if err != nil || revoked[0].BlockCode != "MANDATE_REVOKED" || g.requests != 7 {
		t.Fatal(revoked, err, g.requests)
	}
	g.view = signed
	now = first.Add(48 * time.Hour)
	job.Lease = now.Add(BatchLease)
	exhausted, err := worker.tableWork(t.Context(), store, job, BatchLimits{})
	if err != nil || exhausted[0].BlockCode != "" || exhausted[0].Due.Before(now.Add(3*time.Hour)) || g.requests != 8 {
		t.Fatal(exhausted, err, g.requests)
	}
	now = exhausted[0].Due
	job.Lease = now.Add(BatchLease)
	store.busy = true
	res, err := worker.tableWork(t.Context(), store, job, BatchLimits{})
	if err != nil || len(res) != 1 || res[0].BlockCode != "" || !res[0].Due.Equal(now.Add(15*time.Minute)) || g.requests != 8 {
		t.Fatal("provider allowance closed the job", res, err)
	}

}

func TestTableAssessmentPrecedesResidualAndBindsOrdinal(t *testing.T) {
	now := time.Now()
	pub := &PublishedMatch{SemanticID: "urn:property", SemanticVersion: "1"}
	item := TableWorkItem{Ordinal: 13, State: TableWorkState{Stage: TableAssess,
		Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}}
	job := TableWork{ClassRef: "urn:class"}
	fit, _ := json.Marshal(TableAssessment{Verdict: "FIT", AssessRef: "urn:assessment:13", BindingHash: strings.Repeat("c", 64),
		ExpiresAt: now.Add(time.Hour), Evidence: []json.RawMessage{json.RawMessage(`"verified-range"`)}})
	got := tableAssessResult(job, item, fit, now)
	if got.Ordinal != 13 || got.Disposition.Kind != "PUBLISHED" || !got.Due.IsZero() {
		t.Fatal(got)
	}
	incompatible := tableAssessResult(job, item, []byte(`{"verdict":"INCOMPATIBLE","reasonCodes":["RANGE_MISMATCH"]}`), now)
	if incompatible.State.Stage != BatchRequest || incompatible.Due.IsZero() {
		t.Fatal(incompatible)
	}
}
