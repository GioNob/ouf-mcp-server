package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type interruptedJourney struct{ pipelineJourney }

func (s interruptedJourney) SaveCSVMeanings(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, changed []int) error {
	if err := s.pipelineJourney.SaveCSVMeanings(ctx, scope, sum, d, changed); err != nil {
		return err
	}
	// Lose the response after commit. No more calls are allowed on this revision.
	return analysis.ErrConflict
}

// Holds one owner call until the caller's own deadline interrupts it.
type heldGateway struct {
	next interface {
		Execute(context.Context, orchestration.GatewayRequest, time.Duration) (orchestration.GatewayResponse, error)
	}
	calls, hold int
}

func (g *heldGateway) Execute(ctx context.Context, in orchestration.GatewayRequest, d time.Duration) (orchestration.GatewayResponse, error) {
	g.calls++
	if g.calls == g.hold {
		<-ctx.Done()
		return orchestration.GatewayResponse{}, ctx.Err()
	}
	return g.next.Execute(ctx, in, d)
}

// Each SaveCSVMeanings in pipelineJourney round trips the private journal.
// Count actual owner calls, including any repeats after a checkpoint.
func TestPipelineDenseCatalog(t *testing.T) {
	for _, mode := range []string{"immediate", "bridge", "restart", "quota", "cut", "stalled"} {
		t.Run(mode, func(t *testing.T) { denseCatalog(t, mode) })
	}
}

func denseCatalog(t *testing.T, mode string) {
	for _, setting := range []string{manifest.CSVMissingTermsSetting, manifest.RowModelSetting, manifest.RowModelV2Setting, analysis.FileUnitBatchSetting} {
		t.Setenv(setting, "true")
	}
	t.Setenv("OUF_MCP_CSV_LINK_MAX_DEPTH", "3")
	type obj = nextstep.Object
	const (
		thing  = "http://www.w3.org/2002/07/owl#Thing"
		hub    = "urn:kiln:Chamber"
		near   = "urn:kiln:heat"
		far    = "urn:kiln:glaze"
		best   = "urn:kiln:z"
		alt    = "urn:kiln:a"
		bridge = "urn:kiln:slot"
	)
	table := journeyWithColumns(t, "tutti", []journeyColumn{{"calore", "", 5, 0}, {"smalto", "", 7, 0}, {"ignoto", "", 4, 0}})
	store, owner, i := pipelineJourney{table.store}, table.owner, table.identity
	root := store.draft.RowClass.ClassRef
	i.Scopes = append(i.Scopes, "ouf.semantic.search")
	store.start.Authority = analysis.BatchAuthorityBinding(i)
	store.draft.Start.Authority = store.start.Authority
	ctx := analysis.WithBatchMandateGateway(t.Context(), pathMandate{&mandateTestIssuer{}, store.csvStore})
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	c := analysis.Coordinator{Manifest: snap, Store: store, Service: table.svc}
	if mode == "restart" {
		c.Store = interruptedJourney{store}
	}
	pages := map[string][]obj{}
	targets := map[string]string{}
	term := func(id, label, domain, target string) obj {
		pub := analysis.PublishedMatch{SemanticID: id, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: owner.pin.Catalog.PublicationSetID}
		owner.active[id] = pub
		kind, def := "PROPERTY", obj{"domainRefs": []string{domain}}
		if target != "" {
			kind = "RELATIONSHIP"
			def["rangeRefs"] = []string{target}
			targets[id] = target
		}
		return obj{"semantic_id": id, "semantic_version": pub.SemanticVersion, "revision_id": pub.RevisionID, "publication_set_id": pub.PublicationSetID, "artifact_type": kind, "status": "ACTIVE", "label": obj{"it": label}, "definition": def}
	}
	for k := range 38 {
		pages[root] = append(pages[root], term(fmt.Sprintf("urn:kiln:e%d", k), "altro", root, fmt.Sprintf("urn:kiln:C%d", k)))
	}
	universal := term(best, "calore", thing, hub)
	pages[root] = append(pages[root], term(alt, "ambiente", root, hub), universal)
	const kiln = "urn:kiln:Tile"
	pages[hub] = []obj{term(bridge, "supporto", hub, kiln), term("urn:kiln:back", "ritorno", hub, root), term("urn:kiln:any", "oggetto", hub, thing), universal}
	for k := range 11 {
		pages[hub] = append(pages[hub], term(fmt.Sprintf("urn:kiln:d%d", k), "vicino", hub, fmt.Sprintf("urn:kiln:D%d", k)))
	}
	heat, glaze := term(near, "calore", hub, ""), term(far, "smalto", kiln, "")
	pages[hub] = append(pages[hub], heat)
	pages[kiln] = []obj{glaze, term("urn:kiln:extra", "calore", kiln, "")}
	seeds := map[string][]obj{"calore": {heat, universal}, "smalto": {glaze}}
	if mode == "bridge" {
		// Only one link names the heading. The property is visible
		// exclusively on the class page and both links are compatible.
		seeds["calore"] = []obj{universal}
		heat["label"] = obj{"it": "temperatura"}
		slices.Reverse(pages[root])
	}
	var domains, checks []string
	reads := 0
	table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var a obj
		if err := json.Unmarshal(r.Arguments, &a); err != nil {
			t.Fatal(err)
		}
		switch r.CapabilityID {
		case "ouf.semantic.search":
			reads++
			if domain, ok := a["domain"].(string); ok {
				domains = append(domains, domain)
				return batchDecisionOwnerReply(append([]obj{}, pages[domain]...))
			}
			return batchDecisionOwnerReply(append([]obj{}, seeds[a["q"].(string)]...))
		case "ouf.semantic.discovery.assess":
			path := a["target"].(obj)["path"].([]any)
			checks = append(checks, fmt.Sprint(path))
			proof := owner.assess(path[len(path)-1].(string))
			terms := proof.Terms[:1:1]
			for _, rel := range path[:len(path)-1] {
				id := rel.(string)
				edge, dest := owner.assess(id).Terms[1], owner.assess(targets[id]).Terms[1]
				edge.Role, edge.ArtifactType = "LINK", "RELATIONSHIP"
				dest.Role, dest.ArtifactType = "RANGE_CLASS", "CLASS"
				terms = append(terms, edge, dest)
			}
			proof.Terms = append(terms, proof.Terms[1])
			return batchDecisionOwnerReply(proof)
		}
		return owner.execute(r)
	})
	switch mode {
	case "cut":
		table.svc.Gateway = &heldGateway{next: table.svc.Gateway, hold: 10}
	case "stalled":
		table.svc.Gateway = &heldGateway{next: table.svc.Gateway, hold: 1}
	}
	advances, limit := 0, 6
	if mode == "restart" {
		limit = 65
	}
	var last string
	for advances < limit {
		before := reads + len(checks)
		advances++
		// Exercise a caller cutoff before the owner's own deadline. A
		// separate stalled case lets the individual owner call expire.
		pass := ctx
		var cancel context.CancelFunc
		if mode == "cut" {
			pass, cancel = context.WithTimeout(ctx, 10*time.Second)
		}
		changed, err := c.AdvanceCSVSearch(pass, i, "sum", store.draft)
		if cancel != nil {
			cancel()
		}
		p := store.draft.RowClass.Pipeline
		if mode == "restart" {
			if err != analysis.ErrConflict || reads+len(checks)-before > 1 {
				t.Fatal("crossed a failed fence", err)
			}
		} else if err != nil || !changed {
			t.Fatal(advances, err)
		}
		if p == nil || p.Retry.Stop != "" {
			t.Fatal("stopped", advances)
		}
		if mode == "stalled" {
			// Nothing completed in the whole window: this is an owner outage.
			if p.Retry.Attempts != 1 || !p.Retry.Due.After(time.Now()) {
				t.Fatal("stalled owner without backoff", p.Retry)
			}
			return
		}
		if p.Retry.Attempts != 0 || p.Retry.Due.After(time.Now()) {
			t.Fatal("the window's own cut was charged to the owner", p.Retry)
		}
		if p.Stage == 5 {
			progress := p.Progress()
			if progress == last || !strings.Contains(progress, "su 3") || !strings.Contains(progress, "Senza proposta") {
				t.Fatal(progress)
			}
			last = progress
		}
		if mode == "quota" && advances == 1 {
			if reads == 0 || reads >= 55 {
				t.Fatal("expected a partial visit", reads)
			}
			p.Journal.CatalogReads = 256
			continue
		}
		if mode == "quota" {
			if reads+len(checks)-before != len(checks) || p.Journal.CatalogReads != 256 || p.Stage != 6 {
				t.Fatal("quota bypass", reads, p.Stage)
			}
			if !p.Columns[1].Truncated || !p.Columns[2].Truncated || len(p.Columns[0].Fits) != 2 {
				t.Fatal("partial result lost or reported as complete")
			}
			return
		}
		if p.Stage >= 6 {
			break
		}
	}
	t.Logf("advances=%d reads=%d classes=%d assessments=%v", advances, reads, len(domains), checks)
	if mode != "restart" && advances > 5 || len(domains) != 52 || reads > 52+len(store.items) || domains[0] != root || domains[1] != hub || domains[40] != kiln {
		t.Fatalf("unexpected traversal %v", domains)
	}
	slices.Sort(domains)
	if slices.Contains(domains, thing) || len(slices.Compact(domains)) != 52 {
		t.Fatal("repeated or universal class")
	}
	want := []string{fmt.Sprint([]string{best, near}), fmt.Sprint([]string{alt, near}), fmt.Sprint([]string{best, bridge, far}), fmt.Sprint([]string{alt, bridge, far})}
	p := store.draft.RowClass.Pipeline
	if p.Stage != 6 || p.Journal.CatalogReads != reads || p.Journal.CatalogChecks != 4 || len(p.Walk.Queue) != 52 || len(p.Columns[0].Fits) != 2 || len(p.Columns[1].Fits) != 2 || len(p.Columns[2].Fits) != 0 {
		t.Fatal("incorrect checkpoint", p.Stage)
	}
	if !slices.Equal(checks, want) {
		t.Fatalf("assessed %v, want %v", checks, want)
	}
}
