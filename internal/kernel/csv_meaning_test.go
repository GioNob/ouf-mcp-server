package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestCSVMeaningLargePage(t *testing.T) {
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return uuid.NewString() }}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Phase: "DRAFT", Revision: 6, Counts: analysis.TableCounts{Total: 2}, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
	item := analysis.TableItem{Name: "test", RemainingAttempts: 2, Disposition: analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired}}
	for n := range 8 {
		item.Disposition.MeaningOptions = append(item.Disposition.MeaningOptions, analysis.CSVMeaningOption{TermRef: strings.Repeat("a", 2048), AssessRef: strings.Repeat("b", 2047) + string(rune('a'+n)), CSVMeaningText: analysis.CSVMeaningText{Label: strings.Repeat("è", 90), Definition: strings.Repeat("è", 130)}})
	}
	d.Items = []analysis.TableItem{item}
	s := workflowServer{}
	page, err := s.packTablePage(d, 1, func(int) string { return strings.Repeat("x", 280) }, func(p analysis.TableDraft) bool { return batchFits(tableBody(p), e.CSVMeaningDecision(p)) })
	if err != nil || len(page.Items) != 1 || len(page.Items[0].Disposition.MeaningOptions) != 8 {
		t.Fatal(err)
	}
}
func TestCSVMeaningPage(t *testing.T) {
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return uuid.NewString() }}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Phase: "DRAFT", Revision: 6, Counts: analysis.TableCounts{Total: 2}, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
	for n := range 2 {
		d.Items = append(d.Items, analysis.TableItem{Ordinal: n, RemainingAttempts: 2, Disposition: analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{{TermRef: "urn:term", AssessRef: "urn:fit", CSVMeaningText: analysis.CSVMeaningText{Label: "nome", Definition: "Nome completo"}}}}})
	}
	step := e.CSVMeaningDecision(d)
	if step["action"] != "BLOCKED" || step["actor"] != "AGENT" || !batchFits(tableBody(d), step) {
		t.Fatal(step)
	}
	options := step["alternatives"].([]nextstep.Object)
	hint := options[1]["userMessage"].(string)
	if !strings.Contains(hint, "1–3 parole") || !strings.Contains(hint, "256 byte") {
		t.Error("missing intent limits", hint)
	}
	if len(options) != 3 {
		t.Fatal(options)
	}
	for _, option := range options {
		args := option["arguments"].(nextstep.Object)
		changes := args["decisions"].([]nextstep.Object)
		if len(changes) != 2 {
			t.Fatal(changes)
		}
		for n, change := range changes {
			change["reason"] = "Motivo verificato sulla fonte"
			switch change["action"] {
			case "ADOPT":
				change["assessRef"] = d.Items[n].Disposition.MeaningOptions[0].AssessRef
			case "REFORMULATE":
				change["intent"] = "altra ricerca"
			case "EXCLUDE":
			default:
				t.Fatal(change)
			}
		}
		raw, _ := json.Marshal(args)
		var input nextstep.Object
		if json.Unmarshal(raw, &input) != nil || !validBatchDecisionEnvelope(input, raw) {
			t.Fatal(string(raw))
		}
	}
}

// Simulate saving only the changed columns and applying the offered choices.
type meaningPageStore struct {
	*csvStore
	writes int
}

func (s *meaningPageStore) SaveCSVMeanings(_ context.Context, _ analysis.Scope, _ string, d analysis.TableDraft, ordinals []int) error {
	s.writes++
	for _, n := range ordinals {
		s.items[n].Disposition = d.Items[n].Disposition
	}
	s.draft.Revision++
	return nil
}

func TestCSVMeaningPagesWithConfirmedAbsence(t *testing.T) {
	server, ctx, i, base := csvSearchFixture(t)
	store := &meaningPageStore{csvStore: base}
	// A pinned publication without a label is reviewable by definition.
	i.Scopes = []string{"ouf.semantic.search"}
	coord := analysis.Coordinator{Store: store, Service: &orchestration.Service{}, Manifest: &manifest.Snapshot{}}
	pub := &analysis.PublishedMatch{SemanticID: "urn:term", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: uuid.NewString()}
	store.draft.Start.CSV.Pin.Catalog.PublicationSetID = pub.PublicationSetID
	for n := range 6 {
		candidate := &analysis.TableCandidate{TermRef: pub.SemanticID, Origin: analysis.TableCandidateRef{TermRef: pub.RevisionID}, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "urn:fit"}}
		store.items = append(store.items, analysis.TableReviewItem{Ordinal: n, Name: fmt.Sprintf("campo_%d", n), Disposition: analysis.TableDisposition{Kind: "CANDIDATE", Preferred: candidate, ReasonCode: analysis.CSVMeaningLookup}})
	}
	id := store.draft.AnalysisID
	cursor := ""
	pages, chosen := 0, 0
	for range 20 {
		d, err := store.ReadTableDraft(ctx, store.scope, id, "", "", -1, 6, 0)
		if err != nil {
			t.Fatal(err)
		}
		for n := range d.Items {
			d.Items[n].Sources = []analysis.TableWorkOption{{TermRef: pub.SemanticID, Publication: pub, Meaning: &analysis.CSVMeaningText{Label: "Etichetta assente · urn:term", Definition: "Nome ufficiale"}}}
		}
		d, err = coord.CheckCSVMeanings(ctx, i, "", d)
		if err != nil || store.writes != 1 || d.Revision != store.draft.Revision {
			t.Fatal(err, store.writes, d.Revision)
		}
		result := server.readTableMCP(ctx, coord, i, id, tableDraftView, cursor)
		if result.IsError {
			t.Fatal(result.StructuredContent)
		}
		next := result.Meta[batchNextMeta].(nextstep.Object)
		switch next["reasonCode"] {
		case analysis.CSVMeaningRequired:
			pages++
			args := next["alternatives"].([]nextstep.Object)[0]["arguments"].(nextstep.Object)
			if args["expectedRevision"] != d.Revision {
				t.Fatal(args)
			}
			for _, change := range args["decisions"].([]nextstep.Object) {
				n := change["ordinal"].(int)
				item := &store.items[n]
				if change["action"] != "ADOPT" || item.Disposition.ReasonCode != analysis.CSVMeaningRequired {
					t.Fatal(change)
				}
				item.Disposition = analysis.TableDisposition{Kind: "PUBLISHED", ReasonCode: analysis.CSVMeaningChosen, Publication: pub}
				chosen++
			}
			store.draft.Revision++
			cursor = ""
		case "ANALYSIS_NEXT_PAGE":
			cursor = next["arguments"].(nextstep.Object)["cursor"].(string)
		case "CSV_PLAN_REQUIRED":
			if chosen != 6 || pages < 2 {
				t.Fatal(chosen, pages)
			}
			return
		default:
			t.Fatal(next)
		}
	}
	t.Fatal("plan never offered")
}
