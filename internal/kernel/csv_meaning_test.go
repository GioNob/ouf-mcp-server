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
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"strings"
	"testing"
)

func TestCSVMeaningAcrossCursors(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, i, store := csvSearchFixture(t)
	id := store.draft.AnalysisID
	for n := range 24 {
		item := analysis.TableReviewItem{Ordinal: n, Name: fmt.Sprintf("campo_%02d", n), Disposition: analysis.TableDisposition{Kind: "EXCLUDE"}}
		if n%3 == 0 {
			ref := uuid.NewString()
			if n == 0 {
				ref = strings.Repeat("x", 256)
			}
			o := analysis.CSVMeaningOption{TermRef: "urn:fixture:prop", AssessRef: ref, CSVMeaningText: analysis.CSVMeaningText{Label: fmt.Sprintf("Nome %d", n), Definition: fmt.Sprintf("D%02d ", n) + strings.Repeat("città ", 20), FromCatalog: true}}
			item.Disposition = analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{o}}
		}
		store.items = append(store.items, item)
	}
	for _, after := range []int{-1, 7, 15, 22} {
		cursor := ""
		if after >= 0 {
			cursor = s.tableCursor(store.scope, id, "", tableDraftView, store.draft.Revision, after, analysis.BatchMaxItems)
		}
		result := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, i, id, tableDraftView, cursor)
		if result.IsError {
			t.Fatal(after, result.StructuredContent)
		}
		if raw, _ := json.Marshal(result); strings.Contains(string(raw), "fromCatalog") {
			t.Fatal("checkpoint metadata in chat")
		}
		next := result.Meta[batchNextMeta].(nextstep.Object)
		if next["reasonCode"] != analysis.CSVMeaningRequired {
			t.Fatal(after, next)
		}
		opt := next["alternatives"].([]nextstep.Object)[0]
		msg := opt["userMessage"].(string)
		args := opt["arguments"].(nextstep.Object)
		changes := args["decisions"].([]nextstep.Object)
		if len(changes) != analysis.BatchMaxItems || len([]rune(msg)) > 400 {
			t.Fatal(after, len(changes), msg)
		}
		for k, change := range changes {
			n := k * 3
			item := store.items[n]
			o := item.Disposition.MeaningOptions[0]
			if change["ordinal"] != n || change["assessRef"] != analysis.MeaningHandle(o.AssessRef) || !strings.Contains(msg, item.Name) || !strings.Contains(msg, o.Label) || !strings.Contains(msg, o.Definition[:3]) {
				t.Fatal(after, n, change, msg)
			}
			change["reason"] = "Confermato sulla fonte"
		}
		changes[2]["action"] = "EXCLUDE"
		delete(changes[2], "assessRef")
		raw, _ := json.Marshal(args)
		var input nextstep.Object
		if json.Unmarshal(raw, &input) != nil || !validBatchDecisionEnvelope(input, raw) || !s.valid("source.analysis.decide", input) {
			t.Fatal("mixed decisions rejected", string(raw))
		}
	}
}

func TestCSVMeaningLegacyDiscoveryPrivacy(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, i, store := csvSearchFixture(t)
	const secret = "RSSMRA80A01H501U"
	c := &analysis.TableCandidate{Origin: analysis.TableCandidateRef{RequestID: uuid.NewString()}, TableAssessment: analysis.TableAssessment{AssessRef: "urn:fit", Verdict: "FIT"}}
	o := analysis.CSVMeaningOption{TermRef: "urn:id", AssessRef: "urn:fit", CSVMeaningText: analysis.CSVMeaningText{Label: "Sede", Definition: secret}}
	store.items = []analysis.TableReviewItem{{Name: "luogo", Disposition: analysis.TableDisposition{Kind: "CANDIDATE", Preferred: c, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{o}}}}
	coord := analysis.Coordinator{Store: store}
	id := store.draft.AnalysisID
	for _, request := range []string{c.Origin.RequestID, ""} {
		c.Origin.RequestID = request
		c.ReasonCodes = []string{secret, "EXACT_LABEL"}
		for _, result := range []*mcp.CallToolResult{s.readTableMCP(ctx, coord, i, id, tableDraftView, ""), s.readTableDetail(ctx, coord, i, id, 0, "")} {
			body, _ := json.Marshal(result)
			if result.IsError || strings.Contains(string(body), secret) || !strings.Contains(string(body), "Sede") {
				t.Fatal("unsafe or missing meaning")
			}
		}
		if c.ReasonCodes[0] != secret || store.items[0].Disposition.MeaningOptions[0].Definition != secret {
			t.Fatal("projection modified the saved evidence")
		}
	}
}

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
	if len(options) != 2 {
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
	var publications []*analysis.PublishedMatch
	for n := range 6 {
		p := *pub
		p.SemanticID += fmt.Sprint(n)
		p.RevisionID = uuid.NewString()
		publications = append(publications, &p)
		pub := &p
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
			pub := publications[n]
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
				item.Disposition = analysis.TableDisposition{Kind: "PUBLISHED", ReasonCode: analysis.CSVMeaningChosen, Publication: publications[n]}
				chosen++
			}
			store.draft.Revision++
			cursor = ""
		case "ANALYSIS_NEXT_PAGE":
			cursor = next["arguments"].(nextstep.Object)["cursor"].(string)
		case "CSV_PLAN_REQUIRED":
			if chosen != 6 || pages != 1 {
				t.Fatal(chosen, pages)
			}
			return
		default:
			t.Fatal(next)
		}
	}
	t.Fatal("plan never offered")
}

func TestCSVReopenEnvelope(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, _, _, store := csvSearchFixture(t)
	reject := nextstep.Object{"ordinal": 0, "action": "REOPEN", "reason": "Non è il titolo del volume."}
	adopt := nextstep.Object{"ordinal": 1, "action": "ADOPT", "assessRef": "urn:proof", "reason": "È il nome del curatore."}
	args := nextstep.Object{"analysisId": store.draft.AnalysisID, "batchId": uuid.NewString(), "expectedRevision": 3, "commandKey": uuid.NewString(), "decisions": []any{reject, adopt}}
	check := func(want bool) {
		t.Helper()
		raw, _ := json.Marshal(args)
		var input nextstep.Object
		if err := json.Unmarshal(raw, &input); err != nil {
			t.Fatal(err)
		}
		if validBatchDecisionEnvelope(input, raw) != want {
			t.Errorf("envelope, want %v for %v", want, reject)
		}
		if s.valid("source.analysis.decide", input) != want {
			t.Errorf("tool schema, want %v for %v", want, reject)
		}
	}
	check(true)
	reject["assessRef"] = "urn:proof"
	check(false)
	delete(reject, "assessRef")
	reject["reason"] = " "
	check(false)
	delete(reject, "reason")
	check(false)
	delete(reject, "ordinal")
	reject["reason"] = "Rifiuto"
	check(false)
}
