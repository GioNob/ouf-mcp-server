package nextstep

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVMeaningExplicitExclusion(t *testing.T) {
	e := csvTestEngine(t)
	v := analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired}
	d := analysis.TableDraft{Items: []analysis.TableItem{{Name: "luogo", Ordinal: 3, Disposition: v}, {Name: "sede", Ordinal: 7, Disposition: v}}}
	d.Items[1].Disposition.MeaningOptions = []analysis.CSVMeaningOption{{AssessRef: "urn:fit", CSVMeaningText: analysis.CSVMeaningText{Label: "Comune"}}}
	for _, limit := range [][]int{nil, {2}, {1}} {
		step := e.CSVMeaningDecision(d, limit...)
		opt := step["alternatives"].([]Object)[0]
		msg := strings.ToLower(opt["userMessage"].(string))
		for _, word := range []string{"nessuna di queste", "esclus", "pubblicazione", "riapr", "luogo"} {
			if !strings.Contains(msg, word) {
				t.Errorf("missing %q in %s", word, msg)
			}
		}
		if args, ok := opt["arguments"].(Object); ok {
			decisions, _ := args["decisions"].([]Object)
			for _, change := range decisions {
				if change["action"] == "EXCLUDE" || change["ordinal"] != 7 {
					t.Error("implicit exclusion", change)
				}
			}
		}
	}
}

func TestCSVSearchExhaustionOptions(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: analysis.CSVSearchIncomplete, Index: 3}
	if err := json.Unmarshal([]byte(`{"Frontier":{"Ordinal":3,"Renewals":4,"Outcome":"CSV_LINK_SEARCH_INCOMPLETE"}}`), j); err != nil {
		t.Fatal(err)
	}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: "12345678-1234-4123-8123-123456789012", Revision: 7, Terms: j, Items: []analysis.TableItem{{Name: "luogo", Ordinal: 3}}}
	step := e.CSVTermAlternatives(d)
	msg := step["userMessage"].(string)
	for _, word := range []string{"candidat", "esclud", "significato", "luogo"} {
		if !strings.Contains(msg, word) {
			t.Error(word, msg)
		}
	}
	if step["alternatives"] == nil {
		t.Fatal("no way out")
	}
}

func TestCSVMeaningWithoutLabel(t *testing.T) {
	disp := analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{{TermRef: "urn:term", AssessRef: "urn:fit", CSVMeaningText: analysis.CSVMeaningText{Label: "Etichetta assente · urn:term", Definition: "Nome ufficiale", FromCatalog: true}}}}
	d := analysis.TableDraft{Items: []analysis.TableItem{{Disposition: disp, RemainingAttempts: 1}}}
	step := csvTestEngine(t).CSVMeaningDecision(d)
	if step["action"] != "BLOCKED" || len(step["alternatives"].([]Object)) != 3 || !strings.Contains(step["alternatives"].([]Object)[0]["userMessage"].(string), "Etichetta assente · urn:term» Nome ufficiale") {
		t.Fatal(step)
	}
}

func TestCSVSearchCandidatesWithoutProperty(t *testing.T) {
	e := Engine{CommandKey: func(string, Object, Object, Object) string { return "key" }}
	d := analysis.TableDraft{Phase: "DRAFT", Items: []analysis.TableItem{{Disposition: analysis.TableDisposition{Kind: "CANDIDATE"}}}}
	d.Start.CSV = &analysis.CSVBinding{}
	d.RowClass.ClassRef = "urn:fixture:prisma:Row"
	for _, step := range []Object{e.CSVDecision(d), e.CSVKeyDecision(analysis.CSVCommand{}, &analysis.CSVKeyPropertyError{}, false)} {
		if !strings.Contains(step["userMessage"].(string), "nulla da pubblicare") || step["alternatives"].([]Object)[0]["action"] != "WAIT_FOR_HUMAN" {
			t.Error(step)
		}
	}
}

func TestCSVFallbackNamesTheRealCause(t *testing.T) {
	e := Engine{CommandKey: func(string, Object, Object, Object) string { return "key" }}
	key := &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVVocabulary}
	key.Search.HasProperty = true
	msg := e.CSVKeyDecision(analysis.CSVCommand{}, key, false)["userMessage"].(string)
	if strings.Contains(msg, "chiave locale") || !strings.Contains(msg, "valore originale") {
		t.Error("vocabulary blamed on the key:", msg)
	}
	for _, combinable := range []bool{false, true} {
		key = &analysis.CSVKeyPropertyError{Combinable: combinable}
		key.Search.HasProperty = true
		msg = e.CSVKeyDecision(analysis.CSVCommand{}, key, false)["userMessage"].(string)
		if strings.Contains(msg, "combinazione") != combinable {
			t.Errorf("combinable=%t: %s", combinable, msg)
		}
	}
}

func TestCSVSearchDraft(t *testing.T) {
	e := Engine{CommandKey: func(string, Object, Object, Object) string { return "key" }, Valid: func(string, Object) bool { return true }}
	d := analysis.TableDraft{AnalysisID: "analysis", ReviewID: "review", Phase: "DRAFT", Revision: 9}
	d.Start.CSV = &analysis.CSVBinding{}
	d.RowClass.ClassRef = "urn:fixture:prisma:Row"
	for i := range 1024 {
		d.Items = append(d.Items, analysis.TableItem{Ordinal: i, RemainingAttempts: 7, Disposition: analysis.TableDisposition{Kind: "OPEN"}})
	}
	check := func(mixed bool) {
		t.Helper()
		n := e.CSVDecision(d)
		raw, _ := json.Marshal(n)
		if len(raw) > 4096 || mixed && n["reasonCode"] != "CSV_PLAN_REQUIRED" {
			t.Fatal("draft", len(raw), n["reasonCode"])
		}
		for _, o := range n["alternatives"].([]Object) {
			if o["tool"] != "source.analysis.decide" || o["intentHint"] != reformulationIntentHint {
				continue
			}
			a := o["arguments"].(Object)
			changes := a["decisions"].([]Object)
			if len(changes) != analysis.BatchMaxItems || a["expectedRevision"] != d.Revision || a["batchId"] != d.ReviewID {
				t.Fatal(a)
			}
			for i, c := range changes {
				want := i
				if mixed {
					want++
				}
				if c["action"] != "REFORMULATE" || c["ordinal"] != want || c["intent"] != nil {
					t.Fatal(c)
				}
			}
			return
		}
		t.Error("no search offered", n)
	}
	check(false)
	d.Items[0].Disposition = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:fixture:property", SemanticVersion: "1", RevisionID: "11111111-1111-4111-8111-111111111111"}}
	check(true)
	d.Items = d.Items[1:]
	for i := range d.Items {
		d.Items[i].Name = "recapito"
		d.Items[i].RemainingAttempts = 0
	}
	n := e.CSVDecision(d)
	if n["alternatives"].([]Object)[0]["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(n["userMessage"].(string), "pubblicare") {
		t.Error("empty loop", n)
	}
	p := analysis.PublishedMatch{SemanticID: "urn:fixture:prisma:Other", SemanticVersion: "1", RevisionID: "11111111-1111-4111-8111-111111111111"}
	d.RowClass.Candidates = []analysis.TableClassCandidate{{ClassRef: p.SemanticID, Publication: &p}}
	n = e.CSVDecision(d)
	opts := n["alternatives"].([]Object)
	if len(opts) != 1 || opts[0]["tool"] != "source.analysis.decide" || opts[0]["arguments"].(Object)["rowClassChoice"].(Object)["classRef"] != p.SemanticID {
		t.Error("missing class change", n)
	}
	d.RowClass.TriedClasses = []string{p.SemanticID}
	n = e.CSVDecision(d)
	if n["alternatives"].([]Object)[0]["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(n["userMessage"].(string), "recapito") {
		t.Fatal("class loop", n)
	}
}
