package kernel

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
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
