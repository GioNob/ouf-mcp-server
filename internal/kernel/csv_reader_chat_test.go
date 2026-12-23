package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestCSVReaderChat(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED", "true")
	var b analysis.CSVBinding
	if err := json.Unmarshal([]byte(`{"pin":{"typedColumns":{"contract":"ouf.csv-reader-proofs.v1","proofHash":"private"}},"readerProofs":{"columns":[{"nonNullCount":1},{"nonNullCount":2},{"nonNullCount":2}]}}`), &b); err != nil {
		t.Fatal(err)
	}
	d := analysis.TableDraft{Start: analysis.BatchStart{CSV: &b}, Phase: "DRAFT"}
	var leaves []nextstep.Object
	for n, id := range []string{"INTEGER_V1", "DATE_ISO_V1", "IDENTITY"} {
		c := analysis.TableCandidate{Transform: analysis.TableTransform{ID: id, Version: 1, Args: json.RawMessage(`{"proofHash":"private"}`)},
			TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "ref", Evidence: []json.RawMessage{json.RawMessage(`{"code":"CSV_READER_PROVEN","details":{"columnHash":"private"}}`)}}}
		d.Items = append(d.Items, analysis.TableItem{Ordinal: n, Name: string(rune('A' + n)), Examples: []json.RawMessage{json.RawMessage(`"2147483648"`), json.RawMessage(`"2024-02-29"`), json.RawMessage(`"privatoA"`)},
			Disposition: analysis.TableDisposition{Kind: "CANDIDATE", Preferred: &c, Alternatives: []analysis.TableCandidate{c}, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{{AssessRef: "ref", CSVMeaningText: analysis.CSVMeaningText{Label: "Etichetta"}}}}})
		leaves = append(leaves, nextstep.Object{"action": "INCLUDE", "reader": id})
	}
	basis, _ := json.Marshal(nextstep.Object{"plan": nextstep.Object{"leaves": leaves}})
	engine := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	next := engine.CSVMeaningDecision(d)
	plan := analysis.CSVReading{Fields: map[string]analysis.CSVField{"A": {Reader: "INTEGER_V1"}, "B": {Reader: "DATE_ISO_V1"}, "C": {Reader: "IDENTITY"}}}
	result := localBatchResult(nextstep.Object{"draft": projectTableDraft(d), "resume": d.PlanOffer(plan)}, next)
	for view, obj := range map[string]any{"scheda": result.StructuredContent, "chat": result.Meta, "piano": b.PlanReadings(basis)} {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"numero intero, 1 riga letta", "data, 2 righe lette", "testo, 2 righe lette"} {
			if !strings.Contains(string(raw), want) {
				t.Errorf("%s: manca %s", view, want)
			}
		}
		for _, secret := range []string{"2147483648", "2024-02-29", "privatoA", "private", "proofHash", "columnHash", "INTEGER_V1", "DATE_ISO_V1", "IDENTITY", "CSV_READER_PROVEN"} {
			if strings.Contains(string(raw), secret) {
				t.Errorf("%s: campo riservato %s", view, secret)
			}
		}
	}
	if d.Items[0].Disposition.Preferred.Transform.ID != "INTEGER_V1" {
		t.Fatal("projection changed checkpoint")
	}
}
