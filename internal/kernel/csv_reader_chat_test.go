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
	for _, codelist := range []string{manifest.CodelistSetting, manifest.CodelistV3Setting} {
		t.Run(codelist, func(t *testing.T) {
			t.Setenv(codelist, "true")
			readerChat(t, "ouf.csv-reader-proofs.v1", []string{"INTEGER_V1", "DATE_ISO_V1", "IDENTITY"},
				[]string{`{"nonNullCount":1}`, `{"nonNullCount":2}`, `{"nonNullCount":2}`},
				[]string{"numero intero, 1 riga letta", "data, 2 righe lette", "testo, 2 righe lette"})
			readerChat(t, "ouf.csv-reader-proofs.v2", []string{"DATE_DMY_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1"},
				[]string{`{"nonNullCount":300,"DATE_DMY_V1":{"validCount":300}}`, `{"nonNullCount":2,"DATE_DMY_V1":{"validCount":2,"ambiguousCount":2}}`, `{"nonNullCount":1,"DATE_DMY_DASH_V1":{"validCount":1,"ambiguousCount":1}}`},
				[]string{"data (giorno/mese/anno), 300 righe lette", "data (giorno/mese/anno), 2 righe lette, da confermare", "data (giorno-mese-anno), 1 riga letta, da confermare"})
			readerChat(t, "ouf.csv-reader-proofs.v3", []string{"DATE_DMY_V1", "INTEGER_V1", "IDENTITY"},
				[]string{`{"nonNullCount":300,"partial":true,"DATE_DMY_V1":{"validCount":297,"invalidCount":3}}`, `{"nonNullCount":300,"partial":true,"INTEGER_V1":{"validCount":299,"invalidCount":1}}`, `{"nonNullCount":300,"partial":true,"DATE_ISO_V1":{"validCount":298,"invalidCount":2}}`},
				[]string{"data (giorno/mese/anno), 297 righe lette, 3 illeggibili resteranno vuote", "numero intero, 299 righe lette, 1 illeggibile resterà vuota", "testo, 300 righe lette"})
		})
	}
}

func readerChat(t *testing.T, contract string, readers, counts, texts []string) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED", "true")
	var b analysis.CSVBinding
	if err := json.Unmarshal([]byte(`{"pin":{"typedColumns":{"contract":"`+contract+`","proofHash":"private"}},"readerProofs":{"columns":[`+strings.Join(counts, ",")+`]}}`), &b); err != nil {
		t.Fatal(err)
	}
	d := analysis.TableDraft{Start: analysis.BatchStart{CSV: &b}, Phase: "DRAFT"}
	var leaves []nextstep.Object
	for n, id := range readers {
		c := analysis.TableCandidate{Transform: analysis.TableTransform{ID: id, Version: 1, Args: json.RawMessage(`{"proofHash":"private"}`)},
			TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "ref", Evidence: []json.RawMessage{json.RawMessage(`{"code":"CSV_READER_PROVEN","details":{"columnHash":"private"}}`)}}}
		d.Items = append(d.Items, analysis.TableItem{Ordinal: n, Name: string(rune('A' + n)), Examples: []json.RawMessage{json.RawMessage(`"2147483648"`), json.RawMessage(`"2024-02-29"`), json.RawMessage(`"03/04/2026"`), json.RawMessage(`"privatoA"`)},
			Disposition: analysis.TableDisposition{Kind: "CANDIDATE", Preferred: &c, Alternatives: []analysis.TableCandidate{c}, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{{AssessRef: "ref", CSVMeaningText: analysis.CSVMeaningText{Label: "Etichetta"}}}}})
		leaves = append(leaves, nextstep.Object{"action": "INCLUDE", "reader": id})
	}
	basis, _ := json.Marshal(nextstep.Object{"plan": nextstep.Object{"leaves": leaves}})
	engine := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	next := engine.CSVMeaningDecision(d)
	plan := analysis.CSVReading{Fields: map[string]analysis.CSVField{"A": {Reader: readers[0]}, "B": {Reader: readers[1]}, "C": {Reader: readers[2]}}}
	result := localBatchResult(nextstep.Object{"draft": projectTableDraft(d), "resume": d.PlanOffer(plan)}, next)
	for view, obj := range map[string]any{"scheda": result.StructuredContent, "chat": result.Meta, "piano": b.PlanReadings(basis)} {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range texts {
			if !strings.Contains(string(raw), want) {
				t.Errorf("%s: manca %s", view, want)
			}
		}
		for _, secret := range []string{"2147483648", "2024-02-29", "03/04/2026", "privatoA", "private", "proofHash", "columnHash", "INTEGER_V1", "DATE_ISO_V1", "DATE_DMY", "ambiguousCount", "invalidCount", "partialRule", "IDENTITY", "CSV_READER_PROVEN"} {
			if strings.Contains(string(raw), secret) {
				t.Errorf("%s: campo riservato %s", view, secret)
			}
		}
	}
	if d.Items[0].Disposition.Preferred.Transform.ID != readers[0] {
		t.Fatal("projection changed checkpoint")
	}
}
