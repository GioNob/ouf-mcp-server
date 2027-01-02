package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestPrivateKeyCorrection336(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVLocalKeySetting, manifest.CodelistV2Setting} {
		t.Setenv(key, "true")
	}
	e := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return "key" }}
	r := analysis.CSVReading{Key: []string{"id"}, Fields: map[string]analysis.CSVField{"f": {Codelist: json.RawMessage(`{"placeholders":{"f":["PRIVATE"]}}`)}}}
	opts, _ := e.csvLocalOption(analysis.CSVCommand{Reading: r}, &r, "CSV_PLAN_REQUIRED", false)
	raw, _ := json.Marshal(opts)
	if len(opts) != 1 || strings.Contains(string(raw), "PRIVATE") {
		t.Fatal("local confirmation echoes private plan")
	}
}

func TestCodelistV2Next336(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistV2Setting} {
		t.Setenv(key, "true")
	}
	pin := analysis.CSVPin{Extensions: []string{"ouf.codelist.v2"}}
	e := Engine{Valid: func(string, Object) bool { return true }}
	for _, status := range []string{"VERIFIED_PARTIAL", "ABSTAINED", "UNVERIFIED"} {
		v := codelistv2.Summary{Contract: codelistv2.Contract, Field: "f", Status: status, Route: "LABEL", Reason: "DIVERGENT_IRIS", Rows: codelistv2.Counts{Total: 24, Matched: 23, Unmatched: 1}}
		r := analysis.CSVRevision{State: "PASS", CodelistSummaries: []analysis.CodelistSummary{{Aggregate: v, Contract: v.Contract, Status: status, Field: v.Field}}}
		if status != "VERIFIED_PARTIAL" {
			r.State = analysis.CSVRefused
		}
		station, n := e.CSVNext("batch", pin, r, time.Now().Add(time.Hour))
		msg, _ := n["userMessage"].(string)
		if status == "VERIFIED_PARTIAL" {
			if station != "THS" || !strings.Contains(msg, "23 righe su 24 riconosciute per nome. 1 non trovata: resta riservata.") {
				t.Fatal(n)
			}
		} else if station != "PROPOSE" || n["tool"] != "source.analysis.read" || !strings.Contains(msg, "testo") || !strings.Contains(msg, "lasciata fuori") {
			t.Fatal(n)
		}
	}
}
