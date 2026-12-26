package nextstep

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVVersionQuestion(t *testing.T) {
	q := analysis.CSVQuestion{State: "DESTINATION_REQUIRED", Options: []analysis.CSVOption{{Name: "Primo", Token: "one"}, {Name: "Secondo", Token: "two"}, {Token: "new"}}}
	next := CSVQuestion(Object{"commandKey": "existing"}, q)
	options := next["alternatives"].([]Object)
	if len(options) != 3 || next["action"] != "BLOCKED" {
		t.Fatal(next)
	}
	for _, o := range options {
		if o["action"] != "WAIT_FOR_HUMAN" || o["arguments"].(Object)["commandKey"] != "existing" {
			t.Fatal(o)
		}
	}
	raw, _ := json.Marshal(next)
	if strings.Contains(string(raw), "sourceId") || !strings.Contains(string(raw), "Primo") || !strings.Contains(string(raw), "Secondo") {
		t.Fatal(next)
	}
	if strings.Contains(next["userMessage"].(string), "stesso nome") {
		t.Fatal("no list has the same name", next)
	}
	q.SameName = true
	if msg := CSVQuestion(Object{}, q)["userMessage"].(string); !strings.Contains(msg, "stesso nome") || !strings.HasPrefix(msg, "Quale elenco vuoi aggiornare?") {
		t.Fatal(msg)
	}
	for _, code := range []string{"CSV_KEY_CHANGE", "CSV_ROLE", "CSV_WITHDRAWN", "CSV_AUTHORITY", "CSV_RENAME"} {
		msg := CSVVersionBlock(code)["userMessage"].(string)
		if strings.Contains(msg, code) || len(msg) < 35 {
			t.Fatal(msg)
		}
	}
}

func TestCSVVersionOutcome(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting} {
		t.Setenv(k, "true")
	}
	next := Object{"action": "DONE", "userMessage": csvUpdateAdvice()}
	CSVVersionSummary(next, &analysis.CSVVersionCounts{Destination: analysis.CSVDestination{Mode: "REPLACE", SourceID: "private"}, New: 3, Recognized: 7, Kept: 2, HeldRows: 5})
	msg := next["userMessage"].(string)
	if strings.Contains(msg, "private") || strings.Contains(msg, "due volte") || !strings.Contains(msg, "aggiornato") || !strings.Contains(msg, "Per 2") || !strings.Contains(msg, "Righe ferme 5") {
		t.Fatal(msg)
	}
}
