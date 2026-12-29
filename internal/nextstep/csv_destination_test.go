package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVVersionSavedQuestionClockChange(t *testing.T) {
	t.Setenv(DisplayZoneSetting, "Europe/Rome")
	for _, month := range []time.Month{time.March, time.October} {
		last := time.Date(2026, month+1, 0, 0, 30, 0, 0, time.UTC)
		at := last.AddDate(0, 0, -int(last.Weekday()))
		q := analysis.CSVQuestion{Options: []analysis.CSVOption{
			{Number: 1, Since: at, Token: "first"},
			{Number: 2, Since: at.Add(time.Hour), Token: "second"},
			{Token: "new"},
		}}
		next := CSVQuestion(Object{}, q)
		options := next["alternatives"].([]Object)
		if options[0]["userMessage"] == options[1]["userMessage"] {
			t.Errorf("indistinguishable or needlessly numbered choices in %v", month)
		}
		for i, o := range options {
			if o["arguments"].(Object)["csvChoice"] != q.Options[i].Token {
				t.Fatal("wrong choice")
			}
		}
	}
}

func TestCSVVersionQuestion(t *testing.T) {
	q := analysis.CSVQuestion{State: "DESTINATION_REQUIRED", Options: []analysis.CSVOption{{Number: 1, Token: "one"}, {Number: 2, Token: "two"}, {Token: "new"}}}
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
	if strings.Contains(string(raw), "sourceId") || !strings.Contains(string(raw), "elenco 1") || !strings.Contains(string(raw), "elenco 2") {
		t.Fatal(next)
	}
	if strings.Contains(next["userMessage"].(string), "stesso nome") {
		t.Fatal("no list has the same name", next)
	}
	at := time.Date(2026, 12, 26, 17, 3, 9, 0, time.UTC)
	q.Options[0].Since = at
	q.Options[1].Since = at.AddDate(0, -5, 0)
	options = CSVQuestion(Object{}, q)["alternatives"].([]Object)
	if options[0]["userMessage"] != "Aggiorna elenco 1, aggiornato il 26/12/2026 alle 18:03" || options[1]["userMessage"] != "Aggiorna elenco 2, aggiornato il 26/07/2026 alle 19:03" || options[2]["userMessage"] != "Crea un elenco distinto" {
		t.Fatal(options)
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
	AddCSVSummary(next, "", analysis.CSVSummary{VersionCounts: &analysis.CSVVersionCounts{Destination: analysis.CSVDestination{Mode: "REPLACE", SourceID: "private"}, New: 3, Recognized: 7, Kept: 2, HeldRows: 5}})
	msg := next["userMessage"].(string)
	if strings.Contains(msg, "private") || strings.Contains(msg, "due volte") || !strings.Contains(msg, "aggiornato") || !strings.Contains(msg, "2 oggetti conservati") || !strings.Contains(msg, "5 righe ferme") {
		t.Fatal(msg)
	}
}
