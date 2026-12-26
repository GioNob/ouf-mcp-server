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
		name := strings.Repeat("x", 255) + "…"
		q := analysis.CSVQuestion{SameName: true, Options: []analysis.CSVOption{
			{Name: name, SameName: true, Since: at, Rows: 1, Token: "first"},
			{Name: name, SameName: true, Since: at.Add(time.Hour), Rows: 1, Token: "second"},
			{Token: "new"},
		}}
		next := CSVQuestion(Object{}, q)
		options := next["alternatives"].([]Object)
		if options[0]["userMessage"] == options[1]["userMessage"] || strings.Contains(next["userMessage"].(string), "parentesi") != (month == time.October) {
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
	at := time.Date(2026, 12, 26, 17, 3, 9, 0, time.UTC)
	q.Options[0] = analysis.CSVOption{Name: "Aree gioco", Token: "one", SameName: true, Rows: 60, Since: at}
	q.Options[1] = analysis.CSVOption{Name: "Aree gioco", Token: "two", SameName: true, Rows: 1, Since: at.AddDate(0, -5, 0)}
	next = CSVQuestion(Object{}, q)
	if msg := next["userMessage"].(string); !strings.Contains(msg, "stesso nome") || strings.Contains(msg, "parentesi") || !strings.HasPrefix(msg, "Quale elenco vuoi aggiornare?") {
		t.Fatal(msg)
	}
	options = next["alternatives"].([]Object)
	if options[0]["userMessage"] != "Aggiorna «Aree gioco», 60 righe, aggiornato il 26/12/2026 alle 18:03" || options[1]["userMessage"] != "Aggiorna «Aree gioco», 1 riga, aggiornato il 26/07/2026 alle 19:03" || options[2]["userMessage"] != "Crea un elenco distinto" {
		t.Fatal(options)
	}
	q.Numbered, q.Options[1].Rows = true, 0
	next = CSVQuestion(Object{}, q)
	if msg := next["userMessage"].(string); !strings.Contains(msg, "parentesi") || !strings.Contains(next["alternatives"].([]Object)[1]["userMessage"].(string), "nessuna riga") {
		t.Fatal(next)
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
