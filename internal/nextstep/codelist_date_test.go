package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestReferenceDateIsAskedOncePerFile(t *testing.T) {
	offers := []analysis.CSVVocabularyOffer{{Name: "Comune"}, {Name: "Settore"}}
	d := analysis.TableDraft{CSVPlan: &analysis.CSVReading{Fields: map[string]analysis.CSVField{}}, Created: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}
	d.Start.CSV = &analysis.CSVBinding{Source: json.RawMessage(`{"projection":{"header":["Comune","Settore","Apertura"],"columns":{"Apertura":{"type":"date"}}}}`)}
	text := automaticInstruction(d, offers)
	if !strings.Contains(text, "situazione attuale al 2026-01-02, oppure quella alla data scritta in «Apertura»?") {
		t.Fatalf("the only date column was taken without asking: %s", text)
	}
	if !strings.Contains(text, "«Comune»") || !strings.Contains(text, "«Settore»") || strings.Count(text, "?") != 1 {
		t.Fatalf("columns without one shared question: %s", text)
	}
	d.CSVPlan.Fields["Comune"] = analysis.CSVField{Codelist: json.RawMessage(`{"sourceCurrent":true}`)}
	if text = automaticInstruction(d, offers); strings.Contains(text, "«Comune»") || !strings.Contains(text, "«Settore»") {
		t.Fatalf("answered column asked again: %s", text)
	}
	d.CSVPlan.Fields["Settore"] = analysis.CSVField{Codelist: json.RawMessage(`{"date":"2026-01-01"}`)}
	if text = automaticInstruction(d, offers); text != "" {
		t.Fatalf("question without open columns: %s", text)
	}
}
