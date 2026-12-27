package nextstep

import (
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestEmptyCorrectionQuestion(t *testing.T) {
	d := analysis.TableDraft{CSVState: "CHANGES_REQUESTED", CSVReviewColumns: []analysis.CSVColumnRef{{Ordinal: 1, Name: "piazzole"}, {Ordinal: 2, Name: "posti"}}, CSVPlan: &analysis.CSVReading{}}
	step := rowKeyEngine().meaningPlan(d, Object{})
	for _, opt := range step["alternatives"].([]Object) {
		if opt["action"] != "WAIT_FOR_HUMAN" {
			t.Fatal(opt)
		}
	}
	msg := step["userMessage"].(string)
	for _, want := range []string{"piazzole", "posti", "altre parole", "fuori", "?"} {
		if !strings.Contains(msg, want) {
			t.Fatal(step)
		}
	}
	if step["reasonCode"] != "CSV_REVIEW_COLUMNS" || runes(msg) > 400 {
		t.Fatal(step)
	}
}

func TestHeldRowGroups(t *testing.T) {
	state := analysis.ReadCSVPracticeState([]byte(`{"workflowState":"IN_REVIEW","rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":60,"entered":57,"held":3,"excluded":0,"identicalCopies":0,"notRecords":0,"reasons":[{"code":"KEY_MISSING","count":2},{"code":"KEY_REPEATED","count":1}]}}`))
	msg := csvHeldRows(state.ReviewRows)
	if !strings.Contains(msg, "2 senza codice") || !strings.Contains(msg, "1 con codice ripetuto") {
		t.Fatal(msg)
	}
}

func TestCSVLocalKeyNeedsDirectProperty(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CSVLocalKeySetting, "true")
	_, msg := rowKeyEngine().csvLocalOption(analysis.CSVCommand{}, &analysis.CSVReading{Key: []string{"x"}}, "CSV_KEY_PROPERTY_REQUIRED", true)
	if !strings.Contains(msg, "diretta") || !strings.Contains(msg, "altro oggetto") {
		t.Error(msg)
	}
}

func TestNoReceiptNoSuccess(t *testing.T) {
	for _, step := range []Object{rowKeyEngine().CSVSentRead(analysis.BatchStart{ID: "analysis"}), CSVSentStop(""), CSVSentStop(analysis.CSVUncertain)} {
		if strings.Contains(step["userMessage"].(string), "stata inviata") {
			t.Error(step["userMessage"])
		}
	}
}

func TestNamedSummary(t *testing.T) {
	next := apiDone("READ_VERIFIED", "Dati.", "SUCCEEDED")
	AddCSVSummary(next, "", analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: new(2), PublicNames: []string{"z", "b"}, RestrictedNames: []string{"a"}, ExcludedNames: []string{"skip"}}, Outcome: &analysis.CSVOutcome{Entered: 58, Held: 2, Reasons: []analysis.HeldReason{{Code: "KEY_MISSING", Count: 2}}}})
	msg := next["userMessage"].(string)
	for _, want := range []string{"Pubbliche: «z», «b»", "Riservate: «a»", "Escluse: «skip»", "2 senza codice"} {
		if !strings.Contains(msg, want) || runes(msg) > 400 {
			t.Fatal(msg)
		}
	}
}

func TestEmptyCorrectionLimits(t *testing.T) {
	d := analysis.TableDraft{CSVState: "CHANGES_REQUESTED", CSVPlan: &analysis.CSVReading{}}
	for n := range 128 {
		d.CSVReviewColumns = append(d.CSVReviewColumns, analysis.CSVColumnRef{Ordinal: n, Name: strings.Repeat("è", 180), SearchExhausted: true})
	}
	step := rowKeyEngine().meaningPlan(d, Object{})
	msg := step["userMessage"].(string)
	if runes(msg) > messageMax || !strings.Contains(msg, "Come vuoi procedere?") || len(step["alternatives"].([]Object)) != 1 {
		t.Fatal(step)
	}
}
func TestAllHeldExplanation(t *testing.T) {
	step := csvAllHeld("", "", &analysis.CSVOutcome{Held: 2, Reasons: []analysis.HeldReason{{Code: "KEY_MISSING", Count: 2}}})
	if msg := step["userMessage"].(string); !strings.Contains(msg, "2 senza codice") || runes(msg) > messageMax {
		t.Fatal(msg)
	}
}

func TestUnreadableDateAdvice(t *testing.T) {
	next := apiDone("READ_VERIFIED", "Dati.", "SUCCEEDED")
	AddCSVSummary(next, "", analysis.CSVSummary{Outcome: &analysis.CSVOutcome{Entered: 1, Unreadable: 1, Columns: []analysis.CSVUnreadable{{Name: "data", Cells: 1}}}})
	msg := next["userMessage"].(string)
	if !strings.Contains(msg, "formato diverso") || !strings.Contains(msg, "giorno che non esiste") || runes(msg) > messageMax {
		t.Fatal(msg)
	}
}
