package nextstep

import (
	"strings"
	"testing"
	"time"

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
	if !strings.HasPrefix(msg, "Dati. Riservate: «a». Puoi renderle pubbliche dalla pagina dei dati.") {
		t.Error(msg)
	}
	for _, want := range []string{"Pubbliche: «z», «b»", "Riservate: «a»", "Escluse: «skip»", "2 senza codice"} {
		if !strings.Contains(msg, want) || runes(msg) > 400 {
			t.Fatal(msg)
		}
	}
}

func TestLegacyListMessage(t *testing.T) {
	q := analysis.CSVQuestion{State: "DESTINATION_REQUIRED", LegacyNames: []string{"Scuole"}, Options: []analysis.CSVOption{{Name: "Parchi"}, {}}}
	step := CSVQuestion(Object{}, q)
	if msg := step["userMessage"].(string); !strings.Contains(msg, "Scuole") || !strings.Contains(msg, "prima dell’introduzione delle versioni") || len(step["alternatives"].([]Object)) != 2 {
		t.Fatal(step)
	}
}

func TestSixPublicColumns(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "11111111-1111-4111-8111-111111111111"
	page := "https://review.invalid/trusted-human/published-data/?practice=" + id
	next := apiDone("CSV_VISIBLE", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
	pub := []string{"Nome", "Indirizzo", "Comune", "Zona", "Data", "Posti"}
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{VisibilityURL: page, PublicColumns: new(6), PublicNames: pub, RestrictedNames: []string{"Note", "Telefono"}}, Outcome: &analysis.CSVOutcome{Unreadable: 1, Columns: []analysis.CSVUnreadable{{Name: "Data", Cells: 1}}}})
	msg := next["userMessage"].(string)
	for _, want := range append(pub, "Note", "Telefono", "1 cella illeggibile", "«Data»", page) {
		if !strings.HasPrefix(msg, "I dati sono pubblicati in ouf. Riservate: «Note», «Telefono». Puoi renderle pubbliche dalla pagina dei dati.") || !strings.Contains(msg, want) || strings.Count(msg, "«Data»") != 2 || runes(msg) > 400 {
			t.Fatal(msg)
		}
	}
}

func TestAlreadyCurrent(t *testing.T) {
	_, saved := (Engine{}).CSVNext("", analysis.CSVPin{}, analysis.CSVRevision{State: "CURRENT"}, time.Time{})
	if saved["action"] != "DONE" || saved["tool"] != nil {
		t.Fatal(saved)
	}
	state := analysis.ReadCSVPracticeState([]byte(`{"state":"CURRENT","workflowState":"SUPERSEDED","next":{"action":"DONE","reasonCode":"CSV_ALREADY_CURRENT","outcome":"SUCCEEDED"}}`))
	step := (Engine{}).CSVPracticeNext(nil, Object{}, state, nil)
	if step["action"] != "DONE" || step["userMessage"] != "L'elenco è già aggiornato." || step["tool"] != nil {
		t.Fatal(step)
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
