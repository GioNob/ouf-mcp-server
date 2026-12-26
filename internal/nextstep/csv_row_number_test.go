package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func rowNumbersOn(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVRowNumberSetting} {
		t.Setenv(k, "true")
	}
}

// The question names the nearest column and says how near it is. Each of the
// two answers has its own command.
func TestCSVNoCodeQuestion(t *testing.T) {
	rowNumbersOn(t)
	cmd := analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 4}
	for name, c := range map[string]struct {
		q    analysis.CSVKeyQuestion
		want string
	}{
		"near":         {analysis.CSVKeyQuestion{Rows: 100, Other: "a", OtherDistinct: 98}, "Non trovo una colonna con un codice assegnato dalla fonte. La più vicina è «a»: 98 valori diversi su 100 righe. È un codice della fonte, o l’elenco non ne ha uno? Se non c’è, ouf numera le righe."},
		"always other": {analysis.CSVKeyQuestion{Rows: 100, Other: "a", OtherDistinct: 100}, "Non trovo una colonna con un codice assegnato dalla fonte. La più vicina è «a»: ha un valore diverso in ogni riga, ma può essere un caso. È un codice della fonte, o l’elenco non ne ha uno? Se non c’è, ouf numera le righe."},
		"none":         {analysis.CSVKeyQuestion{Rows: 100}, "Non trovo una colonna con un codice assegnato dalla fonte. L’elenco ne ha uno? Se non c’è, ouf numera le righe."},
	} {
		c.q.NoCode = true
		step := rowKeyEngine().CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Question: &c.q}}, false)
		if step["userMessage"] != c.want {
			t.Error(name, step["userMessage"])
		}
		options := step["alternatives"].([]Object)
		if len(options) != 2 || options[1]["arguments"].(Object)["commandKey"] != cmd.NoCodeConfirmation() {
			t.Fatal(name, options)
		}
		code := options[0]["arguments"].(Object)["commandKey"]
		if c.q.Other != "" && code != cmd.KeyConfirmation([]string{c.q.Other}) || code == cmd.NoCodeConfirmation() {
			t.Error(name, "the first answer confirms something else")
		}
		for _, o := range options {
			if o["action"] != "WAIT_FOR_HUMAN" || o["arguments"].(Object)["rowAction"] != "PROPOSE" {
				t.Error(name, o)
			}
		}
	}
}

// Wherever the person is asked for the key, "none is a code" is an answer. With
// the setting off nobody hears of it.
func TestCSVRowNumbersInTheOtherQuestions(t *testing.T) {
	cmd := analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 4, Reading: analysis.CSVReading{Key: []string{"a"}}}
	refs := []analysis.CSVColumnRef{{Name: "a"}}
	keys := map[string]*analysis.CSVKeyPropertyError{
		"doubtful": {Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Columns: refs, Question: &analysis.CSVKeyQuestion{Rows: 100, Distinct: 60, Repeated: true, Other: "b", OtherDistinct: 80}}},
		"repeated": {Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: refs}},
		"combined": {Cause: analysis.ErrCSVRowKey, Combinable: true, RowKey: &analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: refs}},
		"dead end": {Column: "a", Search: analysis.CSVSearchSummary{HasProperty: true}},
	}
	offered := func(step Object) (n int) {
		for _, o := range step["alternatives"].([]Object) {
			if args, _ := o["arguments"].(Object); args["commandKey"] == cmd.NoCodeConfirmation() {
				n++
			}
		}
		return
	}
	const words = "numera"
	for name, key := range keys {
		step := rowKeyEngine().CSVKeyDecision(cmd, key, false)
		if strings.Contains(strings.Join(messagesOf(step), " "), words) || offered(step) != 0 {
			t.Error(name, "told with the setting off", step)
		}
	}
	rowNumbersOn(t)
	for name, key := range keys {
		step := rowKeyEngine().CSVKeyDecision(cmd, key, false)
		if msg := step["userMessage"].(string); !strings.Contains(msg, words) || strings.Contains(msg, "serve un file") || offered(step) != 1 || len(step["alternatives"].([]Object)) > 4 {
			t.Error(name, step)
		}
	}
	// A column that tells every row apart is the answer to the first fault.
	unique := &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: refs, Unique: []analysis.CSVColumnRef{{Name: "b"}}}}
	if offered(rowKeyEngine().CSVKeyDecision(cmd, unique, false)) != 0 {
		t.Error("numbers offered next to a good key")
	}
}

// The agent is told what to take away, and the plan can be sent again.
func TestCSVRowNumberCorrections(t *testing.T) {
	rowNumbersOn(t)
	for _, code := range []string{"CSV_ROW_NUMBER_MIXED", "CSV_ROW_NUMBER_USAGE"} {
		if msg := CSVCorrection(code); !strings.Contains(msg, "rowNumbers") || runes(msg) > messageMax {
			t.Error(code, msg)
		}
		r := analysis.CSVRevision{State: analysis.CSVRefused, Revision: 3, Reasons: []string{code}}
		_, next := csvTestEngine(t).CSVNext(strings.Repeat("a", 64), analysis.CSVPin{PracticeRef: uuid.NewString()}, r, time.Now().Add(time.Hour))
		if next["userMessage"] != CSVCorrection(code) || next["action"] != "CALL_TOOL" {
			t.Error(code, next)
		}
	}
}

// The last message says who numbers the rows, and never a number of a row.
func TestCSVNumberedOutcome(t *testing.T) {
	const words = " L’elenco non ha un codice, le righe le numera ouf."
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	practice := uuid.NewString()
	link := "https://review.invalid/trusted-human/published-data/?practice=" + practice
	for name, s := range map[string]analysis.CSVSummary{
		"clean": {},
		"held":  {Outcome: &analysis.CSVOutcome{Held: 3, Unreadable: 2, Entered: 97}},
	} {
		s.Link = link
		message := func(numbered bool) string {
			s.Numbered = numbered
			next := apiDone("CSV_VISIBLE", "100 righe caricate.", "SUCCEEDED")
			AddCSVSummary(next, practice, s)
			return next["userMessage"].(string)
		}
		off, on := message(false), message(true)
		if strings.Contains(off, "numera") || strings.Replace(on, words, "", 1) != off || on == off || runes(on) > messageMax || !strings.Contains(on, link) {
			t.Errorf("%s: %q, %q", name, off, on)
		}
	}
	// Held rows and the page come first when the space is short.
	long := analysis.CSVSummary{Numbered: true, Outcome: &analysis.CSVOutcome{Held: 99_999, Excluded: 99_999, Copies: 99_999, NotRecords: 99_999, Entered: 99_999, Unreadable: 99_999, Pending: 99_999}}
	long.Link = link
	next := apiDone("CSV_VISIBLE", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
	AddCSVSummary(next, practice, long)
	if msg := next["userMessage"].(string); runes(msg) > messageMax || !strings.Contains(msg, link) || !strings.Contains(msg, " ferme") {
		t.Error(runes(msg), msg)
	}
}

// Both codes are refusals that the agent can correct.
func TestCSVRowNumberCodesAreCorrectable(t *testing.T) {
	for _, code := range []string{"CSV_ROW_NUMBER_MIXED", "CSV_ROW_NUMBER_USAGE"} {
		if err := orchestration.CSVRejection(orchestration.RowPropose, 422, code); err != orchestration.ErrCSVShape {
			t.Error(code, err)
		}
	}
}
