package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func rowKeyEngine() Engine {
	return Engine{CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }, Valid: func(string, Object) bool { return true }}
}

// The message says why the key fails and what the person is asked.
func TestCSVRowKeyMessage(t *testing.T) {
	ref := func(names ...string) (out []analysis.CSVColumnRef) {
		for n, name := range names {
			out = append(out, analysis.CSVColumnRef{Ordinal: n, Name: name})
		}
		return
	}
	plan := analysis.CSVReading{Key: []string{"codice"}}
	long := strings.Repeat("colonna molto lunga ", 8)
	for _, c := range []struct {
		row     analysis.CSVRowKey
		combine bool
		plan    *analysis.CSVReading
		want    []string
		options int
	}{
		{analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: ref("via"), Unique: ref("codice")}, false, &plan, []string{"«via» ha lo stesso valore in più righe", "«codice» ha un valore diverso in ogni riga"}, 1},
		{analysis.CSVRowKey{Fault: analysis.RowKeyMissing, Columns: ref("via"), Unique: ref("codice", "protocollo")}, false, &plan, []string{"non ha un valore in tutte le righe", "«codice», «protocollo»"}, 2},
		{analysis.CSVRowKey{Fault: analysis.RowKeyRedundant, Columns: ref("codice", "via"), Unique: ref("codice")}, false, nil, []string{"ne basta una"}, 1},
		{analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: ref("via")}, true, nil, []string{"quale combinazione di colonne"}, 1},
		{analysis.CSVRowKey{Fault: analysis.RowKeyRepeats, Columns: ref(long, long, long)}, false, nil, []string{"serve un file con un codice diverso"}, 1},
		{analysis.CSVRowKey{Fault: analysis.RowKeyMissing, Columns: ref(long, long, long), Unique: ref(long, long, long, long)}, false, nil, []string{"e altre 1"}, 1},
	} {
		key := &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVRowKey, RowKey: &c.row, Combinable: c.combine, OtherPlan: c.plan}
		step := rowKeyEngine().CSVKeyDecision(analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 3}, key, false)
		msg, _ := step["userMessage"].(string)
		options, _ := step["alternatives"].([]Object)
		if step["reasonCode"] != "CSV_KEY_NOT_UNIQUE" || len(options) != c.options || utf8.RuneCountInString(msg) > 400 {
			t.Error(step["reasonCode"], len(options), utf8.RuneCountInString(msg), msg)
		}
		for _, want := range c.want {
			if !strings.Contains(msg, want) {
				t.Error(msg, "|", want)
			}
		}
	}
}

// A linked class is named with the title read from the catalog.
func TestCSVMissingPropertyNamesTheClassInItalian(t *testing.T) {
	const class = "https://w3id.org/italia/onto/TI/AddressInTime"
	d := analysis.TableDraft{Revision: 1, RowClass: analysis.TableRowClass{ClassRef: "urn:l:Luogo"}, Items: []analysis.TableItem{{Name: "via", RemainingAttempts: 1}}}
	d.Terms = &analysis.CSVTerms{Reason: "NO_FIT_CANDIDATE"}
	d.Terms.Command.ExpectedRevision = 1
	d.Terms.Command.Reading = analysis.CSVReading{Fields: map[string]analysis.CSVField{"via": {Node: "n1"}},
		Nodes: json.RawMessage(`[{"id":"n1","parent":"record","portion":"","reason":"r","evidenceRefs":["file"],"path":[{"propertyIri":"urn:l:ha","classIri":"` + class + `","direction":"FORWARD","key":[],"optionalKey":false}]}]`)}
	if d.LinkedSearchClass("via") != class {
		t.Fatal("fixture")
	}
	msg, _ := rowKeyEngine().csvMissingProperties(d)["userMessage"].(string)
	if msg != "Per «via» scegli un’altra proprietà dell’oggetto collegato oppure lascia la colonna nel file." {
		t.Error(msg)
	}
	d.Terms.CatalogLabels = map[string]string{class: "Indirizzo nel tempo"}
	msg, _ = rowKeyEngine().csvMissingProperties(d)["userMessage"].(string)
	if !strings.Contains(msg, "dell’oggetto collegato «Indirizzo nel tempo» oppure") {
		t.Error(msg)
	}
}
