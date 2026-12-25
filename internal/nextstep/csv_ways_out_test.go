package nextstep

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// contractCheck validates a step as the server does before sending it. A step
// outside the contract reaches the person as a stop for the operator.
func contractCheck(t *testing.T) func(*testing.T, Object) {
	t.Helper()
	raw, err := os.ReadFile("../../contracts/ouf-next-step-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	contract := resolve(t, raw)
	return func(t *testing.T, next Object) {
		t.Helper()
		if err := contract.Validate(asJSON(t, next)); err != nil {
			t.Error(err, next)
		}
	}
}

// waysOut tells which choices a step offers for a column.
func waysOut(next Object) (exclude, meaning, reread bool) {
	options, _ := next["alternatives"].([]Object)
	for _, o := range options {
		args, _ := o["arguments"].(Object)
		if changes, _ := args["decisions"].([]Object); len(changes) == 1 && changes[0]["action"] == "EXCLUDE" {
			exclude = true
		}
		meaning = meaning || args["rowAction"] == "PROPOSE"
		reread = reread || o["tool"] == "source.analysis.read" && args["view"] == "TABLE_DRAFT"
	}
	return exclude, meaning, reread
}

// A column that cannot be searched again still leaves the person a choice. It
// is never a stop for the operator, and reading it again does not repeat one.
func TestCSVColumnWithoutSearchesHasAWayOut(t *testing.T) {
	check := contractCheck(t)
	for name, key := range map[string]bool{"column": false, "key": true} {
		t.Run(name, func(t *testing.T) {
			e := csvTestEngine(t)
			j := &analysis.CSVTerms{Stage: "CHANGE", Index: 3}
			if key {
				j.Command.Reading.Key = []string{"luogo"}
			}
			d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 7, Terms: j, Items: []analysis.TableItem{{Name: "luogo", Ordinal: 3}}}
			steps := map[string]func() Object{
				"incomplete": func() Object { j.Reason = analysis.CSVSearchIncomplete; return e.CSVTermAlternatives(d) },
				"no fit":     func() Object { j.Reason = analysis.NoFitCandidate; return e.CSVTermAlternatives(d) },
				// The saved choices are no longer accepted.
				"choices": func() Object {
					j.Reason = analysis.CSVLinkedChoice
					if err := json.Unmarshal([]byte(`{"Frontier":{"Ordinal":3,"Column":"luogo"}}`), j); err != nil {
						t.Fatal(err)
					}
					return e.CSVCatalogChoicePage(d.AnalysisID, d.ReviewID, d.Revision, *j, []analysis.CSVCatalogChoice{{Meaning: "Nome"}}, 0)
				},
			}
			for step, run := range steps {
				next := run()
				check(t, next)
				exclude, meaning, reread := waysOut(next)
				if next["actor"] != "AGENT" || !meaning || !reread && (key || step != "no fit") || exclude == key {
					t.Error(step, "exclude", exclude, "meaning", meaning, "reread", reread, next)
				}
			}
		})
	}
}

// A page without the column leads to the draft, which has it.
func TestCSVWayOutFromAPageWithoutTheColumn(t *testing.T) {
	check := contractCheck(t)
	e := csvTestEngine(t)
	for _, reason := range []string{analysis.CSVSearchIncomplete, analysis.NoFitCandidate} {
		d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 7, Terms: &analysis.CSVTerms{Stage: "CHANGE", Reason: reason, Index: 3}}
		next := e.CSVTermAlternatives(d)
		check(t, next)
		if args, _ := next["arguments"].(Object); next["action"] != "CALL_TOOL" || args["view"] != "TABLE_DRAFT" {
			t.Error(reason, next)
		}
	}
}
