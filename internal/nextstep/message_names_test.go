package nextstep

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestGenericOtherWordsMessage(t *testing.T) {
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 1,
		OtherWordsColumns: []analysis.CSVColumnRef{{Name: "data_posa", GenericOnly: true}, {Ordinal: 1, Name: "tipo_bacheca"}}}
	next := csvTestEngine(t).otherWords(d, Object{})
	hint := next["alternatives"].([]Object)[0]["userMessage"].(string)
	if !strings.Contains(hint, "solo proposte generiche: prova con altre parole") || runes(hint) > messageMax {
		t.Fatal(hint)
	}
	msg := next["userMessage"].(string)
	if next["reasonCode"] != CSVOtherWords || !strings.Contains(msg, "solo proposte generiche") || !strings.Contains(msg, "data_posa") || strings.Contains(msg, "tipo_bacheca") || runes(msg) > messageMax {
		t.Fatal(next)
	}
}

// The columns of a file often begin, or end, with the same words. A shortened
// message still shows as many different names as the columns that it names.
func TestShortenedNamesStayDifferent(t *testing.T) {
	differ := func(name, text string, want int) {
		t.Helper()
		shown := shownName.FindAllString(text, -1)
		slices.Sort(shown)
		if got := len(slices.Compact(shown)); got != want || runes(text) > messageMax {
			t.Errorf("%s: %d names of %d, %d characters: %s", name, got, want, runes(text), text)
		}
	}
	at := func(pattern string, n int) (out []string) {
		for _, word := range []string{"primaria", "secondaria", "prevalente", "agricola"}[:n] {
			out = append(out, fmt.Sprintf(pattern, word))
		}
		return out
	}
	e := csvTestEngine(t)
	id, review := strings.Repeat("a", 64), uuid.NewString()
	for name, pattern := range map[string]string{
		"start":  "codice attivita economica della impresa %s",
		"end":    "%s codice attivita economica della impresa",
		"middle": "codice attivita economica %s della impresa iscritta",
	} {
		var offers []analysis.CSVVocabularyOffer
		for _, field := range at(pattern, 4) {
			offers = append(offers, analysis.CSVVocabularyOffer{Name: field})
		}
		d := analysis.TableDraft{CSVPlan: &analysis.CSVReading{Fields: map[string]analysis.CSVField{}}}
		d.Start.CSV = &analysis.CSVBinding{Source: json.RawMessage(`{"projection":{"header":[],"columns":{}}}`)}
		text := automaticInstruction(d, offers)
		differ("vocabularies, "+name, text, strings.Count(text, "«"))

		d = analysis.TableDraft{AnalysisID: id, ReviewID: review, Revision: 1}
		for n, field := range at(pattern, 3) {
			d.OtherWordsColumns = append(d.OtherWordsColumns, analysis.CSVColumnRef{Ordinal: n, Name: field})
		}
		differ("other words, "+name, e.otherWords(d, Object{})["userMessage"].(string), 3)

		stop := e.csvNoProperty(id, review, 1, "CODE", analysis.CSVSearchSummary{Missing: at(pattern, 2)}, "", false)
		differ("no property, "+name, stop["userMessage"].(string), 2)

		o := &analysis.CSVOutcome{Unreadable: 3}
		for _, field := range at(pattern, 3) {
			o.Columns = append(o.Columns, analysis.CSVUnreadable{Name: field, Cells: 1})
		}
		told, _ := compose(messageMax, csvOutcomePieces(o)...)
		differ("outcome, "+name, told, 3)
	}
}

// Whatever the names are, the rule never makes two of them equal.
func TestShortNamesNeverMeet(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		names := make([]string, 2+r.IntN(5))
		for n := range names {
			// Few letters, so that starts and ends are often the same.
			name := make([]rune, 1+r.IntN(130))
			for i := range name {
				name[i] = 'a'
			}
			for range r.IntN(3) {
				name[r.IntN(len(name))] = []rune("bè…")[r.IntN(3)]
			}
			names[n] = string(name)
		}
		shown := names
		for _, width := range []int{100, 60, 40, 24} {
			shown = shortNames(names, width)
			for n := range names {
				for m := range n {
					if (names[n] == names[m]) != (shown[n] == shown[m]) {
						t.Fatalf("%d: %q and %q are shown as %q and %q", width, names[n], names[m], shown[n], shown[m])
					}
				}
			}
		}
	}
}
