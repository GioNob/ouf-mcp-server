package nextstep

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVOutcomeMessages(t *testing.T) {
	largest := &analysis.CSVOutcome{Excluded: 999_999_999, Unreadable: 999_999_999, Pending: 999_999_999}
	for _, all := range []bool{false, true} {
		plain := CSVReserved(all, nil)["userMessage"].(string)
		told := CSVReserved(all, largest)["userMessage"].(string)
		if !strings.HasPrefix(plain, "Il caricamento è terminato. ") || strings.Contains(plain, "Righe") || strings.Replace(told, csvOutcomeMessage(largest, 0), "", 1) != plain || utf8.RuneCountInString(told) > 400 {
			t.Error(plain, told)
		}
	}
	few := &analysis.CSVOutcome{Unreadable: 7, Columns: []analysis.CSVUnreadable{{Name: "data", Cells: 5}, {Name: strings.Repeat("è", 90), Cells: 2}}}
	named := " Celle illeggibili lasciate vuote: 7 («data» 5, «" + strings.Repeat("è", 20) + "…" + strings.Repeat("è", 19) + "» 2)."
	for size, want := range map[int]string{0: named, 200: named, 300: " Celle illeggibili lasciate vuote: 7."} {
		next := apiDone("READ_VERIFIED", "Dati.", "SUCCEEDED")
		AddCSVOutcome(next, few, strings.Repeat("l", size))
		if next["userMessage"] != "Dati."+want {
			t.Error(size, next["userMessage"])
		}
	}
	if told := CSVReserved(true, few)["userMessage"].(string); !strings.Contains(told, "illeggibili lasciate vuote: 7") || utf8.RuneCountInString(told) > 400 {
		t.Error(told)
	}
	for _, base := range []string{"Dati.", "Dati." + csvLinksAdvice} {
		for want, o := range map[string]*analysis.CSVOutcome{
			base: nil,
			"Dati. Celle illeggibili lasciate vuote: 1.": {Unreadable: 1},
			"Dati. Righe escluse: 2.":                    {Excluded: 2},
			"Dati. Valori dubbi al caricamento: 3.":      {Pending: 3},
		} {
			next := apiDone("READ_VERIFIED", base, "SUCCEEDED")
			AddCSVOutcome(next, o, "")
			if next["userMessage"] != want {
				t.Error(next["userMessage"], want)
			}
		}
	}
}
