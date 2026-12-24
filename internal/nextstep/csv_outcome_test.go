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
		if !strings.HasPrefix(plain, "Il caricamento è terminato. ") || strings.Contains(plain, "Righe") || strings.Replace(told, csvOutcomeMessage(largest), "", 1) != plain || utf8.RuneCountInString(told) > 400 {
			t.Error(plain, told)
		}
	}
	for _, base := range []string{"Dati.", "Dati." + csvLinksAdvice} {
		for want, o := range map[string]*analysis.CSVOutcome{
			base: nil,
			"Dati. Celle illeggibili lasciate vuote: 1.": {Unreadable: 1},
			"Dati. Righe escluse: 2.":                    {Excluded: 2},
			"Dati. Codici in attesa di conferma: 3.":     {Pending: 3},
		} {
			next := apiDone("READ_VERIFIED", base, "SUCCEEDED")
			AddCSVOutcome(next, o)
			if next["userMessage"] != want {
				t.Error(next["userMessage"], want)
			}
		}
	}
}
