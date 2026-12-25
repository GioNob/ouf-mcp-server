package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVOutcomeMessages(t *testing.T) {

	few := &analysis.CSVOutcome{Unreadable: 7, Columns: []analysis.CSVUnreadable{{Name: "data", Cells: 5}, {Name: strings.Repeat("è", 90), Cells: 2}}}
	named := " Celle illeggibili lasciate vuote: 7 («data» 5, «" + strings.Repeat("è", 20) + "…" + strings.Repeat("è", 19) + "» 2)."
	for size, want := range map[int]string{0: named, 200: named, 300: " Celle illeggibili lasciate vuote: 7."} {
		next := apiDone("READ_VERIFIED", "Dati.", "SUCCEEDED")
		AddCSVOutcome(next, few, strings.Repeat("l", size))
		if next["userMessage"] != "Dati."+want {
			t.Error(size, next["userMessage"])
		}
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

func TestCSVVisibilityMessage(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "12345678-1234-4234-8234-123456789abc"
	link := "https://review.invalid/trusted-human/published-data/?practice=" + id
	for n, want := range []string{"Nessuna colonna è pubblica", "Una colonna è pubblica", "Le colonne pubbliche sono 2"} {
		next := apiDone("READ_VERIFIED", "Lettura completata.", "SUCCEEDED")
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: &n, VisibilityURL: link, ClosedByOther: time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)}})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, want) || !strings.Contains(msg, "Il 25/12 un collega autorizzato") || !strings.HasSuffix(msg, link) || runes(msg) > 400 {
			t.Fatal(msg)
		}
	}
}
