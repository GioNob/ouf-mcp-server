package nextstep

import (
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// The contract reserves a fifth choice for the source API. A complete summary
// with an open request offered five and the chat got NEXT_CONTRACT_INVALID.
func TestSummaryOffersAtMostFourChoices(t *testing.T) {
	e := Engine{Valid: func(string, Object) bool { return true }}
	s := analysis.Summary{Onboarding: true, Counts: analysis.Counts{Total: 1, Matched: 1}, Hint: analysis.Hint{
		RequestID:      "11111111-1111-4111-8111-111111111111",
		UnitProfileRef: &analysis.UnitProfileRef{UnitRef: "sheet:0"},
	}}
	choices, _ := e.SummaryNext("analysis", "SUMMARY", "", s)["alternatives"].([]Object)
	if len(choices) != 4 || choices[3]["tool"] != "source.onboarding.create" {
		t.Fatal(len(choices), choices)
	}
}
