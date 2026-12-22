package nextstep

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestCSVPublishedDataMessageLimit(t *testing.T) {
	const origin = "https://review.invalid"
	const practice = "12345678-4321-4321-8321-123456789012"
	const link = origin + "/trusted-human/published-data/?practice=" + practice
	const suffix = " Puoi vedere i dati qui: " + link
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	for _, size := range []int{400, 401} {
		message := strings.Repeat("è", size-utf8.RuneCountInString(suffix))
		next := apiDone("READ_VERIFIED", message, "SUCCEEDED")
		AddPublishedDataLink(next, practice, link)
		if size == 400 {
			message += suffix
		}
		if next["userMessage"] != message || next["human"] != nil {
			t.Error("unexpected link at message boundary", size)
		}
	}
}
