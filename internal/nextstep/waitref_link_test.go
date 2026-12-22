package nextstep

import (
	"strings"
	"testing"
	"time"
)

// A chat may relay only userMessage before ouf.wait: without the link the person is stuck.
func TestHumanWaitMessageCarriesTheLink(t *testing.T) {
	const link = "https://gateway.example.test/trusted-human/managed-files/?handoff=7f0f5f7e-9b0e-4c57-8a53-0c4f4c1f8a11"
	end := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	for _, decision := range []string{"CHOOSE_FILE", "ENTER_SOURCE_CREDENTIAL", "CONFIRM_SOURCE_TIME_ZERO", "REVIEW"} {
		r := WaitRef{Decision: decision, Reason: "HUMAN", URL: link, Deadline: end}
		if text := r.Next("token")["userMessage"].(string); !strings.Contains(text, link) {
			t.Fatal(decision, text)
		}
		r.URL = link + strings.Repeat("a", 400)
		if text := r.Next("token")["userMessage"].(string); len([]rune(text)) > 400 || strings.Contains(text, "Link:") {
			t.Fatal("message over the contract limit", decision, text)
		}
	}
}
