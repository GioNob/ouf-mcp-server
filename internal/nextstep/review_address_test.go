package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

// The card is shown only at the address of our own THS. With any other one the
// chat says so and keeps looking: once the owner is corrected the card appears.
func TestReviewCardOnlyAtOurAddress(t *testing.T) {
	e := csvTestEngine(t)
	e.Signer, _ = NewSigner(make([]byte, 32))
	e.Binding = []byte("fixture")
	id, end := strings.Repeat("a", 64), time.Now().Add(time.Hour)
	e.Issue = func(r manifest.Rule, _, obs Object) Object {
		return Object{"action": r.Action, "human": Object{"reviewUrl": obs["reviewUrl"]}}
	}
	for _, c := range []struct {
		origin, link string
		shown        bool
	}{
		{"https://ths.example.test", "https://ths.example.test/card/1?x=1", true},
		{"https://ths.example.test:8443", "https://ths.example.test:8443/card", true},
		{"https://ths.example.test/", "https://ths.example.test/card", true},
		{"https://ths.example.test", "https://other.example.test/card", false},
		{"https://ths.example.test", "https://ths.example.test.evil.invalid/card", false},
		{"https://ths.example.test", "https://ths.example.test@evil.invalid/card", false},
		{"https://ths.example.test", "https://ths.example.test:8443/card", false},
		{"https://ths.example.test", "http://ths.example.test/card", false},
		{"", "https://ths.example.test/card", false},
	} {
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", c.origin)
		r := analysis.CSVRevision{State: "IN_REVIEW", Basis: json.RawMessage(`{"plan":{}}`), ReviewURL: c.link, ReviewEnd: end}
		_, card := e.CSVNext(id, analysis.CSVPin{}, r, end)
		recheck := e.CSVPracticeNext(Object{}, Object{"sourceId": "source", "onboardingVersionId": uuid.NewString(), "expiresAt": end.UTC().Format(time.RFC3339Nano)},
			analysis.CSVPracticeState{Recheck: true, Link: c.link}, nil)
		for name, step := range map[string]Object{"card": card, "recheck": recheck} {
			raw, _ := json.Marshal(step)
			if (step["action"] == "WAIT_FOR_HUMAN") != c.shown || strings.Contains(string(raw), c.link) != c.shown {
				t.Error(name, c.origin, c.link, string(raw))
			}
			if !c.shown && step["action"] == "BLOCKED" {
				t.Error("the wait ended", name, string(raw))
			}
		}
		if message, _ := card["userMessage"].(string); !c.shown && !strings.Contains(message, "non è quello della nostra THS") {
			t.Error("reason not told", message)
		}
	}
}
