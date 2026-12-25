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

// The card is shown only at the address of our own THS, however it is written.
// Otherwise the chat tells the true cause and keeps looking: once somebody
// corrects the address the card appears.
func TestReviewCardOnlyAtOurAddress(t *testing.T) {
	e := csvTestEngine(t)
	e.Signer, _ = NewSigner(make([]byte, 32))
	e.Binding = []byte("fixture")
	id, practice, end := strings.Repeat("a", 64), uuid.NewString(), time.Now().Add(time.Hour)
	e.Issue = func(r manifest.Rule, _, obs Object) Object {
		return Object{"action": r.Action, "human": Object{"reviewUrl": obs["reviewUrl"]}}
	}
	const own, shown, foreign, missing = "https://ths.example.test", "", "non è quello della nostra THS", "l’indirizzo della THS manca o non è valido"
	for _, c := range []struct{ origin, link, cause string }{
		{own, own + "/card/1?x=1", shown},
		{own + ":8443", own + ":8443/card", shown},
		{own + "/", own + "/card", shown},
		{own, "https://THS.Example.Test/card", shown},
		{"https://THS.example.test", own + "/card", shown},
		{own, "HTTPS://ths.example.test/card", shown},
		{own, own + ":443/card", shown},
		{own + ":443", own + "/card", shown},
		{own, own + "/x?next=https://evil.invalid", shown},
		{own, "https://other.example.test/card", foreign},
		{own, own + ".evil.invalid/card", foreign},
		{own, own + "@evil.invalid/card", foreign},
		{own, own + ":8443/card", foreign},
		{own + ":8443", own + "/card", foreign},
		{own, "http://ths.example.test/card", foreign},
		{own, "http://ths.example.test:443/card", foreign},
		{own, own + "./card", foreign},
		{own, "https://user@ths.example.test/card", foreign},
		{own, own + ":pw@evil.invalid/card", foreign},
		{own, own + `\@evil.invalid/card`, foreign},
		{own, own + "%2eevil.invalid/card", foreign},
		{own, "//ths.example.test/card", foreign},
		{own, "https:ths.example.test/card", foreign},
		{own, "https://a.ths.example.test/card", foreign},
		{own, "https://ths-example.test/card", foreign},
		{own, own + "/card\nhttps://evil.invalid", foreign},
		// A capital letter outside A-Z is another name, even when its small form is ours.
		{"https://ths-link.example.test", "https://ths-l\u0130nk.example.test/card", foreign},
		{"https://ths-link.example.test", "https://ths-l%C4%B0nk.example.test/card", foreign},
		{"https://ths-link.example.test", "https://ths-lin\u212a.example.test/card", foreign},
		{"https://ths-link.example.test", "https://THS-LINK.example.test/card", shown},
		{own + "/base", own + "/base/card", missing},
		{"http://ths.example.test", own + "/card", missing},
		{"", own + "/card", missing},
	} {
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", c.origin)
		r := analysis.CSVRevision{State: "IN_REVIEW", Basis: json.RawMessage(`{"plan":{}}`), ReviewURL: c.link, ReviewEnd: end}
		_, card := e.CSVNext(id, analysis.CSVPin{}, r, end)
		recheck := func(end time.Time) Object {
			return e.CSVPracticeNext(Object{}, Object{"sourceId": "source", "onboardingVersionId": practice, "expiresAt": end.UTC().Format(time.RFC3339Nano)},
				analysis.CSVPracticeState{Recheck: true, Link: c.link}, nil)
		}
		for name, step := range map[string]Object{"card": card, "recheck": recheck(end)} {
			human, _ := step["human"].(Object)
			if c.cause == shown {
				if step["action"] != "WAIT_FOR_HUMAN" || human["reviewUrl"] != c.link {
					t.Error("not shown", name, c.origin, c.link, step)
				}
				continue
			}
			raw, _ := json.Marshal(step)
			if step["action"] == "WAIT_FOR_HUMAN" || step["action"] == "BLOCKED" || strings.Contains(string(raw), c.link) {
				t.Error("shown, or the wait ended", name, c.origin, c.link, string(raw))
			}
			if message, _ := step["userMessage"].(string); !strings.Contains(message, c.cause) || strings.Contains(message, "Aggiorna la scheda") {
				t.Error("cause not told", name, c.origin, c.link, message)
			}
		}
		// An expired card has no link to show, but the cause is still true.
		if message, _ := recheck(end.Add(-2 * time.Hour))["userMessage"].(string); !strings.Contains(message, c.cause) || (c.cause == shown) != strings.Contains(message, "Aggiorna la scheda") {
			t.Error("expired", c.origin, c.link, message)
		}
	}
}

// The page of the published data follows the same rule, and nothing else.
func TestPublishedDataLinkAtOurAddress(t *testing.T) {
	practice := uuid.NewString()
	page := "/trusted-human/published-data/?practice=" + practice
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.example.test")
	for link, want := range map[string]bool{
		"https://ths.example.test" + page:          true,
		"https://THS.example.test:443" + page:      true,
		"https://ths.example.test:8443" + page:     false,
		"https://ths.example.test.invalid" + page:  false,
		"https://user@ths.example.test" + page:     false,
		"https://ths.example.test" + page + "&x=1": false,
		"https://ths.example.test" + page + "#x":   false,
		"https://ths.example.test" + page + "#":    false,
		"https://ths.example.test/x" + page:        false,
		"https://ths.example.test/%74" + page[2:]:  false,
	} {
		if publishedDataLink(practice, link) != want {
			t.Error(link)
		}
	}
	if publishedDataLink("x", "https://ths.example.test/trusted-human/published-data/?practice=x") {
		t.Error("not a practice")
	}
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "")
	if publishedDataLink(practice, "https://ths.example.test"+page) {
		t.Error("no configuration")
	}
}
