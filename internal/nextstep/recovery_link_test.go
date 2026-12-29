package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestUnavailableRecoveryLinkExplainsTurn(t *testing.T) {
	s, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for _, tc := range []struct {
		link        LinkResult
		deadline    time.Duration
		action, who string
	}{
		{LinkResult{}, time.Hour, "BLOCKED", "responsabile operativo"},
		{OwnerLink("https://review.invalid/run", now.Add(-time.Hour).Format(time.RFC3339), now), time.Hour, "BLOCKED", "responsabile operativo"},
		{LinkResult{Status: LinkDenied, Capability: "recovery.permission", Reason: "NO_APPLICABLE_GRANT"}, time.Hour, "BLOCKED", "amministratore"},
		{LinkResult{Status: LinkTransient, RetryAfter: "60"}, time.Hour, "POLL", "Ricontrollo io"},
		{LinkResult{Status: LinkTransient, RetryAfter: "60"}, time.Second, "BLOCKED", "responsabile operativo"},
	} {
		n := s.Issue([]byte("actor"), manifest.Rule{Tool: "ouf.ingestion.status"}, Object{"sourceId": "s"}, Object{"decisionDeadline": now.Add(tc.deadline).Format(time.RFC3339Nano), "runId": "r", "expectedVersion": 1}, tc.link, now)
		Guide(n)
		wire, _ := json.Marshal(n)
		msg := n["userMessage"].(string)
		if n["action"] != tc.action || !strings.Contains(msg, "ferma") || !strings.Contains(msg, tc.who) || strings.Contains(string(wire), "reviewUrl") || strings.Contains(msg, "THS") || strings.Contains(msg, "apri") {
			t.Fatal(n)
		}
		if tc.action == "POLL" && (n["tool"] != "ouf.wait" || n["pollAfterSeconds"].(int) < 60) {
			t.Fatal(n)
		}
	}
}
