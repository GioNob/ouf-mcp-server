package nextstep

import (
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Voce 115: an approved single proposal is published by the person in the
// THS. The chat gives the link and waits; it never says that publishing is
// already under way.
func TestApprovedProposalAsksThePersonToPublish(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	var c manifest.Capability
	for _, candidate := range m.Capabilities {
		if candidate.ToolName == "semantic.proposal.read" {
			c = candidate
		}
	}
	var issued manifest.Rule
	e := Engine{Errors: m.NextErrors, Valid: func(string, Object) bool { return true },
		Issue: func(r manifest.Rule, args, obs Object) Object {
			issued = r
			return (WaitRef{Read: r.Tool, Args: args, Reason: r.Reason, Decision: r.Decision, URL: "https://ths.invalid/review"}).Next("token")
		}}
	next := e.Evaluate(c, m.NextPolicies[c.NextPolicy], Object{"commandKey": "k"}, Object{"state": "APPROVED", "commandKey": "k", "version": "1"}, false)
	message, _ := next["userMessage"].(string)
	human, _ := next["human"].(Object)
	if issued.Reason != manifest.PracticeProposalPublication || next["action"] != "WAIT_FOR_HUMAN" || human["reviewUrl"] == nil ||
		!strings.Contains(message, "Pubblica") || strings.Contains(message, "in corso") {
		t.Fatal("the person must publish an approved proposal in the THS", next)
	}
}
