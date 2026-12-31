package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVExits(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	e := signedEngine(t, Engine{Valid: func(string, Object) bool { return true }})
	p := analysis.CSVPin{SourceID: "source", PracticeRef: uuid.NewString(), ProfileHash: "sha256:" + strings.Repeat("a", 64)}
	id := strings.Repeat("a", 64)
	end := time.Now().Add(time.Hour)
	initial := orchestration.CSVContinuation{SourceID: p.SourceID, PracticeRef: p.PracticeRef, ProfileHash: p.ProfileHash, State: "HELD", WorkflowState: "SUPERSEDED", Terminal: true, Next: orchestration.CSVDirective{Contract: Contract, Action: "BLOCKED", Actor: "AGENT", Reason: "CSV_DUPLICATE"}}
	t.Run("duplicate", func(t *testing.T) {
		c := initial
		r := analysis.CSVRevision{State: "HELD", Continuation: &c}
		link := "https://ouf.example/trusted-human/published-data/?practice=" + uuid.NewString()
		r.DuplicateLink = link
		_, model := e.CSVNext(id, p, r, end)
		for _, n := range []Object{e.CSVDeclared(nil, Object{"visibilityUrl": link, "workflowState": c.WorkflowState, "state": c.State, "next": Object{"contract": Contract, "action": "BLOCKED", "reasonCode": "CSV_DUPLICATE"}}, &c), model} {
			alts, _ := n["alternatives"].([]Object)
			if n["action"] != "BLOCKED" || !strings.Contains(n["userMessage"].(string), link) || len(alts) != 1 || alts[0]["tool"] != "source.onboarding.read" || alts[0]["arguments"].(Object)["onboardingVersionId"] != p.PracticeRef {
				t.Error(n)
			}
		}
	})
	t.Run("stopped search", func(t *testing.T) {
		c := initial
		r := analysis.CSVRevision{State: "HELD", Continuation: &c}
		c.WorkflowState, c.Next.Reason = "WITHDRAWN", "CSV_WITHDRAWN"
		r.ExecutionStop = "WITHDRAWN"
		n := e.CSVMissingNext(Object{"practiceRef": p.PracticeRef, "sourceId": p.SourceID}, analysis.CSVMissing{Step: analysis.CSVMissingStopped, AnalysisID: id, Pin: p, Revision: r}, nil)
		if n["reasonCode"] != "CSV_WITHDRAWN" || !strings.Contains(n["userMessage"].(string), "ritirata") {
			t.Error(n)
		}
	})
	t.Run("rejected", func(t *testing.T) {
		c := initial
		r := analysis.CSVRevision{State: "HELD", Continuation: &c}
		r.State, c.State, c.WorkflowState, c.Next.Action, c.Next.Reason, c.Next.Outcome = "REJECTED", "REJECTED", "REJECTED", "DONE", "CSV_REJECTED", "REJECTED_BY_HUMAN"
		_, n := e.CSVNext(id, p, r, end)
		if n["outcome"] != "REJECTED_BY_HUMAN" || !strings.Contains(n["userMessage"].(string), "rifiutata") {
			t.Error(n)
		}
	})
	t.Run("terms", func(t *testing.T) {
		c := initial
		r := analysis.CSVRevision{State: "HELD", Continuation: &c}
		r.State, c.State, c.WorkflowState, c.Terminal = "IN_REVIEW", "IN_REVIEW", "IN_REVIEW", false
		c.Next = orchestration.CSVDirective{Actor: "HUMAN_THS", Action: "BLOCKED", Reason: orchestration.CSVTermRecheck}
		c.ChallengeStatus, c.AllowedActions = "EXPIRED", []string{"HUMAN_RECHECK", "READ_AGAIN"}
		_, n := e.CSVNext(id, p, r, end)
		ref := pollTarget(t, e, n)
		if ref.Read != "source.analysis.read" || ref.Args["analysisId"] != id || ref.URL != "" || !strings.Contains(n["userMessage"].(string), "termini") {
			t.Error(n["userMessage"])
		}
	})
	t.Run("correction", func(t *testing.T) {
		c := initial
		c.State, c.Terminal = "BLOCKED", false
		c.Next = orchestration.CSVDirective{Action: "BLOCKED", Actor: "AGENT", Reason: "GROUP_MISSING"}
		pin := p
		pin.Verification = "PROFILE_VERIFIED"
		rev := analysis.CSVRevision{State: "BLOCKED", Continuation: &c, Reasons: []string{c.Next.Reason}}
		rev.FailedRules = append(rev.FailedRules, orchestration.FailedRule{Code: c.Next.Reason})
		_, n := e.CSVNext(id, pin, rev, end)
		a, _ := n["arguments"].(Object)
		if a["view"] != "TABLE_DRAFT" || strings.Contains(n["userMessage"].(string), c.Next.Reason) {
			t.Error(n)
		}
	})
	t.Run("budget", func(t *testing.T) {
		c := initial
		c.Terminal = false
		c.Next = orchestration.CSVDirective{Action: "POLL", Reason: "CSV_VERIFYING"}
		rev := analysis.CSVRevision{State: "HELD", StoppedAt: "VERIFYING", DraftRevision: 1, CommandKey: uuid.NewString(), Reading: &analysis.CSVReading{}, Reasons: []string{orchestration.AttemptBudgetCode}, Continuation: &c}
		_, n := e.CSVNext(id, p, rev, end)
		options, _ := n["alternatives"].([]Object)
		if n["action"] != "BLOCKED" || n["reasonCode"] != orchestration.AttemptBudgetCode || len(options) != 1 || options[0]["tool"] != "source.analysis.decide" || options[0]["arguments"].(Object)["commandKey"] != rev.RecoveryKey() {
			t.Fatal(n["action"], n["reasonCode"])
		}
	})
}
