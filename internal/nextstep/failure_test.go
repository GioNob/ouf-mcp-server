package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Voce 111 (D-155): a refused step reaches the operator only for a fault
// that a person must repair, and then the fault is described.
func TestFailureTableRoutesEveryRefusal(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var c manifest.Capability
	for _, candidate := range m.Capabilities {
		if candidate.ToolName == "source.analysis.read" {
			c = candidate
		}
	}
	policy := m.NextPolicies[c.NextPolicy]
	id := strings.Repeat("a", 64)
	read := Object{"analysisId": id, "view": "STATUS"}
	engine := func(attempt int) Engine {
		return signedEngine(t, Engine{Errors: m.NextErrors, Now: func() time.Time { return now }, RetryAttempt: attempt,
			Valid: func(tool string, args Object) bool { return tool != "source.analysis.read" || args["analysisId"] == id }})
	}

	for code, entry := range failureTable {
		next := engine(0).Evaluate(c, policy, read, Object{"code": code}, true)
		if entry.class != FailureRepair && next["actor"] == "OPERATOR" && entry.class != FailureFinal {
			t.Errorf("%s (%s) reached the operator: %v", code, entry.class, next)
		}
		if entry.class == FailureRepair && (next["actor"] != "OPERATOR" || next["userMessage"] != entry.repair || entry.repair == "") {
			t.Errorf("%s: a fault must be described to the operator: %v", code, next)
		}
		if entry.class == FailureRetry {
			args := Object{"analysisId": id, "view": "ROW_MODEL", "offset": 3, "expectedRevision": 2}
			obs := Object{"code": code, "retryable": false}
			e := engine(2)
			retry := pollTarget(t, e, e.BatchNext(c.ToolName, args, obs, true))
			due, _ := time.Parse(time.RFC3339Nano, retry.NotBefore)
			if retry.Read != c.ToolName || argumentDigest(retry.Args) != argumentDigest(args) || retry.Reason != code || retry.Attempt != 2 || due.Before(now.Add(RetryWait(2))) {
				t.Fatal("lost batch read or retry floor", retry)
			}
			stop := engine(analysis.MaxRetryAttempts).BatchNext(c.ToolName, args, obs, true)
			if stop["reasonCode"] != orchestration.AttemptBudgetCode || stop["action"] != "BLOCKED" || !strings.Contains(stop["userMessage"].(string), code) {
				t.Fatal("missing exhaustion diagnosis", stop)
			}
			if e.BatchNext("source.analysis.decide", args, obs, true)["action"] == "POLL" {
				t.Fatal("command replay")
			}
			e.RetryDeadline = now.Add(time.Second)
			if e.BatchNext(c.ToolName, args, obs, true)["reasonCode"] != orchestration.AttemptBudgetCode {
				t.Fatal("extended the signed cutoff")
			}
			ref := pollTarget(t, engine(0), next)
			if ref.Read != "source.analysis.read" || ref.Args["view"] != "STATUS" || ref.Reason != code {
				t.Errorf("%s: an unavailability must resume the same read: %v", code, ref)
			}
		}
	}

	// Waits grow with each retry of the same step, up to 15 minutes.
	var last time.Duration
	for attempt := range 7 {
		ref := pollTarget(t, engine(attempt), engine(attempt).Evaluate(c, policy, read, Object{"code": "ANALYSIS_CLOCK_UNVERIFIED"}, true))
		at, _ := time.Parse(time.RFC3339Nano, ref.NotBefore)
		wait := at.Sub(now)
		if wait < last || wait > RetryLongestWait || ref.Attempt != attempt {
			t.Fatal("retry waits must grow up to 15 minutes", attempt, wait, ref.Attempt)
		}
		last = wait
	}
	if last != RetryLongestWait {
		t.Fatal("the longest retry wait is 15 minutes", last)
	}

	// A malformed request goes back to the agent with the argument named.
	plan := Object{"assetId": "x"}
	for _, candidate := range m.Capabilities {
		if candidate.ToolName == "source.analysis.plan" {
			c = candidate
		}
	}
	problems := ArgumentProblems(`validating root: required: missing properties: ["analysisId","profileId"]`)
	next := engine(0).Evaluate(c, m.NextPolicies[c.NextPolicy], plan, Object{"code": "INVALID_TOOL_ARGUMENTS", "invalidArguments": problems}, true)
	alts, _ := next["alternatives"].([]Object)
	message, _ := next["userMessage"].(string)
	if next["action"] != "BLOCKED" || next["actor"] != "AGENT" || len(alts) == 0 || alts[0]["tool"] != "source.analysis.plan" ||
		!strings.Contains(message, "analysisId, profileId") {
		t.Fatal("a malformed request must be corrected by the agent", next)
	}
	if strings.Contains(ArgumentProblemsText(`validating /properties/analysisId: pattern: "secret" does not match`), "secret") {
		t.Fatal("argument values must never be repeated")
	}
}

func ArgumentProblemsText(message string) string {
	return Correction("INVALID_TOOL_ARGUMENTS", "source.analysis.read", ArgumentProblems(message))["userMessage"].(string)
}
