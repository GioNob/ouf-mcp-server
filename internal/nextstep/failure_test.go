package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Voce 111 (D-155): a refused step reaches the operator only for a fault
// that a person must repair, and then the fault is described.
func TestLateAuthorizedRead48Hours(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	e := signedEngine(t, Engine{Now: func() time.Time { return now }, RetryAttempt: 129, Valid: func(string, Object) bool { return true }})
	args := Object{"analysisId": strings.Repeat("a", 64), "view": "ROW_MODEL"}
	issue := func(obs Object) WaitRef {
		return pollTarget(t, e, e.ownerPoll("TRANSIENT_OWNER_WAIT", "source.analysis.read", args, obs, []string{"SUCCEEDED", "FAILED"}))
	}
	local := issue(Object{})
	bound := issue(Object{"expiresAt": now.Add(time.Hour).Format(time.RFC3339Nano)})
	now = now.Add(48 * time.Hour)
	if e.ResumeLocalRead(bound) != nil {
		t.Fatal("owner cutoff extended")
	}
	ref := pollTarget(t, e, e.ResumeLocalRead(local))
	due, _ := time.Parse(time.RFC3339Nano, ref.NotBefore)
	if !due.Equal(now.Add(15*time.Minute)) || ref.Attempt != 129 || argumentDigest(args) != argumentDigest(ref.Args) {
		t.Fatal(ref)
	}
	local.Read = "source.analysis.decide"
	if e.ResumeLocalRead(local) != nil {
		t.Fatal("command replay")
	}
}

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
			if code == "OWNER_REQUEST_FAILED" {
				// Unlike a specific availability code, the masked code alone
				// cannot override an explicit refusal.
				if got := engine(0).BatchNext(c.ToolName, args, obs, true); got["action"] != "BLOCKED" {
					t.Errorf("explicit refusal became %v", got["action"])
				}
				obs = Object{"code": code, "status": 503}
			}
			e := engine(2)
			retry := pollTarget(t, e, e.BatchNext(c.ToolName, args, obs, true))
			due, _ := time.Parse(time.RFC3339Nano, retry.NotBefore)
			if retry.Read != c.ToolName || argumentDigest(retry.Args) != argumentDigest(args) || retry.Reason != code || retry.Attempt != 2 || due.Before(now.Add(RetryWait(2))) {
				t.Fatal("lost batch read or retry floor", retry)
			}
			slow := engine(analysis.MaxRetryAttempts)
			slow.RetryDeadline = now.Add(-24 * time.Hour)
			continued := pollTarget(t, slow, slow.BatchNext(c.ToolName, args, obs, true))
			at, _ := time.Parse(time.RFC3339Nano, continued.NotBefore)
			if at.Before(now.Add(RetryLongestWait)) || continued.Attempt != analysis.MaxRetryAttempts || argumentDigest(continued.Args) != argumentDigest(args) {
				t.Fatal(continued)
			}
			if e.BatchNext("source.analysis.decide", args, obs, true)["action"] == "POLL" {
				t.Fatal("command replay")
			}
			e.RetryDeadline = now.Add(time.Second)
			if e.BatchNext(c.ToolName, args, obs, true)["action"] != "POLL" {
				t.Fatal("lost retry")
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

func TestLocalPollBeforeOwnerDeadline(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := now.Add(time.Minute)
	e := signedEngine(t, Engine{Now: func() time.Time { return now }, RetryAttempt: 4})
	for _, seconds := range []int{0, 75} {
		obs := Object{"waitUntil": end.Format(time.RFC3339Nano)}
		if seconds != 0 {
			obs["retryAfterSeconds"] = seconds
		}
		ref := pollTarget(t, e, e.ownerPoll("OWNER_REQUEST_FAILED", "semantic.get", Object{}, obs, []string{"DONE"}))
		due, err := time.Parse(time.RFC3339Nano, ref.NotBefore)
		if err != nil || ref.Deadline != obs["waitUntil"] || !due.After(now) ||
			seconds == 0 && !due.Before(end) || seconds != 0 && due.Before(now.Add(75*time.Second)) {
			t.Errorf("owner delay %ds: due %v, expiry %v", seconds, ref.NotBefore, ref.Deadline)
		}
	}
	owner := end.Add(time.Minute)
	if at := PickerCheckAt(nil, now, owner, end); at.Before(owner) {
		t.Errorf("picker ignored owner floor %v: %v", owner, at)
	}
}

func ArgumentProblemsText(message string) string {
	return Correction("INVALID_TOOL_ARGUMENTS", "source.analysis.read", ArgumentProblems(message))["userMessage"].(string)
}
