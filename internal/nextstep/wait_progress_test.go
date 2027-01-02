package nextstep

import (
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestWaitReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := signedEngine(t, Engine{Valid: func(string, Object) bool { return true }, WaitMaxSeconds: 3600})
		start := time.Now()
		end := start.Add(time.Hour)
		check := func(name string, build func() Object) WaitRef {
			t.Helper()
			first := build()
			args, _ := first["arguments"].(Object)
			token, _ := args["waitRef"].(string)
			ref, err := e.Signer.Open(token, e.Binding)
			if err != nil {
				t.Fatalf("%s missing wait: %v", name, err)
			}
			time.Sleep(2 * time.Second)
			if !reflect.DeepEqual(first, build()) {
				t.Errorf("%s changed on replay", name)
			}
			return ref
		}
		for _, reason := range []string{AnalysisRunning, "SEM_DISCOVERY_RATE_LIMITED", "SEM_CANDIDATES_RATE_LIMITED", "SEM_BATCH_RATE_LIMITED"} {
			ref := check(reason, func() Object {
				return e.WithAnalysisStart("analysis", start).BatchStatusNext("analysis", reason, start)
			})
			if ref.Since != start.UnixMilli() {
				t.Fatal("lost batch start")
			}
		}
		check("undated batch", func() Object {
			return e.WithAnalysisStart("legacy", time.Time{}).BatchStatusNext("legacy", AnalysisRunning, time.Time{})
		})
		const read = "semantic.proposal.read"
		args := Object{"commandKey": "fixture"}
		obs := Object{"replay": true, "readTool": read, "readArguments": args, "notBefore": start.Add(15 * time.Minute).Format(time.RFC3339Nano)}
		build := func() Object {
			return e.Evaluate(manifest.Capability{ToolName: "semantic.approval.request"}, manifest.Policy{Read: read}, args, obs, false)
		}
		firstSeen := time.Now()
		ref := check("first observation", build)
		if ref.Since != firstSeen.UnixMilli() {
			t.Fatal("lost first observation")
		}
		obs["createdAt"] = start.Format(time.RFC3339Nano)
		if check("owner creation", build).Since != start.UnixMilli() {
			t.Fatal("lost creation time")
		}
		check("review", func() Object {
			return e.Signer.TableReview(e.Binding, "analysis", 1, "REVIEW", "https://example.test/review", end)
		})
		check("human", func() Object {
			return e.Signer.Issue(e.Binding, manifest.Rule{Tool: read, Decision: "RECHECK"}, args,
				Object{"version": "1", "expiresAt": end.Format(time.RFC3339Nano)}, OwnerLink("https://example.test/review", end.Format(time.RFC3339Nano), time.Now()), time.Now())
		})
	})
}

func TestCSVProgressEvidence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := signedEngine(t, Engine{Valid: func(string, Object) bool { return true }, WaitMaxSeconds: 3600})
		now := time.Now()
		created := now.Add(-20 * time.Minute)
		status := pollTarget(t, e, e.BatchStatusNext("analysis", AnalysisRunning, created))
		if status.Since != now.UnixMilli() || status.Deadline != created.Add(time.Hour).UTC().Format(time.RFC3339Nano) {
			t.Error("wrong STATUS clock", status.Since, status.Deadline)
		}
		end := now.Add(time.Hour)
		station, first := e.CSVNext("analysis", analysis.CSVPin{}, analysis.CSVRevision{State: "AUTHORIZED"}, end)
		ref := pollTarget(t, e, first)
		time.Sleep(9 * time.Minute)
		obs := Object{"analysisId": "analysis", "revision": 2, "station": station, "data": Object{"status": "RUNNING"}}
		next := e.CSVSentWait("analysis", time.Now(), end)
		e.Signer.ContinuePoll(e.Binding, next, ref, obs)
		ref = pollTarget(t, e, next)
		if ref.Since != time.Now().UnixMilli() {
			t.Error("lost first CSV transition")
		}
		delete(obs, "data")
		time.Sleep(time.Minute)
		failed := e.CSVSentWait("analysis", time.Now(), end)
		e.Signer.ContinuePoll(e.Binding, failed, ref, obs)
		if got := pollTarget(t, e, failed); got.Progress != ref.Progress || got.Since != ref.Since {
			t.Error("unreadable CSV reset progress")
		}
	})
}

func TestWaitProgressEvidence(t *testing.T) {
	for _, empty := range []Object{nil, {}, {"station": "ATTESA_LOTTO", "revision": 4}, {"status": 503}, {"status": "  ", "counts": Object{}}, {"state": "RUNNING", "unchanged": true}, {"status": "FAILED", "retryable": true}} {
		if progressMark(empty) != "" {
			t.Errorf("empty or failed observation counted: %v", empty)
		}
	}
	for _, field := range []string{"runState", "run_state", "activationProgress", "recoveryAction", "recoveryState", "outcome", "completedCandidateCount"} {
		mark := func(value string) string {
			o := Object{"state": "RUNNING", field: value}
			if field == "activationProgress" {
				o[field] = Object{"readiness_phase": value}
			}
			return progressMark(o)
		}
		if mark("CHECKING") == mark("ACTIVATING") {
			t.Error("ignored", field)
		}
	}
	for _, cause := range []string{"ACCESS", "CONFIGURATION", "SERVICE"} {
		next := (WaitRef{}).Background(csvHoldMessage(cause), false)
		if strings.Contains(next["userMessage"].(string), "amministratore") != (cause != "SERVICE") {
			t.Error("administrator advice", cause)
		}
	}
}
