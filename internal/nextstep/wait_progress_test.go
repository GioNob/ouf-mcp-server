package nextstep

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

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
