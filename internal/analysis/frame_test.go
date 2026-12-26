package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestFrameMaintenance(t *testing.T) {
	now := time.Now()
	const code = "SEM_DISCOVERY_FRAME_NOT_DRAINED"
	r := CSVMeaningRetry{Stop: code, Started: now.Add(-time.Hour), Deadline: now.Add(time.Hour), Attempts: 7, Due: now.Add(time.Minute)}
	want := r
	want.Stop = ""
	r.reopen(now, BatchStart{})
	if r != want {
		t.Fatal(r)
	}
	r.Stop, r.Attempts = code, MaxRetryAttempts
	r.reopen(now, BatchStart{})
	if r.Stop != orchestration.AttemptBudgetCode {
		t.Fatal(r)
	}
	obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Problem: &orchestration.Problem{Status: 409, Code: code, RetryAfter: "90"}}, nil, now)
	p := CSVPipeline{Retry: CSVMeaningRetry{Started: now, Attempts: MaxRetryAttempts - 1}}
	p.columnFailures(now, []error{attemptFailure(ownerDecision(orchestration.Mandate, obs, nil, now), nil)})
	if p.Retry.Stop != orchestration.AttemptBudgetCode {
		t.Fatal(p.Retry)
	}
	for _, op := range []orchestration.AttemptOperation{orchestration.Mandate, orchestration.ReadOwner, orchestration.CSVSearch, orchestration.ColumnSearch} {
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: orchestration.Result{Observation: obs}})
		if d.Action() != orchestration.Wait || d.Due().Before(now.Add(90*time.Second)) {
			t.Error(op, d)
		}
	}
}

func TestMaintenanceNeedsTerminalEvidence(t *testing.T) {
	const request = "f61504c7-839c-4654-82dc-d25ad6323324"
	now := time.Now()
	col := BatchWorkColumn{RequestID: request, FrameRestarts: 1, RetryAttempts: 7, RetryStarted: now.Add(-time.Hour)}
	for _, tc := range []struct {
		state, recovery, code string
		restart               bool
	}{
		{"FAILED", "BLOCKED", orchestration.DiscoveryFrameWait, true},
		{"FAILED", "BLOCKED", "OTHER", false},
		{"RUNNING", "RETRY_WAIT", orchestration.DiscoveryFrameWait, false},
		{"CANCELLED", "CANCELLED", orchestration.DiscoveryFrameWait, false},
		{"EXHAUSTED", "PAUSED_EXHAUSTED", orchestration.DiscoveryFrameWait, false},
	} {
		body, _ := json.Marshal(map[string]string{"requestId": request, "state": tc.state, "recoveryState": tc.recovery, "errorCode": tc.code})
		r := orchestration.Result{Body: body, Observation: orchestration.OwnerObservation{At: now, Status: 200}}
		got := batchDiscoveryResult(col, BatchStatus, r)
		if got.RestartDiscovery != tc.restart {
			t.Fatal(tc, got)
		}
		if tc.state == "RUNNING" && (got.Stage != BatchStatus || got.Outcome.RequestID != request || got.RetryAttempts != 7 || got.RetryStarted != col.RetryStarted) {
			t.Fatal(got)
		}
		r.Observation.Status = 409
		if batchDiscoveryResult(col, BatchStatus, r).RestartDiscovery {
			t.Fatal("failed read replaced request")
		}
	}
}

func TestMaintenanceOwnerDeadline(t *testing.T) {
	now := time.Now().UTC()
	for _, delta := range []time.Duration{-time.Second, 0, time.Minute} {
		end := now.Add(delta)
		body, _ := json.Marshal(map[string]any{"requestId": "f61504c7-839c-4654-82dc-d25ad6323324", "state": "FAILED", "recoveryState": "BLOCKED", "errorCode": orchestration.DiscoveryFrameWait, "budgetDeadline": end})
		got := batchDiscoveryResult(BatchWorkColumn{OwnerEnd: now.Add(time.Hour)}, BatchStatus, orchestration.Result{Body: body, Observation: orchestration.OwnerObservation{At: now, Status: 200}})
		if got.RestartDiscovery != (delta > 0) || !got.OwnerEnd.Equal(end) {
			t.Error(delta, got)
		}
	}
}
