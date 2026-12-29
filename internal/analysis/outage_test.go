package analysis

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestWorkerOutage48Hours(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start.Add(48 * time.Hour)
	for _, n := range []int{128, 129, 300} {
		if due := NextRecoveryRetry(now, n); !due.Equal(now.Add(15 * time.Minute)) {
			t.Errorf("recovery %d: %v", n, due)
		}
	}
	w := BatchWorker{Now: func() time.Time { return now }}
	job := BatchWork{Stage: BatchStatus, Columns: []BatchWorkColumn{{RetryStarted: start, RetryAttempts: 128}}}
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now})
	rows, _, err := w.delay(job, d, nil, false)
	if err != nil || len(rows) != 1 || rows[0].State != "PENDING" || !rows[0].Due.Equal(now.Add(15*time.Minute)) {
		t.Fatalf("checkpoint %+v %v", rows, err)
	}
}

func TestOldCSVHoldReopensWithoutReissuing(t *testing.T) {
	r := CSVRevision{State: "HELD", StoppedAt: CSVUncertain, Reasons: []string{orchestration.AttemptBudgetCode}, Reading: &CSVReading{}, Dispatches: 129, DispatchOpen: true, CommandKey: "6fa19158-9247-4759-aa28-c34c0d04dc3b"}
	if !r.reopens() {
		t.Fatal("old outage left closed")
	}
	next := r.reopened()
	if next.State != CSVUncertain || next.CommandKey != r.CommandKey || !next.DispatchOpen || next.Dispatches != 129 || !r.CanAdvance(next) {
		t.Fatal("lost transport fence")
	}
	for _, code := range []string{"MANDATE_REVOKED", "CURRENT_RIGHTS_DENIED", InvalidOwner} {
		r.Reasons = []string{code}
		if r.reopens() {
			t.Fatal(code)
		}
	}
}
