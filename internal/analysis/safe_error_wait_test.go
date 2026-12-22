package analysis

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Voce 111 (D-155): an owner that asks to wait stays a temporary
// unavailability. It never becomes an inactive capability for the operator.
func TestSafeErrorKeepsOwnerWaitTransient(t *testing.T) {
	now := time.Now()
	wait := ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 503, Code: "ANALYSIS_CLOCK_UNVERIFIED"}, nil, now)
	if wait.Action() != orchestration.Wait {
		t.Fatal("fixture is not a wait", wait.Action())
	}
	err := fmt.Errorf("start: %w", &BatchMandateError{wait})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatal("fixture no longer unwraps to the stable diagnosis")
	}
	if code := SafeError(err); code != "ANALYSIS_CLOCK_UNVERIFIED" {
		t.Fatal("an owner wait must keep its transient code", code)
	}
	if code := SafeError(errors.New("unexpected")); code != "ANALYSIS_OPERATION_HELD" {
		t.Fatal(code)
	}
}

func TestCSVCorrectionReadAfterWait(t *testing.T) {
	now := time.Now().UTC()
	revision := CSVRevision{Revision: 81, State: "CSV_TERMS", Started: now}
	for n := 1; n <= 2; n++ {
		due := now.Add(90 * time.Second)
		result := orchestration.Result{Replay: n == 2, AttemptState: "FAILED",
			Observation: orchestration.OwnerObservation{Status: 503, Code: "ROW_PIN_PENDING", Due: due}}
		read := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReadOwner, Result: result, Clock: func() time.Time { return now }})
		err := attemptFailure(read, nil)
		if read.Action() != orchestration.Wait || SafeError(err) != "ROW_PIN_PENDING" {
			t.Fatalf("read %d: %v %s", n, read.Action(), SafeError(err))
		}
		revision.wait(now, ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{}, err, now))
		if revision.Due.Before(due) || revision.Attempts != n || revision.Revision != 81 || revision.State != "CSV_TERMS" {
			t.Fatal("lost correction checkpoint or retry floor")
		}
		now = revision.Due
		gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: now, Clock: func() time.Time { return now }})
		if gate.Action() != orchestration.Proceed {
			t.Fatal("read did not resume")
		}
	}
	for status, want := range map[int]string{500: "ANALYSIS_OWNER_READ_REJECTED", 404: ErrUnavailable.Error()} {
		d := ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{Status: status}, nil, now)
		if d.Action() != orchestration.Stop || SafeError(attemptFailure(d, nil)) != want {
			t.Fatalf("status %d: %v", status, d)
		}
	}
}
