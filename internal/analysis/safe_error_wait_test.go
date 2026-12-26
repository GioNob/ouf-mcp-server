package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestOperationHeldLogOmitsValues(t *testing.T) {
	var out bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	defer slog.SetDefault(old)
	err := heldOperation{"source.analysis.read/ROW_MODEL", errors.New("private row contents")}
	var record map[string]any
	if SafeError(err) != "ANALYSIS_OPERATION_HELD" || json.Unmarshal(out.Bytes(), &record) != nil ||
		record["operation"] != err.operation || record["errorType"] != fmt.Sprintf("%T", err.error) || strings.Contains(out.String(), "private") {
		t.Fatal("missing or unsafe diagnostic")
	}
	out.Reset()
	if SafeError(nil) != "" || out.Len() != 0 {
		t.Fatal("nil error emitted a diagnostic")
	}
	for _, code := range []string{"SUCCEEDED", "private row contents"} {
		out.Reset()
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: orchestration.Result{Replay: true, AttemptState: "SUCCEEDED", Observation: orchestration.OwnerObservation{Code: code}}})
		record = nil
		if SafeError(&BatchMandateError{d}) != "ANALYSIS_OPERATION_HELD" || json.Unmarshal(out.Bytes(), &record) != nil || record["decisionOperation"] != "MANDATE" || record["decisionAction"] != "SAME_KEY" || code == "SUCCEEDED" && record["decisionCode"] != code || strings.Contains(out.String(), "private") {
			t.Fatal("unsafe or missing decision")
		}
	}
}

// Voce 111 (D-155): an owner that asks to wait stays a temporary
// unavailability. It never becomes an inactive capability for the operator.
func TestSafeErrorKeepsOwnerWaitTransient(t *testing.T) {
	now := time.Now()
	wait := ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Status: 503, Code: "ANALYSIS_CLOCK_UNVERIFIED"}, nil, now)
	if wait.Action() != orchestration.Wait {
		t.Fatal("fixture is not a wait", wait.Action())
	}
	err := fmt.Errorf("start: %w", &BatchMandateError{wait})
	if errors.Is(err, ErrUnavailable) {
		t.Fatal("wait misclassified as inactive")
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
		revision.pause(now, ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{}, err, now))
		if revision.Due.Before(due) || revision.Attempts != n || revision.Revision != 81 || revision.State != "CSV_TERMS" {
			t.Fatal("lost correction checkpoint or retry floor")
		}
		now = revision.Due
		gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: now, Clock: func() time.Time { return now }})
		if gate.Action() != orchestration.Proceed {
			t.Fatal("read did not resume")
		}
	}
	for status := 500; status < 600; status++ {
		if d := ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{Status: status}, nil, now); d.Action() != orchestration.Wait {
			t.Errorf("status %d: %v", status, d)
		}
	}
	for status, want := range map[int]string{404: ErrUnavailable.Error()} {
		d := ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{Status: status}, nil, now)
		if d.Action() != orchestration.Stop || SafeError(attemptFailure(d, nil)) != want {
			t.Fatalf("status %d: %v", status, d)
		}
	}
}
