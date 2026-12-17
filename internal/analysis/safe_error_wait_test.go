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
