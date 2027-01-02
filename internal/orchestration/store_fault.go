package orchestration

import (
	"errors"
	"net"
	"time"

	"github.com/google/uuid"
)

// StoreUnavailable is a fault of the MCP database, never an answer of an owner.
const StoreUnavailable = "ANALYSIS_STORE_UNAVAILABLE"

// StoreFault recognizes a passing fault of our own database through the
// interfaces of the driver, which stays in its adapter.
//
//	aborted, refused or never connected    nothing recorded   wait, then repeat
//	connection lost at any other time      unknown            same key, receipt first
//
// Every other database error is a defect and is not recognized here.
func StoreFault(err error) (found, uncertain bool) {
	var window *WindowBudgetExhaustedError
	if err == nil || errors.As(err, &window) {
		return false, false // An admission refusal already carries its own clock.
	}
	var stated interface{ SQLState() string }
	if errors.As(err, &stated) {
		state := stated.SQLState()
		switch state {
		case "08000", "08003", "08006", "08007":
			// A connection may have carried the commit before it was lost.
			return true, true
		}
		return passingState(state), false
	}
	// A connection that was never opened cannot have carried anything.
	var dial *net.OpError
	if errors.As(err, &dial) && dial.Op == "dial" && !errors.Is(err, ErrTransportPermanent) {
		return true, false
	}
	// The answer of SafeToRetry is not used: after a commit whose reply was lost
	// the driver reports a closed connection and calls it safe to retry.
	var driver interface{ SafeToRetry() bool }
	if errors.As(err, &driver) {
		return true, true
	}
	return false, false
}

func passingState(state string) bool {
	switch state {
	case "40001", "40P01", // serialization conflict, deadlock
		"55P03",                   // lock not available
		"57P01", "57P02", "57P03", // shutting down or starting
		"08001", "08004": // connection never established
		return true
	}
	return len(state) == 5 && state[:2] == "53" // resources exhausted
}

// storeWait keeps the operation and its key. After an admission or a lost
// commit the same slot is read again before anything can be sent twice.
func storeWait(e AttemptEvent, uncertain bool, now time.Time) Decision {
	d := Decision{operation: e.Operation, state: NotSent, action: Wait, uncertain: e.PriorUnknown,
		observation: OwnerObservation{Code: StoreUnavailable, Reason: "TRANSIENT_OWNER_WAIT", Due: maxTime(e.SavedDue, now.Add(max(e.Backoff, time.Duration(PollIntervalSeconds)*time.Second)))}}
	switch {
	case effectful(e.Operation) && (uncertain || e.Result.AttemptID != uuid.Nil):
		d.state, d.uncertain = Running, true
	case e.PriorUnknown:
		d.state = OutcomeUnknown
	}
	return d
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func effectful(op AttemptOperation) bool {
	switch op {
	case Propose, OpenCSV, Adopt, Assess, ReviewEffect:
		return true
	}
	return false
}
