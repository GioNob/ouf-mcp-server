package orchestration

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestAttemptTransitions(t *testing.T) {
	now := time.Now()
	due := now.Add(time.Minute)
	future := now.Add(time.Hour)
	cases := []struct {
		name                 string
		op                   AttemptOperation
		status               int
		reason, code, ledger string
		body                 bool
		err                  error
		saved, bound         time.Time
		want                 AttemptState
		action               AttemptAction
		unknown              bool
	}{
		{"restart", Resume, 0, "", "", "", false, nil, now, time.Time{}, NotSent, Proceed, false},
		{"early", Resume, 0, "", "", "", false, nil, due, time.Time{}, Waiting, Wait, false},
		{"mandate", Mandate, 503, "", "ANALYSIS_CLOCK_UNVERIFIED", "", false, nil, due, future, Waiting, Wait, false},
		{"shorter", Mandate, 503, "", "ANALYSIS_CLOCK_UNVERIFIED", "", false, nil, future, due, Waiting, Wait, false},
		{"invalid mandate", Mandate, 403, "", "REVOKED", "", false, nil, now, now, Rejected, Stop, false},
		{"admission", Propose, 0, "", "", "", false, NewWindowBudgetError(ErrToolSelectionStall, "LIMIT", "WINDOW", now, due), now, now, Waiting, Wait, false},
		{"credential400", Adopt, 400, "", "SERVICE_CREDENTIAL_REJECTED", "", false, nil, now, now, Rejected, Stop, false},
		{"credential401", Adopt, 401, "", "SERVICE_CREDENTIAL_REJECTED", "FAILED", false, nil, now, now, Rejected, Stop, false},
		{"issuer429", Propose, 429, CredentialWait, "ANALYSIS_AUTHORITY_UNAVAILABLE", "", false, nil, now, due, Waiting, Wait, false},
		{"issuer503", Propose, 503, CredentialWait, "ANALYSIS_AUTHORITY_UNAVAILABLE", "FAILED", false, nil, now, due, Waiting, Wait, false},
		{"route", Adopt, 501, "", "ANALYSIS_CAPABILITY_INACTIVE", "", false, nil, now, now, Rejected, Stop, false},
		{"all rows held", Propose, 422, "", "CSV_ALL_ROWS_QUARANTINED", "", false, nil, now, now, Rejected, Stop, false},
		{"shape", Propose, 422, "", "DUPLICATE_DEFAULT", "", false, nil, now, now, BeforeEffect, Correct, false},
		{"shape replay", Propose, 422, "", "CSV_REQUEST_SHAPE_REJECTED", "FAILED", false, nil, now, now, BeforeEffect, Correct, false},
		{"native property", Propose, 422, "", "CSV_NATIVE_PROPERTY", "", false, nil, now, now, BeforeEffect, Correct, false},
		{"native property replay", Propose, 422, "", "CSV_NATIVE_PROPERTY", "UNKNOWN", false, nil, now, now, BeforeEffect, Correct, false},
		{"after save", Propose, 422, "", "ROW_RECEIPT", "", false, nil, now, now, OutcomeUnknown, Stop, true},
		{"other422", Propose, 422, "", "OTHER", "FAILED", false, nil, now, now, OutcomeUnknown, Stop, true},
		{"lost", Propose, 0, "", "", "", false, ErrIdempotencyOutcomeUnknown, now, due, Waiting, Wait, true},
		{"owner503", Propose, 503, "TRANSIENT_OWNER_WAIT", "ANALYSIS_AUTHORITY_UNAVAILABLE", "", false, ErrIdempotencyOutcomeUnknown, now, due, Waiting, Wait, true},
		{"owner429", Assess, 429, "TRANSIENT_OWNER_WAIT", "RATE_LIMITED", "", false, nil, now, due, Waiting, Wait, false},
		{"failed early", Assess, 429, "TRANSIENT_OWNER_WAIT", "RATE_LIMITED", "FAILED", false, nil, now, due, Waiting, Wait, false},
		{"failed due", Assess, 429, "TRANSIENT_OWNER_WAIT", "RATE_LIMITED", "FAILED", false, nil, now, now, NotSent, Retry, false},
		{"failed permanent", Assess, 403, "", "DENY", "FAILED", false, nil, now, now, Rejected, Stop, false},
		{"running", Assess, 0, "", "", "RUNNING", false, nil, now, due, Running, Wait, true},
		{"admitted", Propose, 0, "", "", "ADMITTED", false, nil, now, due, Running, Wait, true},
		{"lease expired", Assess, 0, "", "", "UNKNOWN", false, ErrIdempotencyOutcomeUnknown, now, now, OutcomeUnknown, Retry, true},
		{"unknown adopt", Adopt, 0, "", "", "UNKNOWN", false, ErrIdempotencyOutcomeUnknown, now, now, OutcomeUnknown, ReadReceipt, true},
		{"success", Propose, 200, "", "", "", true, nil, now, now, Succeeded, Accept, false},
		{"body replay", Assess, 200, "", "", "SUCCEEDED", true, nil, now, now, Succeeded, Accept, false},
		{"empty replay", Assess, 200, "", "", "SUCCEEDED", false, nil, now, now, Succeeded, Retry, false},
		{"adopt replay", Adopt, 200, "", "", "SUCCEEDED", false, nil, now, now, Succeeded, ReadReceipt, false},
		{"proposal replay", Propose, 200, "", "", "SUCCEEDED", false, nil, now, now, Waiting, Wait, true},
		{"bad clock", Assess, 429, "RETRY_WINDOW_UNAVAILABLE", "", "FAILED", false, nil, now, now, Rejected, Stop, false},
		{"expired admission", Assess, 0, "NOT_DISPATCHED", "", "FAILED", false, nil, now, now, NotSent, Retry, false},
		{"unresolved assessment", Assess, 0, "", "", "UNRESOLVED", false, ErrIdempotencyOutcomeUnknown, now, now, OutcomeUnknown, Retry, true},
		{"unknown ledger", Assess, 0, "", "", "UNEXPECTED", false, nil, now, now, OutcomeUnknown, Stop, true},
		{"issuer bad clock", Propose, 503, CredentialClockInvalid, "ANALYSIS_AUTHORITY_UNAVAILABLE", "FAILED", false, nil, now, now, Waiting, Wait, false},
		{"issuer timeout", Propose, 408, CredentialWait, "ANALYSIS_REQUEST_TIMEOUT", "FAILED", false, nil, now, due, Waiting, Wait, false},
		{"credential local", Adopt, 0, "", "", "", false, ErrServiceCredential, now, now, Rejected, Stop, false},
		{"inactive local", Adopt, 0, "", "", "", false, ErrCapabilityInactive, now, now, Rejected, Stop, false},
		{"local shape", Propose, 0, "", "", "", false, ErrCSVShape, now, now, BeforeEffect, Correct, false},
		{"valid mandate", Mandate, 200, "", "", "", false, nil, now, now, NotSent, Proceed, false},
		{"success pending", Assess, 200, "", "", "SUCCEEDED", false, nil, now, due, Waiting, Wait, true},
		{"maintenance invalid", Maintenance, 0, "", "UNRESOLVED", "", false, nil, now, now, OutcomeUnknown, Stop, true},
		{"maintenance", Maintenance, 0, "", "SUCCEEDED", "", false, nil, now, now, Succeeded, Accept, false},
		{"maintenance failure", Maintenance, 0, "", "FAILED", "", false, nil, now, now, Rejected, Accept, false},
		{"maintenance unsent", Maintenance, 0, "", "NOT_DISPATCHED", "", false, nil, now, now, NotSent, Accept, false},
		{"maintenance unknown", Maintenance, 0, "", "UNKNOWN", "", false, nil, now, now, OutcomeUnknown, Wait, true},
		{"maintenance terminal", Maintenance, 0, "", "", "", false, ErrServiceCredential, now, now, Rejected, Stop, true},
		{"maintenance TLS", Maintenance, 0, "", "", "", false, ErrTransportPermanent, now, now, Rejected, Stop, true},
		{"maintenance route", Maintenance, 0, "", "", "", false, ErrRecoveryRoute, now, now, Rejected, Stop, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, prior := range []bool{false, true} {
				r := Result{AttemptID: uuid.New(), Observation: OwnerObservation{Status: tc.status, Reason: tc.reason, Code: tc.code, Due: tc.bound}, Replay: tc.ledger != "" && tc.err == nil, AttemptState: tc.ledger}
				if tc.body {
					r.Body = []byte("{}")
				}
				got := DecideAttempt(AttemptEvent{Operation: tc.op, PriorUnknown: prior, Clock: func() time.Time { return now }, SavedDue: tc.saved, Result: r, Err: tc.err})
				state, action, unknown := tc.want, tc.action, tc.unknown
				if prior && tc.op != Maintenance && state != Succeeded {
					unknown = true
					if state == NotSent {
						state = OutcomeUnknown
					}
					if action == Correct {
						state, action = OutcomeUnknown, Stop
					}
				}
				if (tc.code == ErrServiceCredential.Error() || tc.err == ErrServiceCredential) && got.Diagnosis() != ErrServiceCredential || tc.action == Correct && got.Diagnosis() != ErrCSVShape {
					t.Errorf("missing diagnosis: %+v", got)
				}
				if got.State() != state || got.Action() != action || got.Uncertain() != unknown {
					t.Errorf("prior %t: %+v, want %s/%s/%v", prior, got, state, action, unknown)
				}
				if action == Wait && (!got.Due().After(now) || got.Due().Before(tc.saved) || got.Due().Before(tc.bound)) {
					t.Error("short wait", got)
				}
			}
		})
	}
}

func TestAttemptReopenUnavailable(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		got := DecideAttempt(AttemptEvent{Operation: Propose, Reopening: reopen, Err: ErrCapabilityInactive})
		if got.Action() != Stop || got.Uncertain() != reopen {
			t.Fatal("lookup failure changed delivery", got)
		}
	}
}

func TestAttemptBudget(t *testing.T) {
	now := time.Now()
	for _, state := range []string{"SUCCEEDED", "FAILED", "RUNNING"} {
		for _, n := range []int{127, 128} {
			for _, remaining := range []time.Duration{time.Second, time.Hour} {
				r := Result{Replay: true, AttemptState: state, Observation: OwnerObservation{Status: 429, Due: now}}
				if state == "SUCCEEDED" {
					r.Observation.Status = 200
				}
				d := DecideAttempt(AttemptEvent{Operation: Assess, Result: r, Clock: func() time.Time { return now }, Number: n, Limit: 128, Deadline: now.Add(remaining), Timeout: time.Second})
				if d.Action() == Stop || d.Diagnosis() == ErrAttemptBudget || d.Action() == Wait && (n == 128 || remaining <= time.Second) && d.Due().Before(now.Add(SlowRetry)) {
					t.Fatal(state, n, remaining, d)
				}
			}
		}
	}
}

func TestAttemptWindowCannotProveNonDispatch(t *testing.T) {
	for _, status := range []int{0, 200, 503} {
		for _, op := range []AttemptOperation{Adopt, Propose, Assess} {
			d := DecideAttempt(AttemptEvent{Operation: op, Result: Result{AttemptID: uuid.New(), Observation: OwnerObservation{Status: status, Reason: InvalidWindow}}})
			want := Stop
			if op == Propose && status == 503 {
				want = Wait
			}
			if d.Action() != want || !d.Uncertain() || d.HoldBinding() != (op == Adopt) {
				t.Errorf("%s %d: %+v", op, status, d)
			}
		}
	}
}

func TestReceiptRechecksClock(t *testing.T) {
	now := time.Now()
	gate := AttemptEvent{Operation: ResumeProposal, Clock: func() time.Time { return now }, Deadline: now.Add(12 * time.Second), Timeout: 11 * time.Second, Bound: true, PriorUnknown: true}
	if DecideAttempt(gate).Action() != ReadReceipt {
		t.Fatal("missing reconciliation")
	}
	now = now.Add(2500 * time.Millisecond)
	gate.Operation, gate.Err = ProposalReceipt, ErrCapabilityInactive
	gate.Result.Observation.Code = "UNKNOWN"
	if d := DecideAttempt(gate); d.Action() != Retry || d.Diagnosis() != nil || !d.Uncertain() {
		t.Fatal(d)
	}
}

func TestDecisionInvariant(t *testing.T) {
	var zero Decision
	if zero.Valid() {
		t.Fatal("zero grants an action")
	}
	now := time.Now()
	for _, op := range []AttemptOperation{Maintenance, ReadOwner, Assess, Adopt, Mandate, Propose, Schedule} {
		d := DecideAttempt(AttemptEvent{Operation: op, Err: NewWindowBudgetError(ErrToolSelectionStall, "LIMIT", "WINDOW", now, now.Add(time.Minute))})
		if !d.Valid() || d.Action() != Wait || d.Reason() == "" || !d.Due().After(now) {
			t.Fatal(op, d)
		}
	}
}
