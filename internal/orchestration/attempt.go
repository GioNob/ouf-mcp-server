package orchestration

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

type AttemptState string
type AttemptAction string
type AttemptOperation string

const (
	NotSent        AttemptState = "NOT_SENT"
	OutcomeUnknown AttemptState = "SENT_UNCERTAIN"
	BeforeEffect   AttemptState = "REJECTED_BEFORE_EFFECT"
	Rejected       AttemptState = "REJECTED"
	Succeeded      AttemptState = "SUCCEEDED"
	Waiting        AttemptState = "WAITING"
	Running        AttemptState = "RUNNING"

	Proceed     AttemptAction = "PROCEED"
	Wait        AttemptAction = "WAIT"
	Retry       AttemptAction = "SAME_KEY"
	ReadReceipt AttemptAction = "READ_RECEIPT"
	Accept      AttemptAction = "ACCEPT"
	Correct     AttemptAction = "NEW_KEY"
	Stop        AttemptAction = "STOP"

	Resume      AttemptOperation = "RESUME"
	Mandate     AttemptOperation = "MANDATE"
	Propose     AttemptOperation = "PROPOSE"
	Assess      AttemptOperation = "ASSESS"
	Adopt       AttemptOperation = "ADOPT"
	Maintenance AttemptOperation = "MAINTENANCE"

	// Only the local adapter can attest that it never sent the owner request.
	CredentialWait         = "CREDENTIAL_WAIT"
	CredentialClockInvalid = "CREDENTIAL_RETRY_WINDOW_UNAVAILABLE"
)

var ErrServiceCredential = errors.New("SERVICE_CREDENTIAL_REJECTED")
var ErrCSVShape = errors.New("CSV_REQUEST_SHAPE_REJECTED")
var ErrCapabilityInactive = errors.New("ANALYSIS_CAPABILITY_INACTIVE")
var ErrRecoveryRoute = errors.New("RECOVERY_ROUTE_UNAVAILABLE")
var ErrAttemptBudget = errors.New("ANALYSIS_CAPACITY_HELD")

type AttemptEvent struct {
	Operation    AttemptOperation
	PriorUnknown bool
	// A crash can leave a claim for which even the ledger lookup failed.
	Reopening     bool
	Now, SavedDue time.Time
	// Optional durable admission budget. Number includes the current slot.
	Number, Limit int
	Deadline      time.Time
	Timeout       time.Duration
	Result        Result
	Err           error
}

type AttemptDecision struct {
	State  AttemptState
	Action AttemptAction
	// Waiting and terminal failures of a later call never clear earlier doubt.
	Uncertain bool
	Due       time.Time
	Diagnosis error
}

// DecideAttempt is the transition table. See docs/csv-attempts.md.
// Input / event                   Next / key                Wait / budget / chat
// restart before T                WAITING / same            T / 0 / wait
// restart due                     saved / same              none / 0 / recheck
// mandate or IAM 429/503          WAITING / same            max T / +1 / wait
// credential 400/401, no route    REJECTED / stop           none / stop / diagnosis
// proven PROPOSE refusal          BEFORE_EFFECT / new       none / stop / correct
// earlier doubt + refusal         UNKNOWN / same            none / stop / diagnosis
// ADMITTED or RUNNING replay      RUNNING / same slot       max T / 0 / wait
// timeout or uncertain dispatch   WAITING / same            max T / +1 / wait
// transient FAILED / UNKNOWN due  saved / same logical key  none / next slot / retry
// success with body               SUCCEEDED / same          none / done / validate
// success without body            receipt / same            T / bounded / recover
// maintenance evidence            owner outcome / no send   existing hold / audit
//
// A new slot costs one admission. Reading the same slot never authorizes
// a send. A receipt-backed success supersedes any previous uncertainty.
func DecideAttempt(e AttemptEvent) AttemptDecision {
	r, err := e.Result, e.Err
	o := r.Observation
	d := AttemptDecision{State: NotSent, Action: Proceed, Uncertain: e.PriorUnknown, Due: e.SavedDue}
	if e.Reopening && err != nil && r.AttemptID == uuid.Nil {
		d.Uncertain = true
	}
	if d.Uncertain {
		d.State = OutcomeUnknown
	}
	if o.Due.After(d.Due) {
		d.Due = o.Due
	}
	resume := func(action AttemptAction) AttemptDecision {
		next := e.Now
		if d.Due.After(next) {
			next = d.Due
		}
		if e.Limit > 0 && e.Number >= e.Limit || !e.Deadline.IsZero() && !next.Add(e.Timeout).Before(e.Deadline) {
			d.Action, d.Diagnosis = Stop, ErrAttemptBudget
			return d
		}
		d.Action = action
		return d
	}
	wait := func() AttemptDecision {
		d.State = Waiting
		if !d.Due.After(e.Now) {
			d.Due = e.Now.Add(time.Duration(PollIntervalSeconds) * time.Second)
		}
		return resume(Wait)
	}
	if e.Operation == Resume {
		if d.Due.After(e.Now) {
			return wait()
		}
		return d
	}
	if e.Operation == Maintenance {
		// Only locally typed permanent query failures can suspend recovery.
		d.State, d.Action, d.Uncertain = OutcomeUnknown, Wait, true
		if err != nil {
			for _, terminal := range []error{ErrRecoveryRoute, ErrServiceCredential} {
				if errors.Is(err, terminal) {
					d.State, d.Action, d.Diagnosis = Rejected, Stop, terminal
				}
			}
			return d
		}
		switch o.Code {
		case "SUCCEEDED":
			d.State = Succeeded
		case "FAILED":
			d.State = Rejected
		case "NOT_DISPATCHED":
			d.State = NotSent
		case "UNKNOWN":
			return d
		default:
			d.Action = Stop
			return d
		}
		d.Action, d.Uncertain = Accept, false
		return d
	}
	var window *WindowBudgetExhaustedError
	if errors.As(err, &window) {
		if t := window.BudgetWindowEnd(); t.After(d.Due) {
			d.Due = t
		}
		return wait()
	}
	if r.Replay && (r.AttemptState == "RUNNING" || r.AttemptState == "ADMITTED") {
		d = wait()
		d.State, d.Uncertain = Running, true
		return d
	}
	if r.Replay && r.AttemptState == "SUCCEEDED" {
		if len(r.Body) > 0 {
			return AttemptDecision{State: Succeeded, Action: Accept}
		}
		if d.Due.After(e.Now) || e.Operation == Propose {
			d.Uncertain = true
			return wait()
		}
		if e.Operation == Adopt {
			return AttemptDecision{State: Succeeded, Action: ReadReceipt}
		}
		d.State, d.Uncertain = Succeeded, false
		return resume(Retry)
	}
	op := RowOperation(0)
	if e.Operation == Propose {
		op = RowPropose
	}
	refusal := CSVRejection(op, o.Status, o.Code)
	if refusal == nil && errors.Is(err, ErrServiceCredential) {
		refusal = ErrServiceCredential
	}
	if refusal == nil && err == ErrCapabilityInactive {
		refusal = ErrCapabilityInactive
	}
	if refusal == nil && err == ErrCSVShape {
		refusal = ErrCSVShape
	}
	if refusal != nil {
		d.State, d.Action, d.Diagnosis = Rejected, Stop, refusal
		if refusal == ErrCSVShape && e.Operation == Propose {
			if d.Uncertain {
				d.State = OutcomeUnknown
			} else {
				d.State, d.Action = BeforeEffect, Correct
			}
		}
		return d
	}
	if o.Reason == "RETRY_WINDOW_UNAVAILABLE" || o.Reason == CredentialClockInvalid {
		if e.Operation == Propose && o.Status != 429 && o.Reason != CredentialClockInvalid {
			d.Uncertain = true
		}
		d.State, d.Action = Rejected, Stop
		return d
	}
	if e.Operation == Mandate {
		if MandateTransient(o) || o.Reason == "TRANSIENT_OWNER_WAIT" || o.Reason == "OWNER_TIMEOUT" || errors.Is(err, ErrIdempotencyOutcomeUnknown) {
			return wait()
		}
		if err != nil || o.Status >= 400 {
			d.State, d.Action = Rejected, Stop
		}
		return d
	}
	if err == nil && !r.Replay && r.Problem == nil && o.Status >= 200 && o.Status < 300 {
		return AttemptDecision{State: Succeeded, Action: Accept}
	}
	unresolved := r.AttemptState == "UNKNOWN" || r.AttemptState == "UNRESOLVED"
	if r.Replay && r.AttemptState != "FAILED" && !unresolved {
		d.State, d.Action, d.Uncertain = OutcomeUnknown, Stop, true
		return d
	}
	// Only the credential transport or ledger can prove non-dispatch.
	// An owner 429 declines this request but cannot settle an earlier one.
	unsent := o.Reason == CredentialWait || o.Reason == "NOT_DISPATCHED"
	unknown := !unsent && (unresolved || errors.Is(err, ErrIdempotencyOutcomeUnknown) ||
		o.Reason == "OWNER_TIMEOUT" || o.Status == 408 || o.Status >= 500 ||
		o.Code == "OWNER_OUTCOME_UNCERTAIN" || o.Code == "ANALYSIS_OWNER_OUTCOME_UNCERTAIN" ||
		err != nil && r.AttemptID != uuid.Nil && o.Status >= 200 && o.Status < 300)
	if unknown {
		d.State, d.Uncertain = OutcomeUnknown, true
	}
	if unsent || unknown || o.Status == 429 {
		if e.Operation == Adopt && unknown {
			d.Action = ReadReceipt
			return d
		}
		if e.Operation != Propose && (r.Replay || unresolved) && !d.Due.After(e.Now) {
			return resume(Retry)
		}
		return wait()
	}
	d.State, d.Action = Rejected, Stop
	if e.Operation == Propose && (o.Status == 422 || err != nil && r.AttemptID != uuid.Nil) {
		d.State, d.Uncertain = OutcomeUnknown, true
	}
	return d
}

// Use the same evidence for a fresh reply and a replay from the admission
// ledger. A generic 422 might be returned after the revision was inserted.
func CSVRejection(op RowOperation, status int, code string) error {
	if status == 400 && code == ErrServiceCredential.Error() {
		return ErrServiceCredential
	}
	switch status {
	case 400, 413:
		return ErrCSVShape
	case 422:
		if op == RowPropose {
			switch code {
			case "DUPLICATE_DEFAULT", "GROUP_REASON", "GROUP_MISSING", "GROUP_OVERLAP", "NO_RECORD_GROUP",
				"RECORD_KEY", "KEY_INCOMPLETE", "KEY_UNIQUENESS_OR_MINIMALITY", "CSV_VOCABULARY_UNVERIFIED",
				"CHANGE_NOT_REQUESTED", "RECHECK_DEPENDENCIES", "ROW_ARGUMENTS", "CSV_REQUEST_SHAPE_REJECTED":
				return ErrCSVShape
			}
		}
	case 401:
		return ErrServiceCredential
	case 403:
		if code == "SERVICE_CREDENTIAL_REJECTED" || code == "INVALID_TOKEN" {
			return ErrServiceCredential
		}
	case 404, 405, 501:
		return ErrCapabilityInactive
	}
	return nil
}

func MandateTransient(obs OwnerObservation) bool {
	if obs.Reason == "RETRY_WINDOW_UNAVAILABLE" || obs.Reason == CredentialClockInvalid {
		return false
	}
	switch obs.Status {
	case 429:
		return true
	case 408:
		return obs.Code == "ANALYSIS_REQUEST_TIMEOUT" || obs.Code == "OWNER_REQUEST_FAILED"
	case 503:
		switch obs.Code {
		case "ANALYSIS_CLOCK_UNVERIFIED", "ANALYSIS_EVIDENCE_UNVERIFIED", "MCP_BATCH_GATEWAY_INTERRUPTED", "ANALYSIS_AUTHORITY_UNAVAILABLE",
			"ANALYSIS_AUTHORIZATION_UNAVAILABLE", "CURRENT_RIGHTS_UNAVAILABLE", "REGISTRY_UNAVAILABLE",
			"ANALYSIS_OWNER_OUTCOME_UNCERTAIN", "ANALYSIS_DISCOVERY_RECEIPT_UNVERIFIED",
			"SEM_BATCH_UNAVAILABLE", "SEM_DISCOVERY_UNAVAILABLE", "SEM_ROW_CLASSES_UNAVAILABLE", "SEM_ASSESS_UNAVAILABLE":
			return true
		}
	}
	return false
}
