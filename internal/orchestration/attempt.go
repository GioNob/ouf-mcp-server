package orchestration

import (
	"errors"
	"strings"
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

	Lookup      AttemptAction = "LOOKUP"
	Proceed     AttemptAction = "PROCEED"
	Wait        AttemptAction = "WAIT"
	Retry       AttemptAction = "SAME_KEY"
	ReadReceipt AttemptAction = "READ_RECEIPT"
	Accept      AttemptAction = "ACCEPT"
	Correct     AttemptAction = "NEW_KEY"
	Stop        AttemptAction = "STOP"

	ResumeProposal  AttemptOperation = "RESUME_PROPOSAL"
	ResumeReview    AttemptOperation = "RESUME_REVIEW"
	ResumeAdoption  AttemptOperation = "RESUME_ADOPTION"
	AdoptionProof   AttemptOperation = "ADOPTION_PROOF"
	ProposalReceipt AttemptOperation = "PROPOSAL_RECEIPT"
	Schedule        AttemptOperation = "SCHEDULE"
	OpenCSV         AttemptOperation = "OPEN_CSV"
	ReadOwner       AttemptOperation = "READ_OWNER"
	ReviewEffect    AttemptOperation = "REVIEW_EFFECT"
	MandateIssue    AttemptOperation = "MANDATE_ISSUE"
	MandateExpire   AttemptOperation = "MANDATE_EXPIRE"
	Resume          AttemptOperation = "RESUME"
	Mandate         AttemptOperation = "MANDATE"
	Propose         AttemptOperation = "PROPOSE"
	Assess          AttemptOperation = "ASSESS"
	Adopt           AttemptOperation = "ADOPT"
	Maintenance     AttemptOperation = "MAINTENANCE"

	// Only the local adapter can attest that it never sent the owner request.
	InvalidWindow          = "RETRY_WINDOW_UNAVAILABLE"
	CredentialWait         = "CREDENTIAL_WAIT"
	CredentialClockInvalid = "CREDENTIAL_RETRY_WINDOW_UNAVAILABLE"
)

var ErrAttemptNotFound = errors.New("ATTEMPT_NOT_FOUND")
var ErrRevisionConflict = errors.New("ANALYSIS_REVISION_CONFLICT")
var ErrAnalysisScope = errors.New("ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED")
var ErrStaleBinding = errors.New("SEM_ASSESS_BINDING_STALE")
var ErrReceiptRequired = errors.New("SEMANTIC_RECEIPT_READ_REQUIRED")
var ErrTransportPermanent = errors.New("ANALYSIS_TRANSPORT_UNVERIFIED")
var ErrServiceCredential = errors.New("SERVICE_CREDENTIAL_REJECTED")
var ErrCSVShape = errors.New("CSV_REQUEST_SHAPE_REJECTED")
var ErrCapabilityInactive = errors.New("ANALYSIS_CAPABILITY_INACTIVE")
var ErrRecoveryRoute = errors.New("RECOVERY_ROUTE_UNAVAILABLE")
var ErrAttemptBudget = errors.New("ANALYSIS_CAPACITY_HELD")

type AttemptEvent struct {
	Operation    AttemptOperation
	PriorUnknown bool
	Bound        bool // proposal already bound to this batch
	Historical   bool // XLSX has no CSV transport slots.
	Backoff      time.Duration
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
	Uncertain   bool
	Due         time.Time
	Diagnosis   error
	HoldBinding bool
	Denied      bool
	PauseRoute  bool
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
	d := decideAttempt(e)
	o := e.Result.Observation
	d.PauseRoute = d.Action == Wait && (o.Status == 429 || o.Status == 503)
	d.Denied = o.Status == 401 || o.Status == 403 || o.Code == "MANDATE_GENERATION_CHANGED" || o.Code == "MANDATE_VERSION_CHANGED" || o.Code == "MANDATE_NOT_FOUND"
	if e.Operation == Adopt || e.Operation == AdoptionProof || e.Operation == ResumeAdoption {
		d.HoldBinding = d.Uncertain || d.Action == ReadReceipt
		if d.HoldBinding && d.Diagnosis == nil && (d.Action == ReadReceipt || d.Action == Stop || e.Historical && d.Action == Wait) {
			d.Diagnosis = ErrReceiptRequired
		}
	}
	if d.Action == Stop {
		d.Due = time.Time{}
	}
	return d
}

func decideAttempt(e AttemptEvent) AttemptDecision {
	r, err := e.Result, e.Err
	o := r.Observation
	d := AttemptDecision{State: NotSent, Action: Proceed, Uncertain: e.PriorUnknown, Due: e.SavedDue}
	if e.Operation == AdoptionProof {
		if err != nil {
			return AttemptDecision{State: OutcomeUnknown, Action: Stop, Uncertain: true, Diagnosis: ErrReceiptRequired}
		}
		return AttemptDecision{State: Succeeded, Action: Accept}
	}
	// Only Retry on a proven non-delivery can advance an adopt lookup.
	// Finding the end of that chain is distinct from a failed lookup.
	endOfChain := e.Operation == Adopt && e.Reopening && e.Number > 1 && errors.Is(err, ErrAttemptNotFound)
	if e.Reopening && err != nil && r.AttemptID == uuid.Nil && !endOfChain {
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
		if floor := e.Now.Add(e.Backoff); e.Backoff > 0 && floor.After(d.Due) {
			d.Due = floor
		}
		if !d.Due.After(e.Now) {
			d.Due = e.Now.Add(time.Duration(PollIntervalSeconds) * time.Second)
		}
		return resume(Wait)
	}
	if endOfChain {
		return wait()
	}
	invalidWindow := o.Reason == InvalidWindow || o.Reason == CredentialClockInvalid
	permanent := permanentTransport(o.Code) || errors.Is(err, ErrTransportPermanent)
	switch e.Operation {
	case Schedule:
		if invalidWindow || permanent {
			d.Action = Stop
			return d
		}
		return wait()
	case ResumeProposal:
		// A completed HELD checkpoint has no body. Restore the typed chat
		// diagnosis without admitting or reconciling a command.
		for _, diagnosis := range []error{ErrRevisionConflict, ErrAnalysisScope, ErrServiceCredential, ErrCSVShape, ErrCapabilityInactive} {
			if o.Code == diagnosis.Error() {
				d.Action, d.Diagnosis = Stop, diagnosis
				return d
			}
		}
		if e.Reopening {
			return resume(Lookup)
		}
		if e.PriorUnknown && e.Bound {
			d.Action = ReadReceipt
			return d
		}
		return resume(Proceed)
	case ProposalReceipt:
		if err == nil {
			d.Action = Accept
			return d
		}
		if !errors.Is(err, ErrCapabilityInactive) || invalidWindow || permanent {
			d.Action, d.Diagnosis = Stop, err
			return d
		}
		if o.Code == "UNKNOWN" {
			return resume(Retry)
		}
		return wait()
	case ResumeReview, ResumeAdoption:
		if err != nil {
			d.Action, d.Diagnosis = Stop, err
			return d
		}
		if e.PriorUnknown {
			d.Action = ReadReceipt
			if e.Operation == ResumeAdoption {
				d.Action = Lookup
			}
		}
		return d
	}
	if e.Operation == Resume {
		if invalidWindow || permanent || err != nil {
			d.Action = Stop
			return d
		}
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
	if e.Operation == MandateExpire && o.Code == "MANDATE_VERSION_CHANGED" {
		d.Action = ReadReceipt
		return d
	}
	if e.Operation == MandateIssue && o.Code == "ANALYSIS_START_PROOF_DENIED" {
		d.Action = ReadReceipt
		return d
	}
	if r.Replay && !invalidWindow && !permanent && (r.AttemptState == "RUNNING" || r.AttemptState == "ADMITTED") {
		d = wait()
		d.State, d.Uncertain = Running, true
		return d
	}
	if r.Replay && e.Operation == ReadOwner {
		d.Action = Stop
		return d
	}
	if r.Replay && r.AttemptState == "SUCCEEDED" {
		if e.Operation == ReviewEffect {
			d.Uncertain = true
			return wait()
		}
		if e.Operation == OpenCSV && r.ResultID == nil {
			d.Action, d.Diagnosis, d.Uncertain = Stop, ErrRevisionConflict, true
			return d
		}
		if len(r.Body) > 0 || e.Operation == OpenCSV {
			return AttemptDecision{State: Succeeded, Action: Accept}
		}
		if invalidWindow {
			d.Action, d.Uncertain = Stop, true
			return d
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
	if o.Status == 409 && o.Code == ErrStaleBinding.Error() {
		refusal = ErrStaleBinding
	}
	if e.Operation == Propose || e.Operation == OpenCSV || e.Operation == ReadOwner {
		if o.Status == 409 {
			refusal = ErrRevisionConflict
		}
		if o.Status == 403 && refusal == nil {
			refusal = ErrAnalysisScope
		}
	}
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
	// Establish delivery before inspecting the clock. UNKNOWN is evidence
	// of doubt, never by itself evidence that a permanent fault has cleared.
	control := e.Operation == Mandate || e.Operation == MandateIssue || e.Operation == MandateExpire || e.Operation == ReadOwner
	unresolved := r.AttemptState == "UNKNOWN" || r.AttemptState == "UNRESOLVED"
	unsent := o.Reason == CredentialWait || o.Reason == CredentialClockInvalid || o.Reason == "NOT_DISPATCHED"
	unknown := !control && !unsent && o.Status != 429 && (invalidWindow && o.Status < 400 || unresolved || errors.Is(err, ErrIdempotencyOutcomeUnknown) ||
		o.Reason == "OWNER_TIMEOUT" || o.Status == 408 || o.Status >= 500 || o.Code == "OWNER_OUTCOME_UNCERTAIN" ||
		o.Code == "ANALYSIS_OWNER_OUTCOME_UNCERTAIN" || err != nil && r.AttemptID != uuid.Nil && o.Status < 400 ||
		r.Replay && (r.AttemptState == "RUNNING" || r.AttemptState == "ADMITTED"))
	if unknown {
		d.State, d.Uncertain = OutcomeUnknown, true
	}
	if invalidWindow || permanent {
		d.Action = Stop
		if !unknown {
			d.State = Rejected
		}
		return d
	}
	transient := unsent || o.Status == 429 || o.Status == 408 || o.Status == 503 || o.Status == 502 || o.Status == 504 ||
		o.Reason == "TRANSIENT_OWNER_WAIT" || o.Reason == "OWNER_TIMEOUT" ||
		errors.Is(err, ErrIdempotencyOutcomeUnknown) && o.Status < 400 || unresolved && o.Status == 0
	if control {
		if transient {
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
	if r.Replay && r.AttemptState != "FAILED" && !unresolved {
		d.State, d.Action, d.Uncertain = OutcomeUnknown, Stop, true
		return d
	}
	if transient {
		if e.Operation == Adopt && unknown {
			if d.Due.After(e.Now) {
				return wait()
			}
			d.Action = ReadReceipt
			return d
		}
		if e.Operation != Propose && e.Operation != ReviewEffect && (r.Replay || unresolved) && !d.Due.After(e.Now) {
			if e.Historical || (e.Operation == OpenCSV && r.AttemptID == uuid.Nil) {
				d.Action = Stop
				return d
			}
			return resume(Retry)
		}
		return wait()
	}
	d.State, d.Action = Rejected, Stop
	if e.Operation == Propose && (o.Status == 422 || err != nil && r.AttemptID != uuid.Nil && o.Status < 400) {
		d.State, d.Uncertain = OutcomeUnknown, true
	}
	return d
}

// Gateway problem codes are sanitized before persistence. Only inspect
// machine codes, never the translated message or a transport error string.
func permanentTransport(code string) bool {
	if code == ErrTransportPermanent.Error() || strings.HasSuffix(code, "_NOT_CONFIGURED") {
		return true
	}
	for part := range strings.SplitSeq(code, "_") {
		switch part {
		case "TLS", "MTLS", "CONFIG", "CONFIGURATION", "MISCONFIGURED":
			return true
		}
	}
	return false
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
