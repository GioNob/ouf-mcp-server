package orchestration

import (
	"errors"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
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
	AwaitProof  AttemptAction = "AWAIT_PROOF"
	Accept      AttemptAction = "ACCEPT"
	Correct     AttemptAction = "NEW_KEY"
	Stop        AttemptAction = "STOP"

	ResumeProposal   AttemptOperation = "RESUME_PROPOSAL"
	ResumeReview     AttemptOperation = "RESUME_REVIEW"
	ResumeAdoption   AttemptOperation = "RESUME_ADOPTION"
	AdoptionProof    AttemptOperation = "ADOPTION_PROOF"
	ProposalReceipt  AttemptOperation = "PROPOSAL_RECEIPT"
	Budget           AttemptOperation = "BUDGET"
	ReviewCheckpoint AttemptOperation = "REVIEW_CHECKPOINT"
	Schedule         AttemptOperation = "SCHEDULE"
	OpenCSV          AttemptOperation = "OPEN_CSV"
	ReadOwner        AttemptOperation = "READ_OWNER"
	ReviewEffect     AttemptOperation = "REVIEW_EFFECT"
	CSVReview        AttemptOperation = "CSV_REVIEW"
	CSVSearch        AttemptOperation = "CSV_SEARCH"
	ColumnSearch     AttemptOperation = "CSV_COLUMN_SEARCH"
	MandateIssue     AttemptOperation = "MANDATE_ISSUE"
	MandateReceipt   AttemptOperation = "MANDATE_RECEIPT"
	MandateExpire    AttemptOperation = "MANDATE_EXPIRE"
	Resume           AttemptOperation = "RESUME"
	Mandate          AttemptOperation = "MANDATE"
	Propose          AttemptOperation = "PROPOSE"
	Assess           AttemptOperation = "ASSESS"
	Adopt            AttemptOperation = "ADOPT"
	Maintenance      AttemptOperation = "MAINTENANCE"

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
var ErrCSVConfiguration = errors.New("CSV_SERVICE_CONFIGURATION")
var ErrServiceCredential = errors.New("SERVICE_CREDENTIAL_REJECTED")
var ErrCSVShape = errors.New("CSV_REQUEST_SHAPE_REJECTED")
var ErrAllRowsQuarantined = errors.New("CSV_ALL_ROWS_QUARANTINED")
var ErrLocalKeyInvalid = errors.New("CSV_LOCAL_KEY_INVALID")
var ErrLocalKeyUsage = errors.New("CSV_LOCAL_KEY_USAGE")
var ErrRecordPropertyRequired = errors.New("CSV_RECORD_PROPERTY_REQUIRED")

func localRefusal(code string) error {
	if manifest.CSVLocalKeyEnabled() {
		for _, err := range []error{ErrLocalKeyInvalid, ErrLocalKeyUsage, ErrRecordPropertyRequired} {
			if code == err.Error() {
				return err
			}
		}
	}
	// A list without a code has no key to describe the row by itself.
	if manifest.CSVRowNumberEnabled() && code == ErrRecordPropertyRequired.Error() {
		return ErrRecordPropertyRequired
	}
	return nil
}

var ErrOwnerReadRejected = errors.New("ANALYSIS_OWNER_READ_REJECTED")
var ErrCapabilityInactive = errors.New("ANALYSIS_CAPABILITY_INACTIVE")
var ErrRecoveryRoute = errors.New("RECOVERY_ROUTE_UNAVAILABLE")
var ErrAttemptBudget = errors.New("ANALYSIS_CAPACITY_HELD")

type AttemptEvent struct {
	Operation    AttemptOperation
	PriorUnknown bool
	Bound        bool // proposal already bound to this batch
	Historical   bool // XLSX has no CSV transport slots or CSV read diagnoses.
	Backoff      time.Duration
	LookBackoff  time.Duration // identical command can recover a lost reply
	// A nil fallback preserves the owner's code on a historical read.
	HistoricalReadFailure error
	// A crash can leave a claim for which even the ledger lookup failed.
	Reopening bool
	// Only the missing-terms journal can replace an unused assessment.
	TermsLookup bool
	// Only a reconciliation read for a frozen Semantic command can prove
	// absence. A 404 on the mutation itself is not a receipt.
	TermsReceipt bool
	Clock        func() time.Time
	SavedDue     time.Time
	LeaseUntil   time.Time // execution lease, only constrains a retained binding
	// Optional durable admission budget. Number includes the current slot.
	Number, Limit int
	Deadline      time.Time
	IssueDeadline time.Time // Only constrains a fresh proof after a missing start receipt.
	Timeout       time.Duration
	Result        Result
	Err           error
}

// Decision is immutable outside the transition table. The zero value grants
// no action. The observation is the body-free projection used by the ledger.
type Decision struct {
	operation                                  AttemptOperation
	state                                      AttemptState
	action                                     AttemptAction
	observation                                OwnerObservation
	uncertain, holdBinding, denied, pauseRoute bool
	receiptAbsent                              bool
	look                                       bool
	admissionWait                              bool
	diagnosis                                  error
}

func (d Decision) Look() bool                  { return d.look }
func (d Decision) Valid() bool                 { return d.action != "" }
func (d Decision) Operation() AttemptOperation { return d.operation }
func (d Decision) attemptDecision() Decision   { return d }

// DecisionFromError also recognizes wrapped errors embedding a Decision.
// Never infer a new owner outcome from their fallback Unwrap diagnosis.
func DecisionFromError(err error) Decision {
	var carrier interface{ attemptDecision() Decision }
	if errors.As(err, &carrier) {
		return carrier.attemptDecision()
	}
	return Decision{}
}

func (d Decision) State() AttemptState   { return d.state }
func (d Decision) Action() AttemptAction { return d.action }
func (d Decision) Uncertain() bool       { return d.uncertain }
func (d Decision) HoldBinding() bool     { return d.holdBinding }
func (d Decision) RateLimited() bool     { return d.observation.Status == 429 }
func (d Decision) Denied() bool          { return d.denied }
func (d Decision) ReceiptAbsent() bool   { return d.receiptAbsent }

type CSVWaitKind uint8

const (
	CSVFailure CSVWaitKind = iota
	CSVLook
	CSVAdmission
)

// A closed window or a still-running slot has no new owner outcome.
// Preserve both the failure ladder and the sequence of unanswered calls.
func (d Decision) CSVWait() CSVWaitKind {
	switch {
	case d.AdmissionWait() || d.State() == Running:
		return CSVAdmission
	case d.Look():
		return CSVLook
	default:
		return CSVFailure
	}
}

// AdmissionWait marks a local window refusal. Nothing left MCP and nothing failed.
func (d Decision) AdmissionWait() bool           { return d.admissionWait }
func (d Decision) PauseRoute() bool              { return d.pauseRoute }
func (d Decision) Diagnosis() error              { return d.diagnosis }
func (d Decision) Observation() OwnerObservation { return d.observation }
func (d Decision) Due() time.Time                { return d.observation.Due }
func (d Decision) Reason() string                { return d.observation.Reason }
func (d Decision) Code() string                  { return d.observation.Code }
func (d Decision) BlockCode() string {
	if d.action == Stop {
		if d.diagnosis != nil && d.diagnosis != ErrAttemptBudget {
			return d.diagnosis.Error()
		}
		return d.Code()
	}
	return ""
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
// own database, nothing recorded  WAITING / same            max T / +1 / wait
// own database, commit unknown    RUNNING / same slot       max T / 0 / receipt first
// maintenance evidence            owner outcome / no send   existing hold / audit
//
// A new slot costs one admission. Reading the same slot never authorizes
// a send. A receipt-backed success supersedes any previous uncertainty.
func DecideAttempt(e AttemptEvent) Decision {
	if e.Clock == nil {
		e.Clock = time.Now
	}
	now := e.Clock()
	if !e.Result.Decision.Valid() && e.Err != nil {
		e.Result.Decision = DecisionFromError(e.Err)
		// A lost request to an owner has been observed and keeps its own rule.
		o := e.Result.Observation
		if found, uncertain := StoreFault(e.Err); found && !e.Result.Decision.Valid() && (o.At.IsZero() || o.Status != 0) {
			e.Result.Decision = storeWait(e, uncertain, now)
		}
	}
	if previous := e.Result.Decision; previous.Valid() {
		e.Result.Observation = previous.Observation()
	}
	// Older admissions recorded maintenance as a permanent conflict.
	if o := &e.Result.Observation; DiscoveryMaintenance(o.Status, o.Code) && o.Reason != InvalidWindow && e.Result.Decision.Diagnosis() != ErrAttemptBudget {
		switch e.Operation {
		case Mandate, ReadOwner, CSVSearch, ColumnSearch, Assess:
			o.Reason = "TRANSIENT_OWNER_WAIT"
			if e.Result.Decision.Action() == Stop {
				e.Result.Decision = Decision{}
			}
		}
	}
	if e.Operation == CSVSearch || e.Operation == ColumnSearch {
		// Pipeline reads and idempotent link discovery share the mandate
		// control flow. A broken delay is not a refusal of the request.
		e.Operation = Mandate
		o := &e.Result.Observation
		transient := o.Status == 408 || o.Status == 425 || o.Status == 429 || o.Status >= 500 && o.Status < 600
		lost := o.Status < 400 && (TransientTransport(e.Err) || errors.Is(e.Err, ErrIdempotencyOutcomeUnknown))
		if (transient || lost) && e.Result.Decision.CSVWait() == CSVFailure && e.Result.Decision.Diagnosis() != ErrAttemptBudget {
			e.Result.Decision = Decision{}
			if o.Reason == InvalidWindow || o.Reason == CredentialClockInvalid {
				o.Due = time.Time{}
			}
			if o.Reason != CredentialWait && o.Reason != "OWNER_TIMEOUT" {
				o.Reason = "TRANSIENT_OWNER_WAIT"
			}
		}
	}
	// Normalize historical observations too, before interpreting a malformed
	// owner window or a status that was permanent in the legacy protocol.
	var unavailable *AuthorityUnavailable
	silent := e.Result.Observation.Status == 0 && (errors.Is(e.Err, ErrPolicyUnavailable) || errors.As(e.Err, &unavailable))
	if silent || manifest.CodelistEnabled() || e.Operation == ReadOwner || e.Operation == Propose || e.Operation == OpenCSV {
		switch e.Operation {
		case ReadOwner, Propose, OpenCSV, Assess, Mandate, MandateReceipt, ReviewEffect, Adopt:
			o := &e.Result.Observation
			if silent {
				*o, _ = authorizationWait(e.Err)
			}
			if o.Code == "ANALYSIS_AUTHORIZATION_RESPONSE_INVALID" && o.Status == 502 {
				o.Code, o.Reason = "ANALYSIS_AUTHORITY_UNAVAILABLE", CredentialWait
			}
			if ExchangeTransient(o.Status, e.Err) {
				switch o.Reason {
				case CredentialClockInvalid:
					o.Reason = CredentialWait
				case CredentialWait, "NOT_DISPATCHED", "OWNER_TIMEOUT", callerDeadline:
				default:
					o.Reason = "TRANSIENT_OWNER_WAIT"
				}
			}
		}
	}
	// Only a dispatch with no reply can be a free look. A 408, 425 or
	// owner failure keeps its ordinary treatment even on UNKNOWN replay.
	seen := e.Result.Observation
	look := e.LookBackoff > 0 && seen.Status == 0 && (seen.Reason == "OWNER_TIMEOUT" || seen.Reason == callerDeadline ||
		seen.Code == "OWNER_OUTCOME_UNCERTAIN" && seen.Reason != CredentialWait && seen.Reason != "NOT_DISPATCHED") &&
		(e.Result.AttemptState == "UNKNOWN" || e.Result.AttemptState == "UNRESOLVED" || e.Err != nil && e.Result.AttemptState == "" && !e.Result.Replay)
	if look {
		e.Number = max(0, e.Number-1)
		if e.Result.AttemptState == "" && !e.Result.Decision.Valid() {
			e.Backoff = e.LookBackoff
		}
	}
	d := decideAttempt(e, now)
	d.look = (look || d.look) && (d.action == Wait || d.action == Retry)
	if d.operation == "" {
		d.operation = e.Operation
	}
	d.admissionWait = d.action == Wait && (e.Result.Decision.admissionWait || errors.As(e.Err, new(*WindowBudgetExhaustedError)))
	if e.Operation == ReadOwner && e.Historical && d.state == Rejected && e.Result.Problem != nil && e.Err == nil {
		d.diagnosis = e.HistoricalReadFailure
	}
	o := e.Result.Observation
	// Persist the same refusal for typed local failures and HTTP responses.
	if e.Err != nil && !d.uncertain && d.diagnosis != nil && o.Status == 0 {
		switch d.diagnosis {
		case ErrServiceCredential:
			o.Status = 401
		case ErrCapabilityInactive:
			o.Status = 404
		case ErrCSVShape:
			o.Status = 400
		}
		if o.Status != 0 {
			o.Code = d.diagnosis.Error()
			o.Reason = "OWNER_OBSERVATION"
		}
	}
	d.denied = o.Status == 401 || o.Status == 403 && d.action != Wait && d.action != AwaitProof || o.Code == "MANDATE_GENERATION_CHANGED" || o.Code == "MANDATE_VERSION_CHANGED" || o.Code == "MANDATE_NOT_FOUND"
	if e.Operation == ReadOwner && !e.Historical && d.action == Stop && d.diagnosis == nil && !d.denied && e.Err == nil && (o.Code == "" || e.Result.Replay) {
		// A bodyless refusal without a typed diagnosis cannot prove route inactivity.
		d.diagnosis = ErrOwnerReadRejected
	}
	if e.Operation == Adopt || e.Operation == AdoptionProof || e.Operation == ResumeAdoption {
		d.holdBinding = d.uncertain || d.action == ReadReceipt
		if d.holdBinding && d.diagnosis == nil && (d.action == ReadReceipt || d.action == Stop || e.Historical && d.action == Wait) {
			d.diagnosis = ErrReceiptRequired
		}
	}
	if d.action != Accept || !d.Due().IsZero() {
		o.Due = d.Due()
	}
	if d.action == Wait {
		if d.holdBinding && e.LeaseUntil.After(o.Due) {
			o.Due = e.LeaseUntil
		}
		if !o.Due.After(now) {
			o.Due = now.Add(time.Duration(PollIntervalSeconds) * time.Second)
		}
		if o.Reason == "" || o.Reason == "OWNER_OBSERVATION" {
			o.Reason = "TRANSIENT_OWNER_WAIT"
		}
		// D-155: the threshold only changes cadence. Never shorten an
		// owner floor or turn an uncertain delivery into permission to send.
		if e.exhausted(now) {
			o.Due = maxTime(o.Due, now.Add(SlowRetry))
		}
	}
	if d.action == Stop {
		// Unknown transport faults must remain permanent on a body-free replay.
		if d.uncertain && o.Code == "OWNER_OUTCOME_UNCERTAIN" {
			o.Code = ErrTransportPermanent.Error()
		}
		o.Due = time.Time{}
		if e.Operation == ReviewCheckpoint && d.diagnosis != nil {
			o.Code = d.diagnosis.Error()
		}
		if d.diagnosis == ErrAttemptBudget {
			o.Code = AttemptBudgetCode
		}
	}
	d.pauseRoute = d.action == Wait && (o.Status == 429 || o.Status == 503 || DiscoveryMaintenance(o.Status, o.Code))
	d.observation = o
	return d
}

const SlowRetry = 15 * time.Minute

// Slow reports escalation without consuming or renewing any authority.
func (e AttemptEvent) Slow(now time.Time) bool { return e.exhausted(now) }

func (e AttemptEvent) exhausted(next time.Time) bool {
	return e.Limit > 0 && e.Number >= e.Limit || !e.Deadline.IsZero() && !next.Add(e.Timeout).Before(e.Deadline)
}

func decideAttempt(e AttemptEvent, now time.Time) Decision {
	r, err := e.Result, e.Err
	o := r.Observation
	d := Decision{state: NotSent, action: Proceed, uncertain: e.PriorUnknown, observation: OwnerObservation{Due: e.SavedDue}}
	// A fresh dispatch already has an authoritative ledger decision. Apply
	// only the remaining constraints of the logical operation.
	if previous := r.Decision; previous.Valid() && (previous.action != Wait || previous.Due().After(now)) {
		switch e.Operation {
		case Adopt, Assess, OpenCSV, Propose, Mandate, ReadOwner, ReviewEffect, Resume, ResumeReview, ResumeAdoption:
			if e.PriorUnknown && previous.action != Accept {
				previous.uncertain = true
				if previous.action == Correct {
					previous.action, previous.state = Stop, OutcomeUnknown
				}
			}
			return previous
		}
	}
	if e.Operation == AdoptionProof {
		if r.Decision.action == Wait {
			d = r.Decision
			d.uncertain = true
			return d
		}
		if err != nil {
			return Decision{state: OutcomeUnknown, action: Stop, uncertain: true, diagnosis: ErrReceiptRequired}
		}
		return Decision{state: Succeeded, action: Accept}
	}
	// The semantic command ledger retains the outcome but not the body.
	// Reconcile committed or ambiguous commands, never create another batch.
	if e.Operation == CSVReview {
		e.Operation = ReviewEffect
		decision := decideAttempt(e, now)
		// Even while waiting for the poll floor a committed admission
		// cannot be retried on a lagging negative observation.
		if r.Replay && r.AttemptState == "SUCCEEDED" {
			decision.state = Succeeded
		}
		if r.Replay && (r.AttemptState == "SUCCEEDED" || decision.Uncertain() && decision.Action() == Wait && decision.State() != Running) && !o.Due.After(now) && !permanentTransport(o.Code) && o.Reason != InvalidWindow {
			decision.action = ReadReceipt
		}
		return decision
	}
	// Only Retry on a proven non-delivery can advance an adopt lookup.
	// Finding the end of that chain is distinct from a failed lookup.
	termsLookup := e.Operation == Adopt && e.Reopening && e.TermsLookup
	missing := e.Operation == Adopt && e.Reopening && errors.Is(err, ErrAttemptNotFound)
	endOfChain := missing && (e.Number > 1 && !termsLookup || termsLookup && e.Number > 0 && r.AttemptID == uuid.Nil && !e.PriorUnknown)
	if e.Reopening && err != nil && r.AttemptID == uuid.Nil && !endOfChain {
		d.uncertain = true
	}
	if d.uncertain {
		d.state = OutcomeUnknown
	}
	if o.Due.After(d.observation.Due) {
		d.observation.Due = o.Due
	}
	resume := func(action AttemptAction) Decision {
		// Only proven non-delivery can reach Retry on an adoption lookup.
		// A missing slot (including the first) and a full chain ending
		// without effect both permit a fresh assessment. A success or
		// uncertain admission stops the walk at its receipt instead.
		if termsLookup && action == Retry && !d.uncertain && endOfChain {
			return Decision{state: NotSent, action: Correct}
		}
		d.action = action
		return d
	}
	wait := func() Decision {
		d.state = Waiting
		if floor := now.Add(e.Backoff); e.Backoff > 0 && floor.After(d.observation.Due) {
			d.observation.Due = floor
		}
		d.action = Wait
		return d
	}
	if endOfChain {
		if termsLookup {
			return resume(Retry)
		}
		return wait()
	}
	invalidWindow := o.Reason == InvalidWindow || o.Reason == CredentialClockInvalid
	permanent := permanentTransport(o.Code) || errors.Is(err, ErrTransportPermanent)
	switch e.Operation {
	case Budget:
		return resume(Proceed)
	case ReviewCheckpoint:
		d.state, d.action = Succeeded, Accept
		if err != nil {
			d.state, d.action, d.diagnosis = Rejected, Stop, err
		}
		return d
	case Schedule:
		if previous := r.Decision; previous.Valid() {
			if previous.action != Wait {
				return previous
			}
			d = previous
			if e.SavedDue.After(d.Due()) {
				d.observation.Due = e.SavedDue
			}
		}
		if invalidWindow || permanent {
			d.action = Stop
			return d
		}
		return wait()
	case ResumeProposal:
		// A completed HELD checkpoint has no body. Restore the typed chat
		// diagnosis without admitting or reconciling a command.
		for _, diagnosis := range []error{ErrRevisionConflict, ErrAnalysisScope, ErrServiceCredential, ErrCSVShape, ErrCapabilityInactive} {
			if o.Code == diagnosis.Error() {
				d.action, d.diagnosis = Stop, diagnosis
				return d
			}
		}
		if e.Reopening {
			return resume(Lookup)
		}
		if e.PriorUnknown && e.Bound {
			d.action = ReadReceipt
			return d
		}
		return resume(Proceed)
	case ProposalReceipt:
		if err == nil {
			d.action = Accept
			return d
		}
		if !errors.Is(err, ErrCapabilityInactive) || invalidWindow || permanent {
			d.action, d.diagnosis = Stop, err
			return d
		}
		if o.Code == "UNKNOWN" {
			return resume(Retry)
		}
		return wait()
	case ResumeReview, ResumeAdoption:
		if err != nil {
			d.action, d.diagnosis = Stop, err
			return d
		}
		if e.PriorUnknown {
			d.action = ReadReceipt
			if e.Operation == ResumeAdoption {
				d.action = Lookup
			}
		}
		return d
	}
	if e.Operation == Resume {
		if invalidWindow || permanent || err != nil {
			d.action = Stop
			return d
		}
		if d.observation.Due.After(now) {
			return wait()
		}
		return d
	}
	if e.Operation == Maintenance {
		// Only locally typed permanent query failures can suspend recovery.
		d.state, d.action, d.uncertain = OutcomeUnknown, Wait, true
		if err != nil {
			for _, terminal := range []error{ErrRecoveryRoute, ErrServiceCredential, ErrTransportPermanent} {
				if errors.Is(err, terminal) {
					d.state, d.action, d.diagnosis = Rejected, Stop, terminal
				}
			}
			return d
		}
		switch o.Code {
		case "SUCCEEDED":
			d.state = Succeeded
		case "FAILED":
			d.state = Rejected
		case "NOT_DISPATCHED":
			d.state = NotSent
		case "UNKNOWN":
			return d
		default:
			d.action = Stop
			return d
		}
		d.action, d.uncertain = Accept, false
		return d
	}
	var window *WindowBudgetExhaustedError
	if errors.As(err, &window) {
		if t := window.BudgetWindowEnd(); t.After(d.observation.Due) {
			d.observation.Due = t
		}
		return wait()
	}
	if e.Operation == MandateExpire && o.Code == "MANDATE_VERSION_CHANGED" {
		d.action = ReadReceipt
		return d
	}
	// Issue with proof may have committed even when the response was lost.
	// Only probe an already classified transient 503, never a TLS stop.
	if e.Operation == MandateIssue && (o.Code == "ANALYSIS_START_PROOF_DENIED" || o.Status == 503 && r.Decision.action == Wait) {
		d.action = ReadReceipt
		return d
	}
	if e.Operation == MandateReceipt {
		if o.Status == 403 && o.Code == "HUMAN_PROOF_REQUIRED" {
			if !e.Historical {
				// No command to retry. Release the claim for fresh HUMAN proof.
				if invalidWindow {
					d.action = Stop
					return d
				}
				d.receiptAbsent = true
				if !e.IssueDeadline.IsZero() && (!now.Before(e.IssueDeadline) || !d.observation.Due.Before(e.IssueDeadline)) {
					d.state, d.action = Rejected, Stop
					return d
				}
				d.state = Waiting
				if now.After(d.observation.Due) {
					d.observation.Due = now
				}
				return resume(AwaitProof)
			}
			return wait()
		}
		if r.Decision.Valid() {
			return r.Decision
		}
		e.Operation = Mandate
	}
	if r.Replay && !invalidWindow && !permanent && (r.AttemptState == "RUNNING" || r.AttemptState == "ADMITTED") {
		d = wait()
		d.state, d.uncertain = Running, true
		return d
	}
	// A failed read can retain a transient owner observation without a
	// response body. Classify that evidence before rejecting bodyless reads.
	replayedRead := r.Replay && e.Operation == ReadOwner
	if replayedRead && r.AttemptState != "FAILED" {
		d.action = Stop
		return d
	}
	if e.Operation == ReadOwner && e.TermsReceipt && !e.Historical && err == nil && !invalidWindow &&
		o.Status == 404 && o.Code == "PROPOSAL_RECEIPT_NOT_FOUND" && r.Problem != nil && r.Problem.Status == o.Status && r.Problem.Code == o.Code {
		if d.observation.Due.After(now) {
			return wait()
		}
		d.state = NotSent
		return resume(Retry)
	}
	if r.Replay && r.AttemptState == "SUCCEEDED" {
		if e.Operation == ReviewEffect {
			d.uncertain = true
			return wait()
		}
		if e.Operation == OpenCSV && r.ResultID == nil {
			d.action, d.diagnosis, d.uncertain = Stop, ErrRevisionConflict, true
			return d
		}
		if len(r.Body) > 0 || e.Operation == OpenCSV {
			return Decision{state: Succeeded, action: Accept}
		}
		if invalidWindow {
			d.action, d.uncertain = Stop, true
			return d
		}
		if d.observation.Due.After(now) || e.Operation == Propose {
			d.uncertain = true
			return wait()
		}
		if e.Operation == Adopt {
			return Decision{state: Succeeded, action: ReadReceipt}
		}
		d.state, d.uncertain = Succeeded, false
		return resume(Retry)
	}
	// A complete but incompatible Gateway reply says nothing about a
	// mutation's effect. Its receipt, not another dispatch, must decide.
	if (o.Status == 502 || o.Status == 422) && (o.Code == CodelistInvalid || o.Code == CSVVersionInvalid) && !invalidWindow && !permanent && o.Reason != CredentialWait {
		switch e.Operation {
		case ReadOwner:
			d.state, d.action, d.diagnosis = Rejected, Stop, ErrCSVShape
			return d
		case Propose:
			d.state, d.action, d.uncertain = OutcomeUnknown, ReadReceipt, true
			return d
		case OpenCSV:
			d.state, d.action, d.uncertain = OutcomeUnknown, Stop, true
			return d
		}
	}
	op := RowOperation(0)
	if e.Operation == Propose {
		op = RowPropose
	}
	refusal := CSVRejection(op, o.Status, o.Code)
	if ExchangeTransient(o.Status, err) && (o.Reason == "TRANSIENT_OWNER_WAIT" || o.Reason == CredentialWait) {
		refusal = nil
	}
	if o.Status == 409 && o.Code == ErrStaleBinding.Error() {
		refusal = ErrStaleBinding
	}
	if e.Operation == Propose || e.Operation == OpenCSV || e.Operation == ReadOwner {
		if o.Status == 409 {
			refusal = ErrRevisionConflict
		}
		if o.Status == 403 && refusal == nil {
			refusal = ErrAnalysisScope
			if OwnerDenial(o.Code) {
				refusal = &AuthorizationDeniedError{Owner: true, ReasonCode: o.Code}
			}
		}
	}
	if DiscoveryMaintenance(o.Status, o.Code) && o.Reason == "TRANSIENT_OWNER_WAIT" {
		refusal = nil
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
	if refusal == ErrCSVConfiguration && !invalidWindow && !permanent {
		d.diagnosis = refusal
		return wait()
	}
	if refusal != nil {
		d.state, d.action, d.diagnosis = Rejected, Stop, refusal
		// The owner checks the proofs again before it saves the revision. An
		// outdated one changes nothing there and asks for a new proposal.
		if (refusal == ErrCSVShape || refusal == ErrStaleBinding || localRefusal(o.Code) == refusal) && e.Operation == Propose {
			if d.uncertain {
				d.state = OutcomeUnknown
			} else {
				d.state, d.action = BeforeEffect, Correct
			}
		}
		return d
	}
	// Establish delivery before inspecting the clock. UNKNOWN is evidence
	// of doubt, never by itself evidence that a permanent fault has cleared.
	control := e.Operation == Mandate || e.Operation == MandateIssue || e.Operation == MandateExpire || e.Operation == ReadOwner
	unresolved := r.AttemptState == "UNKNOWN" || r.AttemptState == "UNRESOLVED"
	unsent := o.Reason == CredentialWait || o.Reason == CredentialClockInvalid || o.Reason == "NOT_DISPATCHED"
	if e.Operation == ReviewEffect && manifest.CodelistEnabled() && o.Status == 503 && err == nil && !r.Replay && r.Problem != nil && !r.Problem.exchange {
		switch r.Problem.Code {
		case "SOURCE_UNAVAILABLE", "RATE_LIMITED", "ADMISSION_WINDOW_BUDGET_EXHAUSTED":
			unsent = true
		}
	}
	// Either deadline can interrupt a dispatched command. Only the owner's
	// timeout supplies a poll floor, but both require delivery reconciliation.
	interrupted := o.Reason == "OWNER_TIMEOUT" || o.Reason == callerDeadline
	unknown := !control && !unsent && o.Status != 429 && (invalidWindow && o.Status < 400 || unresolved || errors.Is(err, ErrIdempotencyOutcomeUnknown) ||
		interrupted || o.Status == 408 || o.Status >= 500 || o.Code == "OWNER_OUTCOME_UNCERTAIN" ||
		o.Code == "ANALYSIS_OWNER_OUTCOME_UNCERTAIN" || err != nil && r.AttemptID != uuid.Nil && o.Status < 400 ||
		r.Replay && (r.AttemptState == "RUNNING" || r.AttemptState == "ADMITTED"))
	if unknown {
		d.state, d.uncertain = OutcomeUnknown, true
	}
	if invalidWindow || permanent {
		d.action = Stop
		if !unknown {
			d.state = Rejected
		}
		return d
	}
	transient := unsent || o.Status == 429 || o.Status == 408 || o.Status == 503 || o.Status == 502 || o.Status == 504 ||
		o.Reason == "TRANSIENT_OWNER_WAIT" || interrupted ||
		errors.Is(err, ErrIdempotencyOutcomeUnknown) && o.Status < 400 || unresolved && o.Status == 0
	if control {
		if transient {
			return wait()
		}
		if replayedRead || err != nil || o.Status >= 400 {
			d.state, d.action = Rejected, Stop
		}
		return d
	}
	if err == nil && !r.Replay && r.Problem == nil && o.Status >= 200 && o.Status < 300 {
		return Decision{state: Succeeded, action: Accept}
	}
	if r.Replay && r.AttemptState != "FAILED" && !unresolved {
		d.state, d.action, d.uncertain = OutcomeUnknown, Stop, true
		return d
	}
	if transient {
		// A closed CSV opening can only read the next recorded slot.
		// Deadlines and retry limits govern dispatch, never this lookup.
		if e.Operation == OpenCSV && e.Reopening && r.AttemptID != uuid.Nil && (r.Replay || unresolved) {
			d.action = Lookup
			return d
		}
		if e.Operation == Adopt && unknown {
			if d.observation.Due.After(now) {
				return wait()
			}
			d.action = ReadReceipt
			return d
		}
		if e.Operation != Propose && e.Operation != ReviewEffect && (r.Replay || unresolved) && !d.observation.Due.After(now) {
			if e.Historical || (e.Operation == OpenCSV && r.AttemptID == uuid.Nil) {
				d.action = Stop
				return d
			}
			return resume(Retry)
		}
		return wait()
	}
	d.state, d.action = Rejected, Stop
	if e.Operation == Propose && (o.Status == 422 || err != nil && r.AttemptID != uuid.Nil && o.Status < 400) {
		d.state, d.uncertain = OutcomeUnknown, true
	}
	return d
}

// Gateway problem codes are sanitized before persistence. Only inspect
// machine codes, never the translated message or a transport error string.
func permanentTransport(code string) bool {
	if code == "ANALYSIS_AUTHORIZATION_RESPONSE_INVALID" || code == ErrTransportPermanent.Error() || strings.HasSuffix(code, "_NOT_CONFIGURED") {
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
			if err := localRefusal(code); err != nil {
				return err
			}
			switch code {
			case "CSV_ALL_ROWS_QUARANTINED", IdenticalRows:
				return ErrAllRowsQuarantined
			case "CODELIST_ABSTAIN":
				if manifest.CodelistEnabled() {
					return ErrCSVShape
				}
			// RowCsvPractice.propose validates the draft, its change set,
			// frozen columns and codelist decisions before saveRevision.
			case "ROW_AUTHORITY_REQUIRED", "ROW_EXECUTION_PINS":
				return ErrCSVConfiguration
			// A proof of the columns, never the content, is out of date.
			case "SEM_ASSESS_BINDING_STALE":
				return ErrStaleBinding
			case "CSV_NATIVE_PROPERTY", "CSV_NATIVE_READER", "CSV_CONCEPT_REQUIRES_MAP_OR_LIST",
				"CSV_CONSTRUCTOR", "CSV_CONSTRUCTOR_INPUTS", "CSV_POINT_REQUIRES_LAT_LON", "LIST_TARGET",
				"ACCESS_POLICY_REQUIRED", "CSV_ACCESS_LABEL_UNSUPPORTED", "ROW_DATASET", "ROW_ID", "ROW_PENDING_BASIS", "VALUE_EVIDENCE_MISSING", "LEAF_COVERAGE", "ROW_LEAF",
				"PREVIOUS_BASIS", "RECHECK_COLLISIONS", "UNKNOWN_CHANGE", "CODELIST_PIN", "PAIR_FIELD", "CODELIST_DECISION_REQUIRED", "CODELIST_COVERAGE":
				return ErrCSVShape
			case "DUPLICATE_DEFAULT", "GROUP_REASON", "GROUP_MISSING", "GROUP_OVERLAP", "NO_RECORD_GROUP",
				"RECORD_KEY", keyIncomplete, keyRepeated, "CSV_VOCABULARY_UNVERIFIED",
				"CHANGE_NOT_REQUESTED", "RECHECK_DEPENDENCIES", "ROW_ARGUMENTS", "CSV_REQUEST_SHAPE_REJECTED",
				// Refusals of the check itself, passed on by the owner of the practice.
				"GROUP_CONDITION", "RECORD_GROUP_REF", "KEY_SCOPE", "NODE_KEY", "NODE_SCOPE", "NODE_PORTION", "NODE_CYCLE", "UNKNOWN_PARENT", "ROOT_SHADOW",
				"INPUT_DEPENDENCY", "EXCLUDED_DEPENDENCY", "EXCLUDED_CONDITION", "JOIN_TYPE", "TRANSFORM_TYPE", "LIST_TYPE", "LIST_DEPENDENCY",
				"DECIMAL_CONSTRAINT", "CODELIST_CODES", "CODELIST_PERIOD", "SEM_TERM_NOT_IN_RELEASE", "ROW_SIZE",
				// ROW_INVALID is not here: the owner sends it when it has no
				// reason to name, so it follows the refusals without a reason.
				"CODELIST_REVERIFY_REQUIRED", "CSV_READER_LIMIT",
				// A list without a code: which groups and columns may have none.
				"CSV_ROW_NUMBER_MIXED", "CSV_ROW_NUMBER_USAGE":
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

const AttemptBudgetCode = "RETRY_BUDGET_EXHAUSTED"
