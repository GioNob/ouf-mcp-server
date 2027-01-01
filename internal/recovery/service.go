package recovery

import (
	"context"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

var ErrInvalidOwnerEvidence = errors.New("invalid owner recovery evidence")
var ErrObjectEvidenceRequired = errors.New("OBJECT_EVIDENCE_REQUIRED")
var ErrRouteUnavailable = orchestration.ErrRecoveryRoute
var ErrCredentialRejected = orchestration.ErrServiceCredential

type Candidate struct {
	AttemptID                                            uuid.UUID
	BackendRequestID, Owner, CapabilityID, CorrelationID string
}
type OwnerQuery struct{ BackendRequestID, Owner, CapabilityID, CorrelationID string }
type OwnerEvidence struct {
	BackendRequestID                   string
	Outcome                            string // SUCCEEDED, FAILED, NOT_DISPATCHED, UNKNOWN
	OutcomeCode, ResultRef             string
	ActualToolCalls, ActualResultBytes int64
	NotBefore                          time.Time `json:"-"`
}
type Store interface {
	CloseLostReads(context.Context, time.Time, int) (int, error)
	MarkStaleAndClaim(context.Context, time.Time, time.Time, string, time.Duration, int) ([]Candidate, error)
	ApplyOwnerEvidence(context.Context, uuid.UUID, string, OwnerEvidence) error
	HoldRecovery(context.Context, uuid.UUID, string) error
	ExpireUnknown(context.Context, time.Time, time.Time, int) (int, error)
}
type OwnerPort interface {
	QueryOutcome(context.Context, OwnerQuery) (OwnerEvidence, error)
}
type AuditPort interface {
	AppendRecoveryAudit(context.Context, uuid.UUID, string, string) error
}
type Result struct{ Claimed, Reconciled, StillUnknown, Unresolved int }
type Service struct {
	Now            func() time.Time
	Store          Store
	Owner          OwnerPort
	Audit          AuditPort
	WorkerID       string
	Lease          time.Duration
	AdmissionGrace time.Duration
	MaxUnknownHold time.Duration
	Batch          int
}

func (s Service) RunOnce(ctx context.Context, now time.Time) (Result, error) {
	if s.WorkerID == "" || s.Lease <= 0 || s.AdmissionGrace <= 0 || s.MaxUnknownHold <= 0 || s.Batch < 1 {
		return Result{}, errors.New("invalid recovery worker configuration")
	}
	// Settle expired reads before an unavailable owner can use the cycle timeout.
	closed, closeErr := s.Store.CloseLostReads(ctx, now, s.Batch)
	// A later pass on the same host must not accept a reply from this pass.
	worker := s.WorkerID + "-" + uuid.NewString()
	clock := s.Now
	if clock == nil {
		clock = time.Now
	}
	result := Result{Reconciled: closed}
	first := closeErr
	record := func(e error) {
		if first == nil {
			first = e
		}
	}
	deadline, bounded := ctx.Deadline()
	for result.Claimed < s.Batch {
		if bounded && time.Until(deadline) <= 500*time.Millisecond {
			break
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		// Claim just before lookup so unvisited work keeps its place and retry count.
		candidates, err := s.Store.MarkStaleAndClaim(ctx, now, now.Add(-s.AdmissionGrace), worker, s.Lease, 1)
		if err != nil {
			return result, errors.Join(first, err)
		}
		if len(candidates) == 0 {
			break
		}
		candidate := candidates[0]
		result.Claimed++
		// Leave half the remaining cycle for persistence and later claims.
		limit := 2 * time.Second
		if bounded {
			limit = min(limit, time.Until(deadline)/2)
		}
		lookup, cancel := context.WithTimeout(ctx, limit)
		evidence, queryErr := s.Owner.QueryOutcome(lookup, OwnerQuery{candidate.BackendRequestID, candidate.Owner, candidate.CapabilityID, candidate.CorrelationID})
		cancel()
		received := clock()
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Maintenance, Clock: func() time.Time { return received }, Err: queryErr,
			Result: orchestration.Result{Observation: orchestration.OwnerObservation{Code: evidence.Outcome}}})
		switch decision.Action() {
		case orchestration.Stop:
			if decision.Diagnosis() == nil {
				record(errors.Join(ErrInvalidOwnerEvidence, s.Store.HoldRecovery(ctx, candidate.AttemptID, worker)))
				continue
			}
			evidence = OwnerEvidence{BackendRequestID: candidate.BackendRequestID, Outcome: "UNRESOLVED", OutcomeCode: decision.Diagnosis().Error()}
		case orchestration.Wait:
			if queryErr != nil {
				evidence = OwnerEvidence{BackendRequestID: candidate.BackendRequestID, Outcome: "UNKNOWN", OutcomeCode: "OWNER_QUERY_UNAVAILABLE"}
				var hint interface{ RetryAfter() string }
				if errors.As(queryErr, &hint) {
					evidence.NotBefore, _ = orchestration.OwnerDue(nil, received, time.Time{}, hint.RetryAfter())
				}
			}
		}
		if evidence.BackendRequestID != candidate.BackendRequestID {
			record(errors.Join(ErrInvalidOwnerEvidence, s.Store.HoldRecovery(ctx, candidate.AttemptID, worker)))
			continue
		}
		err = s.Store.ApplyOwnerEvidence(ctx, candidate.AttemptID, worker, evidence)
		if errors.Is(err, ErrObjectEvidenceRequired) {
			// A receipt without object hashes is incomplete, not a binding violation.
			evidence = OwnerEvidence{BackendRequestID: candidate.BackendRequestID, Outcome: "UNRESOLVED", OutcomeCode: ErrObjectEvidenceRequired.Error()}
			err = s.Store.ApplyOwnerEvidence(ctx, candidate.AttemptID, worker, evidence)
		}
		if err != nil {
			if errors.Is(err, ErrInvalidOwnerEvidence) {
				err = errors.Join(err, s.Store.HoldRecovery(ctx, candidate.AttemptID, worker))
			}
			record(err)
			continue
		}
		if s.Audit != nil {
			record(s.Audit.AppendRecoveryAudit(ctx, candidate.AttemptID, evidence.Outcome, evidence.OutcomeCode))
		}
		if evidence.Outcome == "UNRESOLVED" {
			result.Unresolved++
		} else if evidence.Outcome == "UNKNOWN" {
			result.StillUnknown++
		} else {
			result.Reconciled++
		}
	}
	expired, err := s.Store.ExpireUnknown(ctx, now, now.Add(-s.MaxUnknownHold), s.Batch)
	result.Unresolved += expired
	if first != nil {
		return result, errors.Join(first, err)
	}
	return result, err
}
