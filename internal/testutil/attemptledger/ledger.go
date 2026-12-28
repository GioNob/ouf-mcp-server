// Package attemptledger models the body-free Reserve/Dispatch/Reconcile
// contract of the PostgreSQL store for in-process workflow tests.
package attemptledger

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type claim struct{ service, principal, tenant, owner, capability, class, key string }
type entry struct {
	hash string
	orchestration.AdmissionDecision
}

type Ledger struct {
	claims map[claim]*entry
	byID   map[uuid.UUID]*entry
}

func (l *Ledger) Reserve(_ context.Context, r orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if l.claims == nil {
		l.claims = make(map[claim]*entry)
		l.byID = make(map[uuid.UUID]*entry)
	}
	k := claim{r.Identity.ServicePrincipalID, r.Identity.PrincipalID, r.Identity.TenantID, r.Owner, r.CapabilityID, r.OperationClass, r.IdempotencyKey}
	if e := l.claims[k]; e != nil {
		if e.hash != r.RequestHash {
			return orchestration.AdmissionDecision{}, orchestration.ErrIdempotencyConflict
		}
		d := e.AdmissionDecision
		if d.AttemptState == "UNKNOWN" || d.AttemptState == "UNRESOLVED" {
			return d, orchestration.ErrIdempotencyOutcomeUnknown
		}
		d.Replay = true
		return d, nil
	}
	if r.LookupOnly {
		return orchestration.AdmissionDecision{}, orchestration.ErrAttemptNotFound
	}
	e := &entry{r.RequestHash, orchestration.AdmissionDecision{AttemptID: r.AttemptID, AttemptState: "ADMITTED"}}
	l.claims[k], l.byID[r.AttemptID] = e, e
	return e.AdmissionDecision, nil
}

func (l *Ledger) Dispatch(_ context.Context, id uuid.UUID, _ string, _ time.Duration, _ int64) error {
	l.byID[id].AttemptState = "RUNNING"
	return nil
}

func (l *Ledger) Reconcile(_ context.Context, id uuid.UUID, _ orchestration.Cost, o orchestration.AttemptOutcome) error {
	e := l.byID[id]
	e.CSVRefusal = o.CSVRefusal
	e.CodelistAbstention = o.CodelistAbstention
	e.Observation, e.ResultID, e.AdoptionRefusalCode = o.Observation(), o.ResultID, o.AdoptionRefusalCode
	if !o.Decision.Uncertain() {
		e.AttemptState = "FAILED"
		if o.Success {
			e.AttemptState = "SUCCEEDED"
		}
	}
	return nil
}

// Attempt exposes the saved row for simulating lease expiry and time passing.
func (l *Ledger) Attempt(id uuid.UUID) *orchestration.AdmissionDecision {
	return &l.byID[id].AdmissionDecision
}

// Count exposes the number of durable attempts, including undispatched slots.
func (l *Ledger) Count() int { return len(l.byID) }
