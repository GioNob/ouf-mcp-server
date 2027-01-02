package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The wakeup is a selector, never authority. Only the authenticated Gateway
// may attest a still active grant for this exact practice and request.
type CSVTargetWake struct {
	AnalysisID  string `json:"analysisId"`
	PracticeRef string `json:"practiceRef"`
	RequestID   string `json:"requestId,omitempty"`
	Serial      int64  `json:"serial"`
	Revision    int64  `json:"revision"`
	Scope       Scope  `json:"-"`
	Fence       string `json:"-"`
	Failures    int    `json:"-"`
}

type csvWakeStore interface {
	ClaimCSVTarget(context.Context, time.Time) (CSVTargetWake, error)
	FinishCSVTarget(context.Context, CSVTargetWake, time.Time) error
}
type csvWakeGateway interface {
	CSVTarget(context.Context, BatchMandateKey, CSVTargetWake) (orchestration.GatewayResponse, error)
}

func (r CSVRevision) wakeRequest() string {
	if r.MeaningTargets != nil {
		return r.MeaningTargets.RequestID
	}
	if r.State == CSVPrepared || r.State == CSVUncertain {
		return r.RefreshedBy
	}
	return ""
}

func (w BatchWorker) runSavedTarget(ctx context.Context) (bool, error) {
	store, ok := w.Store.(csvWakeStore)
	gateway, enabled := w.Mandates.(csvWakeGateway)
	if !ok || !enabled || !FileUnitBatchEnabled() {
		return false, nil
	}
	wake, err := store.ClaimCSVTarget(ctx, w.now())
	if err != nil || wake.AnalysisID == "" {
		return false, err
	}
	due, err := w.resumeTarget(WithBatchMandateGateway(ctx, w.Mandates), gateway, wake)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if errors.Is(err, errShortDelegation) {
		// Nothing was sent. The next claim gets a full permission of its own.
		return true, store.FinishCSVTarget(ctx, wake, w.now().Add(5*time.Second))
	}
	due, wake.Failures = w.csvWakeResult(due, wake.Failures, err)
	return true, store.FinishCSVTarget(ctx, wake, due)
}

func (w BatchWorker) csvWakeResult(due time.Time, failures int, err error) (time.Time, int) {
	if err != nil {
		decision := mandateDecision(err)
		if decision.Action() == orchestration.Wait {
			failures++
			delay := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, Backoff: batchBackoff(failures), Result: orchestration.Result{Decision: decision}})
			due = delay.Due()
		} else if errors.Is(err, ErrConflict) {
			due = w.now().Add(time.Second)
		} else {
			due = time.Time{}
			slog.Warn("csv worker entry ended", "reason", SafeError(err))
		}
	} else {
		failures = 0
	}
	return due, failures
}

func (w BatchWorker) resumeTarget(ctx context.Context, gateway csvWakeGateway, wake CSVTargetWake) (time.Time, error) {
	var zero time.Time
	store, ok := w.Store.(CSVStore)
	base, valid := w.Store.(Store)
	if !ok || !valid {
		return zero, ErrScope
	}
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return zero, err
	}
	d, items, r, err := store.CSVSnapshot(ctx, wake.Scope, wake.AnalysisID, sum)
	if err != nil {
		return zero, err
	}
	s := d.Start
	if r == nil || !r.followCard() || !liveCSV(s.CSV) || !s.CSV.ReviewMeanings() || d.Terms != nil || d.Reason != "" || d.AdoptionPending {
		return zero, nil
	}
	if s.ID != wake.AnalysisID || s.CSV.Pin.PracticeRef != wake.PracticeRef || r.Serial != wake.Serial || r.Revision != wake.Revision || r.wakeRequest() != wake.RequestID {
		return zero, ErrConflict
	}
	if w.now().Before(r.Due) {
		return r.Due, nil
	}
	if err = VerifyTableMandate(ctx, s); err != nil {
		return zero, err
	}
	response, err := gateway.CSVTarget(ctx, s.Mandate.Key(), wake)
	if err != nil || response.Status != 200 {
		obs := orchestration.ObserveOwner(response, err, w.now())
		decision := ownerDecision(orchestration.Mandate, obs, err, w.now())
		return zero, attemptFailure(decision, err)
	}
	var ticket struct {
		PracticeRef, RequestID, AnalysisID, MandateRef, Delegation, Issuer, Audience, AuthenticationContextRef string
		Purpose, ServicePrincipalID, PrincipalID, TenantID, ActorType                                          string
		Generation                                                                                             int
		Scopes                                                                                                 []string
		Claims                                                                                                 *orchestration.IdentityClaims
	}
	if !ValidEvidenceJSON(response.Body) || json.Unmarshal(response.Body, &ticket) != nil || ticket.Purpose != "csv-target" || ticket.ActorType != "HUMAN" || ticket.ServicePrincipalID != wake.Scope.Service || ticket.PrincipalID != wake.Scope.Principal || ticket.TenantID != wake.Scope.Tenant || ticket.PracticeRef != wake.PracticeRef || ticket.RequestID != wake.RequestID || ticket.AnalysisID != s.ID || ticket.MandateRef != s.Mandate.Ref || ticket.Generation != s.Mandate.Generation {
		return zero, ErrScope
	}
	i := orchestration.Identity{ServicePrincipalID: wake.Scope.Service, PrincipalID: wake.Scope.Principal, TenantID: wake.Scope.Tenant, ActorType: ticket.ActorType, Delegation: ticket.Delegation, Issuer: ticket.Issuer, Audience: ticket.Audience, Claims: ticket.Claims, Scopes: ticket.Scopes, AuthenticationContextRef: ticket.AuthenticationContextRef}
	// Single turn only. Never put this authority into the shared HUMAN queue.
	var once BatchDecisionAuthorities
	if BatchAuthorityBinding(i) != s.Authority || !once.observe(s.ID, i, batchCallTime) {
		return zero, ErrScope
	}
	_, _, expiry := once.next(w.now())
	call, cancel := context.WithDeadline(ctx, minTime(expiry, r.Deadline(s)))
	defer cancel()
	c := Coordinator{Store: base, Service: w.Service, Manifest: w.Manifest}
	return c.followTargets(call, i, sum, d, items, *r)
}
