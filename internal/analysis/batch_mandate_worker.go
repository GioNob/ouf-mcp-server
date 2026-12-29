package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type batchMandateWorkerStore interface {
	BatchMandateStartStore
	NextMandatedBatch(context.Context, time.Time) (Scope, string, error)
	ClaimMandatedBatch(context.Context, Scope, string, string, time.Time, int) (BatchWork, error)
	ClaimBatchMandateControl(context.Context, time.Time, string) (BatchMandateControl, error)
	RecordBatchMandateAttempt(context.Context, BatchWork, []int, time.Time, time.Time) error
	RecordBatchMandatePause(context.Context, BatchWork, orchestration.Decision, time.Time) error
	RecordBatchMandateObservation(context.Context, BatchWork, time.Time, time.Time) error
}

func (w BatchWorker) RunDue(ctx context.Context) (bool, error) {
	store, ok := w.Store.(batchMandateWorkerStore)
	if !ok || w.Mandates == nil {
		return false, ErrUnavailable
	}
	claimCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	control, err := store.ClaimBatchMandateControl(claimCtx, w.now(), uuid.NewString())
	if err != nil {
		return false, err
	}
	if control.AnalysisID != "" {
		stop()
		return true, w.runMandateControl(ctx, store, control)
	}
	scope, id, err := store.NextMandatedBatch(claimCtx, w.now())
	if err != nil || id == "" {
		return false, err
	}
	cap, ok := Find(w.Manifest, BatchTool)
	if !ok || cap.PublicationState != "ACTIVE" {
		return false, ErrUnavailable
	}
	limits, err := PublishedLimits(cap)
	if err != nil {
		return false, err
	}
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return false, err
	}
	job, err := store.ClaimMandatedBatch(claimCtx, scope, id, sum, w.now(), limits.MaxIntents)
	stop()
	if err != nil || len(job.Columns) == 0 {
		return false, err
	}
	// Identity scope contributes to the stable original discovery key. The
	// private Gateway request contains no interactive identity or credential.
	i := orchestration.Identity{ServicePrincipalID: scope.Service, PrincipalID: scope.Principal, TenantID: scope.Tenant}
	return w.runClaim(ctx, i, scope, sum, job, limits, time.Time{})
}

func (w BatchWorker) runMandateControl(ctx context.Context, store batchMandateWorkerStore, job BatchMandateControl) error {
	now := w.now()
	end := job.deadline()
	writeCtx, stopWrite := context.WithTimeout(context.WithoutCancel(ctx), batchCallTime*2)
	defer stopWrite()
	m := job.Mandate
	bound := m.BoundView()
	if m.State == "ACTIVE" && bound.ExpiresAtMs > 0 && now.UnixMilli() >= bound.ExpiresAtMs {
		bound.State = "EXPIRED"
		return store.CommitBatchMandate(writeCtx, job.AnalysisID, m, bound, now)
	}
	if gate := job.admission(w.now, job.ReceiptOnly); gate.Action() == orchestration.Stop {
		return store.FinishBatchMandateControl(writeCtx, job, gate)
	}
	callCtx, stop := context.WithTimeout(ctx, min(batchCallTime, end.Sub(now)))
	if m.State == "ACTIVE" && m.Version < 1 {
		stop()
		return store.FinishBatchMandateControl(writeCtx, job, ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Code: "ANALYSIS_MANDATE_BINDING_MISMATCH"}, ErrConflict, w.now()))
	}
	var view BatchMandateView
	var err error
	if m.State == "PENDING" {
		if job.ReceiptOnly {
			view, err = job.readReceipt(callCtx, w.Mandates)
		} else {
			in := BatchMandateIssue{m.StartRef, m.Generation, m.CommandKey, job.AnalysisID, job.Epoch, m.StartBinding, ""}
			view, err = w.Mandates.Issue(callCtx, in)
		}
	} else {
		view, err = w.Mandates.Expire(callCtx, m.Key(), m.Version)
		if orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateExpire, Result: orchestration.Result{Decision: mandateDecision(err)}, Err: err, Clock: w.now}).Action() == orchestration.ReadReceipt &&
			w.now().UnixMilli() < bound.ExpiresAtMs && attemptBudget(w.now, job.Attempts, end).Action() == orchestration.Proceed {
			if receipt, readErr := w.Mandates.Read(callCtx, m.Key()); readErr == nil &&
				receipt.Ref == m.Ref && receipt.Generation == m.Generation && receipt.AnalysisID == job.AnalysisID &&
				receipt.Version >= m.Version && receipt.TableDiscoveryVersion == m.tableVersion() &&
				(receipt.State == "REVOKED" || receipt.State == "EXPIRED") {
				view, err = receipt, nil
			}
		}
	}
	stop()
	if err != nil && m.State == "ACTIVE" && bound.ExpiresAtMs > 0 && w.now().UnixMilli() >= bound.ExpiresAtMs {
		bound.State = "EXPIRED"
		return store.CommitBatchMandate(writeCtx, job.AnalysisID, m, bound, w.now())
	}
	if err == nil {
		if view.TableDiscoveryVersion != m.tableVersion() || m.State == "ACTIVE" && view.State == "ACTIVE" {
			err = ErrConflict
		} else {
			err = store.CommitBatchMandate(writeCtx, job.AnalysisID, m, view, w.now())
			if !errors.Is(err, ErrConflict) {
				return err
			}
		}
	}
	if job.ReceiptOnly {
		return store.FinishBatchMandateControl(writeCtx, job, job.receiptDecision(w.now, err))
	}
	prior := mandateDecision(err)
	if m.State == "PENDING" {
		prior = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateReceipt, Historical: true, Clock: w.now, Deadline: end, Result: orchestration.Result{Decision: prior}})
	}
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, Backoff: batchBackoff(job.Attempts), Number: job.Attempts, Limit: MaxRetryAttempts, Deadline: end, Result: orchestration.Result{Decision: prior}})
	return store.FinishBatchMandateControl(writeCtx, job, decision)
}

func retryBudget(clock func() time.Time, attempts int, started time.Time) orchestration.Decision {
	if !started.IsZero() {
		started = started.Add(batchBudget)
	}
	return attemptBudget(clock, attempts, started)
}

func attemptBudget(clock func() time.Time, attempts int, deadline time.Time) orchestration.Decision {
	return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Budget, Clock: clock, Number: attempts, Limit: MaxRetryAttempts, Deadline: deadline})
}

// NextClaimRetry schedules a read-only queue check. The caller owns any
// limit on actual owner lookups, independently of this capped delay.
func NextClaimRetry(now time.Time, failures int) time.Time {
	return now.Add(batchBackoff(failures))
}

// NextRecoveryRetry reserves a bounded owner read. MaxUnknownHold belongs
// to the expiry pass, which also checks for a completed observation.
func NextRecoveryRetry(now time.Time, attempts int) time.Time {
	if attemptBudget(func() time.Time { return now }, attempts, time.Time{}).Action() == orchestration.Stop {
		return time.Time{}
	}
	return NextClaimRetry(now, attempts)
}

func batchBackoff(attempts int) time.Duration {
	delay := [...]time.Duration{5 * time.Second, 15 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute}[min(max(attempts-1, 0), 4)]
	return delay + time.Duration(rand.Int64N(int64(delay)/5+1))
}

func ownerDecision(op orchestration.AttemptOperation, obs orchestration.OwnerObservation, err error, now time.Time) orchestration.Decision {
	return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: orchestration.Result{Observation: obs}, Err: passing(orchestration.Result{Observation: obs}, err), Clock: func() time.Time { return now }})
}

func (w BatchWorker) checkBatchMandate(ctx context.Context, job BatchWork) ([]BatchWorkResult, *orchestration.Decision, bool, error) {
	m := job.Mandate
	if w.Mandates == nil || m.State != "ACTIVE" || m.Ref == "" || m.Binding == "" {
		code := m.Reason
		if code == "" {
			code = "ANALYSIS_MANDATE_UNAVAILABLE"
		}
		return batchBlock(job, code), nil, true, nil
	}
	bound := m.BoundView()
	signedExpiry := bound.ExpiresAtMs
	if signedExpiry <= 0 || bound.AnalysisID != job.AnalysisID || bound.Version != m.Version {
		return batchBlock(job, "ANALYSIS_MANDATE_BINDING_MISMATCH"), nil, true, nil
	}
	if w.now().UnixMilli() >= signedExpiry {
		return batchBlock(job, "MANDATE_EXPIRED"), nil, true, nil
	}
	col := job.Columns[0]
	if gate := retryBudget(w.now, col.RetryAttempts, col.RetryStarted); gate.Action() == orchestration.Stop {
		return batchBlock(job, gate.Code()), nil, true, nil
	}
	if !job.CheckMandate {
		return nil, nil, false, nil
	}
	// Read after a wait or an orphaned lease so a revoked mandate never
	// causes a new dispatch. The real admission is still inside dispatch.
	callCtx, stop := context.WithTimeout(ctx, batchCallTime)
	view, err := w.Mandates.Read(callCtx, m.Key())
	stop()
	if err != nil && w.now().UnixMilli() >= signedExpiry {
		return batchBlock(job, "MANDATE_EXPIRED"), nil, true, nil
	}
	if err == nil && (view.Ref != m.Ref || view.Generation != m.Generation || view.AnalysisID != job.AnalysisID ||
		view.Version < m.Version || view.ExpiresAtMs != signedExpiry || (view.State == "ACTIVE" && view.Version != m.Version)) {
		err = ErrConflict
	}
	if err == nil {
		if view.State == "ACTIVE" && w.now().UnixMilli() < signedExpiry {
			return nil, nil, false, nil
		}
		if view.State == "ACTIVE" {
			view.State = "EXPIRED"
		}
		err = batchMandateStateError(view.State)
	}
	decision := mandateDecision(err)
	if decision.Action() == orchestration.Wait {
		ordinals := make([]int, len(job.Columns))
		for n, col := range job.Columns {
			ordinals[n] = col.Ordinal
		}
		if err := w.begin(ctx, job, ordinals); err != nil {
			return nil, nil, true, err
		}
	}
	results, pause, delayErr := w.mandateFailure(ctx, job, decision, err)
	return results, pause, true, delayErr
}

func (w BatchWorker) dispatchMandate(ctx context.Context, job BatchWork, ordinals []int, tool string, args []byte, limit int64) (
	r orchestration.Result, binding string, callErr, checkpointErr error,
) {
	cap, ok := w.semanticCapability(tool, "HUMAN")
	if !ok || BatchStageForOperation(tool) != job.Stage {
		return r, "", ErrUnavailable, nil
	}
	var cost struct{ HardMaxResultBytes, HardMaxElapsedMs int64 }
	if json.Unmarshal(cap.BaseCostEnvelope, &cost) != nil || cost.HardMaxResultBytes < 1 || cost.HardMaxElapsedMs < 1 {
		return r, "", ErrUnavailable, nil
	}
	if limit == 0 {
		limit = cost.HardMaxResultBytes
	}
	started := w.now()
	if err := w.Store.BeginBatchDispatch(ctx, job, ordinals, started); err != nil {
		return r, "", nil, err
	}
	now := w.now()
	if now.UnixMilli() >= job.Mandate.BoundView().ExpiresAtMs {
		p := &orchestration.Problem{Status: http.StatusForbidden, Code: "MANDATE_EXPIRED"}
		return orchestration.Result{Observation: orchestration.OwnerObservation{At: now, Status: p.Status, Code: p.Code}, Problem: p}, "", nil, nil
	}
	callCtx, stop := context.WithTimeout(ctx, min(batchCallTime, time.Duration(cost.HardMaxElapsedMs)*time.Millisecond))
	response, binding, err := w.Mandates.Dispatch(callCtx, BatchMandateDispatch{
		BatchMandateKey: job.Mandate.Key(), AnalysisID: job.AnalysisID, Operation: tool, Arguments: args, AttemptID: job.Fence, CorrelationID: uuid.NewString(),
	}, limit)
	stop()
	obs := orchestration.ObserveOwner(response, err, w.now())
	// Count observed dispatch outcomes and transient failures. A refusal can
	// leave an orphaned lease, but it never changes the retry budget.
	decision := ownerDecision(orchestration.Mandate, obs, err, w.now())
	if !decision.Denied() {
		writeCtx, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer release()
		if checkpointErr := w.Store.(batchMandateWorkerStore).RecordBatchMandateAttempt(writeCtx, job, ordinals, started, w.now()); checkpointErr != nil {
			return r, "", nil, checkpointErr
		}
		recordBatchAttempts(job, ordinals, started)
	}
	return orchestration.Result{Decision: decision, Observation: obs, Body: response.Body, Problem: response.Problem}, binding, err, nil
}

func (w BatchWorker) mandateFailure(ctx context.Context, job BatchWork, decision orchestration.Decision, err error) ([]BatchWorkResult, *orchestration.Decision, error) {
	obs := decision.Observation()
	if decision.Action() == orchestration.Wait {
		if w.now().UnixMilli() >= job.Mandate.BoundView().ExpiresAtMs {
			return batchBlock(job, "MANDATE_EXPIRED"), nil, nil
		}
		results, pause, delayErr := w.delay(job, decision, err, false)
		if delayErr == nil && pause != nil {
			writeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			delayErr = w.Store.(batchMandateWorkerStore).RecordBatchMandatePause(writeCtx, job, *pause, w.now())
		}
		return results, pause, delayErr
	}
	code := batchOwnerCode(obs, err)
	if obs.Reason == orchestration.InvalidWindow {
		code = obs.Reason
	}
	return batchBlock(job, code), nil, nil
}

func (w BatchWorker) checkpointMandateObservation(ctx context.Context, job BatchWork, result BatchWorkResult, observed time.Time) error {
	due := result.Due
	if job.Stage == BatchStatus || job.Stage == BatchCandidates {
		due = maxTime(due, observed.Add(time.Duration(orchestration.PollIntervalSeconds)*time.Second))
	}
	if due.IsZero() {
		return nil
	}
	writeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	return w.Store.(batchMandateWorkerStore).RecordBatchMandateObservation(writeCtx, job, due, w.now())
}
