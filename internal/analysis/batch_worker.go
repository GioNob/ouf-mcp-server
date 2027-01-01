package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/probe"
	"github.com/google/uuid"
)

const (
	BatchPublished     = "PUBLISHED"
	BatchRequest       = "REQUEST"
	BatchStatus        = "STATUS"
	BatchCandidates    = "CANDIDATES"
	BatchReformulate   = "REFORMULATE"
	BatchAdopt         = "ADOPT"
	BatchPropose       = "PROPOSE"
	BatchDraft         = "DRAFT"
	BatchValidate      = "VALIDATE"
	BatchReviewAdd     = "REVIEW_ADD"
	BatchReviewInspect = "REVIEW_INSPECT"
	// Allow a mandate check, dispatch and immediate receipt read, then checkpoint.
	BatchLease       = 3*batchCallTime + batchLeaseMargin
	batchLeaseMargin = 10 * time.Second
	batchBudget      = 24 * time.Hour
	batchCallTime    = manifest.StandardTimeout
)

func BatchWorkLease(stage string) time.Duration {
	// A HUMAN choice makes one call per claim. Receipt reconciliation and
	// validation each get a fresh fence. Reserving three calls here would
	// outlive even a fresh one-minute delegation after a crash.
	if BatchChoiceStage(stage) {
		return batchCallTime + batchLeaseMargin
	}
	return BatchLease
}

type BatchWork struct {
	AnalysisID, Stage, Fence, PreviousFence, Epoch string
	Profile                                        Profile
	LeaseUntil                                     time.Time
	Columns                                        []BatchWorkColumn
	ReconcileOnly                                  bool
	CheckMandate                                   bool
	Mandate                                        BatchMandate
	DispatchHash                                   string
}

type batchDispatchKey struct{}

// BatchDispatch identifies the leased columns that back a transport attempt.
type BatchDispatch struct {
	AnalysisID, Fence, Stage string
	Ordinals                 []int
}

func (j BatchWork) dispatchContext(ctx context.Context, ordinals []int) context.Context {
	return context.WithValue(ctx, batchDispatchKey{}, BatchDispatch{
		AnalysisID: j.AnalysisID, Fence: j.Fence, Stage: j.Stage, Ordinals: ordinals,
	})
}

func BatchDispatchFromContext(ctx context.Context) (BatchDispatch, bool) {
	dispatch, ok := ctx.Value(batchDispatchKey{}).(BatchDispatch)
	return dispatch, ok
}

func (j BatchWork) Route() string {
	switch j.Stage {
	case BatchReformulate:
		return BatchRequest
	case BatchReviewInspect:
		return BatchDraft
	}
	return j.Stage
}

type BatchWorkColumn struct {
	InvalidCheckpoint         bool
	FrameRestarts             int
	Ordinal, RetryAttempts    int
	Intent, RequestID         string
	RetryStarted, OwnerEnd    time.Time
	CompletedCount            *int
	EffectKey, EffectRevision string
	EffectArguments           []byte
	OriginalAction            string
	DiscoveryHash             string
	Discovery                 BatchDiscoveryInput
}

type BatchWorkResult struct {
	RestartDiscovery                   bool
	Ordinal                            int
	Stage, State                       string
	Due, OwnerEnd, RetryStarted        time.Time
	RetryAttempts                      int
	Outcome                            Outcome
	Candidates                         []BatchCandidate
	EvidenceVersion                    string
	CompletedCount                     *int
	TrafficMetric                      string
	WaitReason                         string
	PublishedSolo                      bool
	EffectState, EffectCode, EffectRef string
	EffectNextArgs                     []byte
	ReviewBatchID, PublicationSetID    string
	ReviewBlockedBy, SemanticID        string
	DiscoveryBinding                   string
	CheckMandate                       bool
}

type BatchWorkerStore interface {
	ClaimBatchWork(context.Context, Scope, string, string, string, time.Time, int) (BatchWork, error)
	BeginBatchDispatch(context.Context, BatchWork, []int, time.Time) error
	FinishBatchWork(context.Context, Scope, BatchWork, []BatchWorkResult, *orchestration.Decision, time.Time) error
	BatchDiscoveryReceipt(context.Context, Scope, string, []byte) (orchestration.Result, error)
	BatchDecisionAttempt(context.Context, Scope, string, string, []byte) (orchestration.Result, bool, error)
}

type BatchWorker struct {
	csvTermDetail      bool
	csvReviewAttempt   int
	csvReviewRecovery  string
	termsLookup        bool
	termsReceipt       bool
	savedReviewPage    bool
	termsPinned        bool
	AdoptionLeaseUntil time.Time
	Store              BatchWorkerStore
	Service            *orchestration.Service
	Manifest           *manifest.Snapshot
	Mandates           BatchMandateGateway
	Now                func() time.Time
}

func (w BatchWorker) now() time.Time {
	if w.Now != nil {
		return w.Now().UTC()
	}
	return time.Now().UTC()
}

// Run serves the queue independently of MCP request lifetimes. DB leases
// enforce the same limits across replicas. An idle worker polls locally.
func (w BatchWorker) Run(ctx context.Context, logger *slog.Logger) {
	go w.runLoop(ctx, logger, w.RunTableDue, 1)
	w.runLoop(ctx, logger, w.RunDue, 2)
}

func (w BatchWorker) RunDecisionEffects(ctx context.Context, logger *slog.Logger, authorities *BatchDecisionAuthorities) {
	w.runLoop(ctx, logger, func(ctx context.Context) (bool, error) {
		id, identity, expires := authorities.next(w.now())
		if id == "" {
			return false, nil
		}
		return w.runInteractive(ctx, id, identity, expires, true)
	}, 1)
}

func (w BatchWorker) runLoop(ctx context.Context, logger *slog.Logger, work func(context.Context) (bool, error), concurrency int) {
	var workers sync.WaitGroup
	for range concurrency {
		workers.Go(func() {
			failures := 0
			for ctx.Err() == nil {
				delay := 250 * time.Millisecond
				worked, err := work(ctx)
				if err != nil && ctx.Err() == nil {
					failures++
					if failures == 1 {
						logger.Warn("batch analysis worker checkpoint unavailable", "reason", SafeError(err))
					}
					// Local checkpoint reads are cheap. Resume within a minute of recovery.
					delay = probe.DelayCapped(failures, err, time.Minute)
				} else {
					if failures > 0 {
						logger.Info("batch analysis worker resumed")
					}
					failures = 0
					if worked {
						continue
					}
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
				case <-timer.C:
				}
				timer.Stop()
			}
		})
	}
	workers.Wait()
}

func (w BatchWorker) RunOnce(ctx context.Context, id string, i orchestration.Identity, expires time.Time) (bool, error) {
	return w.runInteractive(ctx, id, i, expires, w.Mandates != nil)
}

func (w BatchWorker) runInteractive(ctx context.Context, id string, i orchestration.Identity, expires time.Time, decisionsOnly bool) (bool, error) {
	scope := IdentityScope(i)
	now := w.now()
	if !scope.Valid() || i.ActorType != "HUMAN" || i.Delegation == "" || !expires.After(now.Add(batchCallTime+time.Second)) {
		return false, nil
	}
	capability, ok := Find(w.Manifest, BatchTool)
	if !ok || capability.PublicationState != "ACTIVE" {
		return false, ErrUnavailable
	}
	limits, err := PublishedLimits(capability)
	if err != nil {
		return false, err
	}
	checksum, err := w.Manifest.Checksum()
	if err != nil {
		return false, err
	}
	claimCtx, stopClaim := context.WithTimeout(ctx, 2*time.Second)
	claim := w.Store.ClaimBatchWork
	if decisionsOnly {
		store, ok := w.Store.(interface {
			ClaimBatchDecisionWork(context.Context, Scope, string, string, string, time.Time, int) (BatchWork, error)
		})
		if !ok {
			stopClaim()
			return false, ErrUnavailable
		}
		claim = store.ClaimBatchDecisionWork
	}
	job, err := claim(claimCtx, scope, id, checksum, BatchAuthorityBinding(i), now, limits.MaxIntents)
	stopClaim()
	if err != nil || len(job.Columns) == 0 {
		return false, err
	}
	return w.runClaim(ctx, i, scope, checksum, job, limits, expires)
}

func (w BatchWorker) runClaim(ctx context.Context, i orchestration.Identity, scope Scope, checksum string, job BatchWork, limits BatchLimits, expires time.Time) (bool, error) {
	// Bound the call by its durable clocks. The I/O and the
	// subsequent checkpoint never hold the queue transaction open.
	now := w.now()
	deadline := job.LeaseUntil
	if !expires.IsZero() {
		deadline = minTime(deadline, expires)
	}
	for _, col := range job.Columns {
		if job.Stage != BatchStatus && job.Stage != BatchCandidates && col.OwnerEnd.After(now) {
			deadline = minTime(deadline, col.OwnerEnd)
		}
	}
	if w.Now != nil {
		// Keep the remaining duration when the worker uses an injected clock.
		deadline = time.Now().Add(deadline.Sub(now))
	}
	callCtx, stop := context.WithDeadline(ctx, deadline)
	results, pause, err := w.execute(callCtx, i, checksum, job, limits)
	stop()
	if errors.Is(err, ErrBatchDispatchBudget) {
		results, pause, err = w.delayWork(job, w.providerWait(), nil)
	}
	if err != nil {
		return true, err
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	finished := w.now()
	for n := range results {
		if len(results[n].EffectNextArgs) > 0 {
			results[n].Due = finished
		}
	}
	return true, w.Store.FinishBatchWork(finishCtx, scope, job, results, pause, finished)
}

func (w BatchWorker) providerWait() orchestration.Decision {
	return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, Backoff: orchestration.SlowRetry})
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (w BatchWorker) execute(ctx context.Context, i orchestration.Identity, checksum string, job BatchWork, limits BatchLimits) ([]BatchWorkResult, *orchestration.Decision, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// Only published reads share a lease. Split them before any call.
	// An unrelated choice effect still follows its receipt path.
	if !BatchChoiceStage(job.Stage) {
		var invalid []BatchWorkResult
		for _, col := range job.Columns {
			if col.InvalidCheckpoint {
				invalid = append(invalid, batchBlocked(col, "ANALYSIS_CHECKPOINT_INVALID"))
			}
		}
		if len(invalid) > 0 {
			return batchPublishedSplit(job, invalid, w.now()), nil, nil
		}
	}
	c := Coordinator{Service: w.Service, Manifest: w.Manifest}
	mandated := job.Mandate.StartRef != "" && !BatchChoiceStage(job.Stage)
	if mandated {
		if results, pause, stop, err := w.checkBatchMandate(ctx, job); stop {
			return results, pause, err
		}
	} else {
		epoch, err := w.settledEpoch(ctx, c, i, checksum, job)
		job.Epoch = epoch
		if d := orchestration.DecisionFromError(err); d.Action() == orchestration.Wait {
			return w.delayWork(job, d, err)
		}
		if err != nil {
			code := "ANALYSIS_AUTHORITY_UNAVAILABLE"
			if errors.Is(err, orchestration.ErrUnauthorized) {
				code = "AUTHORIZATION_DENIED"
			} else if errors.Is(err, ErrEpochChanged) || errors.Is(err, ErrScope) {
				code = ErrEpochChanged.Error()
			}
			if code == "ANALYSIS_AUTHORITY_UNAVAILABLE" {
				return w.delayWork(job, ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{}, err, w.now()), err)
			}
			return batchBlock(job, code), nil, nil
		}
	}
	if job.Stage == BatchPublished {
		return w.published(ctx, i, checksum, job, limits)
	}
	if BatchChoiceStage(job.Stage) {
		return w.decisionEffect(ctx, i, checksum, job)
	}
	col := job.Columns[0]
	if job.Stage != BatchStatus && job.Stage != BatchCandidates && !col.OwnerEnd.IsZero() && !w.now().Before(col.OwnerEnd) {
		if manifest.LiveCatalogsEnabled() {
			next := pauseDiscovery(col, job.Stage)
			return []BatchWorkResult{next}, nil, nil
		}
		return batchBlock(job, "DISCOVERY_WAIT_EXPIRED"), nil, nil
	}
	tool := "semantic.discovery.status"
	args, _ := json.Marshal(map[string]string{"requestId": col.RequestID})
	admissionKey := ""
	switch job.Stage {
	case BatchRequest, BatchReformulate:
		tool = "semantic.discovery.request"
		discovery := []any{BatchMode, IdentityScope(i), job.Profile.AssetID, job.Profile.ProfileID, col.Ordinal, 1}
		if job.Profile.UnitRef != "" {
			discovery = append(discovery, job.Profile.UnitRef)
		}
		if col.FrameRestarts > 0 {
			discovery = append(discovery, col.FrameRestarts)
		}
		ownerKey := "batch:" + Digest(discovery)
		if job.Stage == BatchReformulate {
			if !CanonicalUUID(col.EffectKey) {
				return batchBlock(job, InvalidOwner), nil, nil
			}
			ownerKey = col.EffectKey
		}
		payload := map[string]any{"requestedArtifactType": "PROPERTY", "intent": col.Intent,
			"preferredLanguages": limits.Languages, "idempotencyKey": ownerKey}
		if col.Discovery.Description != "" {
			payload["description"] = col.Discovery.Description
		}
		if col.Discovery.RowClass != "" {
			payload["rowClass"] = col.Discovery.RowClass
		}

		args, _ = json.Marshal(payload)
		admissionKey = job.Fence
		if job.PreviousFence != "" && !mandated {
			prior, e := w.Store.BatchDiscoveryReceipt(ctx, IdentityScope(i), job.PreviousFence, args)
			if e != nil {
				return nil, nil, e
			}
			if prior.Observation.Reason == orchestration.InvalidWindow {
				return batchBlock(job, "RETRY_WINDOW_UNAVAILABLE"), nil, nil
			}
			if prior.ResultID != nil && prior.AttemptState == "SUCCEEDED" {
				capability, ok := w.semanticCapability(tool, i.ActorType)
				if !ok {
					return batchBlock(job, "ANALYSIS_AUTHORITY_UNAVAILABLE"), nil, nil
				}
				decision, err := c.decision(ctx, i, capability)
				if err != nil {
					return batchBlock(job, batchOwnerFailure(orchestration.OwnerObservation{}, err)), nil, nil
				}
				if decisionEpoch(decision) != job.Epoch {
					return w.delay(job, policyMovingDecision(w.now()), nil, false)
				}
				next := batchPending(col, BatchStatus, maxTime(w.now(), prior.Observation.Due))
				next.Outcome.RequestID = prior.ResultID.String()
				return []BatchWorkResult{next}, nil, nil
			}
			if prior.AttemptState == "SUCCEEDED" ||
				((prior.AttemptState == "FAILED" || prior.Observation.Status >= 400) && ownerDecision(orchestration.Mandate, prior.Observation, nil, w.now()).Action() != orchestration.Wait) {
				return batchBlock(job, batchOwnerFailure(prior.Observation, nil)), nil, nil
			}
			if prior.Observation.Due.After(w.now()) {
				return w.delay(job, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: prior, Clock: w.now}), nil, true)
			}
			// Reconcile by the original owner key. Semantic's request operation
			// atomically returns the original receipt or inserts exactly once.
		}
	case BatchCandidates:
		tool = "semantic.discovery.candidates"
		args, _ = json.Marshal(map[string]any{"requestId": col.RequestID, "includeState": true})
	}
	ordinals := []int{col.Ordinal}
	var r orchestration.Result
	var binding string
	var callErr error
	if mandated {
		if job.DispatchHash, callErr = BatchArgumentsHash(args); callErr != nil {
			return nil, nil, callErr
		}
		if job.Stage == BatchRequest && col.DiscoveryHash != "" && col.DiscoveryHash != job.DispatchHash {
			return batchBlock(job, "ANALYSIS_DISCOVERY_KEY_CONFLICT"), nil, nil
		}
	}
	if mandated {
		var err error
		r, binding, callErr, err = w.dispatchMandate(ctx, job, ordinals, tool, args, 0)
		if err != nil {
			return nil, nil, err
		}
	} else {
		if err := w.begin(ctx, job, ordinals); err != nil {
			return nil, nil, err
		}
		r, callErr = w.call(job.dispatchContext(ctx, ordinals), i, checksum, job, tool, args, admissionKey, 0, 0, 0)
	}
	col = job.Columns[0]
	if r.Observation.At.IsZero() && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if callErr != nil || r.Problem != nil || r.Replay || r.Observation.Reason == orchestration.InvalidWindow {
		if mandated {
			return w.mandateFailure(ctx, job, w.batchDecision(r, callErr), callErr)
		}
		return w.delay(job, w.batchDecision(r, callErr), callErr, false)
	}
	var result BatchWorkResult
	if job.Stage == BatchCandidates {
		result = batchCandidateResult(col, r.Body, r.Observation.At)
	} else {
		result = batchDiscoveryResult(col, job.Route(), r)
		if result.RestartDiscovery {
			wait := maintenanceDecision(r.Observation)
			var results []BatchWorkResult
			var pause *orchestration.Decision
			var err error
			if mandated {
				results, pause, err = w.mandateFailure(ctx, job, wait, nil)
			} else {
				results, pause, err = w.delay(job, wait, nil, false)
			}
			if err == nil && len(results) == 1 && results[0].State == "PENDING" {
				next := &results[0]
				next.Stage, next.RestartDiscovery, next.CheckMandate = BatchRequest, true, mandated
				next.Outcome.RequestID, next.OwnerEnd, next.CompletedCount = "", result.OwnerEnd, nil
			}
			return results, pause, err
		}
		result.CheckMandate = mandated && result.CheckMandate
		if mandated && job.Stage == BatchRequest {
			if binding == "" {
				return batchBlock(job, InvalidOwner), nil, nil
			}
			result.DiscoveryBinding = binding
		}
	}
	if job.Stage == BatchStatus || job.Stage == BatchCandidates {
		result.TrafficMetric = "GET_USEFUL"
		if result.Stage == BatchStatus && result.State == "PENDING" {
			result.TrafficMetric = "GET_REPEATED"
		}
	}
	if mandated {
		if err := w.checkpointMandateObservation(ctx, job, result, r.Observation.At); err != nil {
			return nil, nil, err
		}
	}
	return []BatchWorkResult{result}, nil, nil
}

func (w BatchWorker) begin(ctx context.Context, job BatchWork, ordinals []int) error {
	now := w.now()
	if err := w.Store.BeginBatchDispatch(ctx, job, ordinals, now); err != nil {
		return err
	}
	recordBatchAttempts(job, ordinals, now)
	return nil
}

func recordBatchAttempts(job BatchWork, ordinals []int, now time.Time) {
	for n := range job.Columns {
		col := &job.Columns[n]
		if slices.Contains(ordinals, col.Ordinal) {
			col.RetryAttempts = min(MaxRetryAttempts, col.RetryAttempts+1)
			if col.RetryStarted.IsZero() {
				col.RetryStarted = now
			}
		}
	}
}

func (w BatchWorker) semanticCapability(tool, actor string) (manifest.Capability, bool) {
	cap, ok := Find(w.Manifest, tool)
	return cap, ok && cap.PublicationState == "ACTIVE" && cap.Owner == "semantic" && actor == "HUMAN" &&
		(len(cap.AllowedActors) == 0 || slices.Contains(cap.AllowedActors, actor))
}

func (w BatchWorker) call(ctx context.Context, i orchestration.Identity, checksum string, job BatchWork, tool string, args []byte, admissionKey string, requestBytes int, resultBytes, objects int64) (orchestration.Result, error) {
	cap, ok := w.semanticCapability(tool, i.ActorType)
	if !ok {
		return orchestration.Result{}, ErrUnavailable
	}
	var cost struct{ HardMaxResultBytes, HardMaxDistinctObjects, HardMaxElapsedMs int64 }
	if json.Unmarshal(cap.BaseCostEnvelope, &cost) != nil || cost.HardMaxResultBytes < 1 || cost.HardMaxElapsedMs < 1 {
		return orchestration.Result{}, ErrUnavailable
	}
	if resultBytes == 0 {
		resultBytes, objects = cost.HardMaxResultBytes, cost.HardMaxDistinctObjects
	}
	if tool == "semantic.discovery.status" || tool == "semantic.discovery.candidates" {
		var in struct{ RequestID string }
		_ = json.Unmarshal(args, &in)
		selector, legacy := orchestration.DiscoveryObservationSelectors(w.Service.FingerprintKey, in.RequestID)
		ctx = WithPublicObservation(ctx, selector, legacy, in.RequestID)
	}
	return w.Service.Call(ctx, orchestration.Invocation{
		Identity: i, ManifestChecksum: checksum, CapabilityID: cap.CapabilityID, AuthorizationCapabilityID: cap.RequiredAuthorization,
		Owner: cap.Owner, OperationClass: cap.OperationClass, GatewayBindingRef: cap.GatewayBindingRef,
		Arguments: args, DiscoveryAdmissionKey: admissionKey, BatchRoute: job.Route(), IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(),
		Window: orchestration.AdmissionWindow, Timeout: cap.OwnerTimeout(), RetryThreshold: orchestration.AdmissionRetryThreshold,
		MaxRequestBytes: requestBytes, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: objects, ResultBytes: resultBytes},
		CheckDecision: steadyDecision(job.Epoch),
	})
}

func (w BatchWorker) published(ctx context.Context, i orchestration.Identity, checksum string, job BatchWork, limits BatchLimits) ([]BatchWorkResult, *orchestration.Decision, error) {
	var intents []Intent
	groups := make(map[string][]int)
	results := make([]BatchWorkResult, 0, len(job.Columns))
	for _, col := range job.Columns {
		intent := Intent{Text: col.Intent, Type: "PROPERTY", Languages: limits.Languages}
		if intent.identify() != nil {
			if UsableColumnName(col.Intent) {
				// Semantic discovery accepts headers wider than the published lookup.
				results = append(results, batchPending(col, BatchRequest, w.now()))
			} else {
				results = append(results, batchBlocked(col, "ANALYSIS_COLUMN_INVALID"))
			}
			continue
		}
		if groups[intent.ID] == nil {
			intents = append(intents, intent)
		}
		groups[intent.ID] = append(groups[intent.ID], col.Ordinal)
	}
	if len(intents) == 0 {
		return results, nil, nil
	}
	task := batchTask(intents, limits.Hits, groups, nil, limits.ResponseBytes)
	eligible := func() BatchWork {
		active := job
		active.Columns = make([]BatchWorkColumn, 0, len(task.Columns))
		for _, col := range job.Columns {
			if slices.Contains(task.Columns, col.Ordinal) {
				active.Columns = append(active.Columns, col)
			}
		}
		return active
	}
	mandated := job.Mandate.StartRef != ""
	var decision string
	cap, _ := Find(w.Manifest, BatchTool)
	if !mandated {
		visibility, current, err := (Coordinator{Service: w.Service, Manifest: w.Manifest}).publishedScope(ctx, i, cap)
		if err != nil || visibility == "" {
			return append(results, batchBlock(eligible(), batchOwnerFailure(orchestration.OwnerObservation{}, err))...), nil, nil
		}
		decision = current
	} else {
		var err error
		job.DispatchHash, err = BatchArgumentsHash(task.Arguments)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(task.Arguments)+envelopeSize(i, cap, decision, task.MaxBytes) > limits.RequestBytes {
		return batchPublishedSplit(job, results, w.now()), nil, nil
	}
	var r orchestration.Result
	var callErr error
	if mandated {
		var err error
		r, _, callErr, err = w.dispatchMandate(ctx, job, task.Columns, BatchTool, task.Arguments, task.MaxBytes)
		if err != nil {
			return nil, nil, err
		}
	} else {
		if err := w.begin(ctx, job, task.Columns); err != nil {
			return nil, nil, err
		}
		r, callErr = w.call(job.dispatchContext(ctx, task.Columns), i, checksum, job, BatchTool, task.Arguments, "", limits.RequestBytes, task.MaxBytes, task.MaxObjects)
	}
	if r.Observation.At.IsZero() && ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if callErr != nil || r.Problem != nil || r.Replay || r.Observation.Reason == orchestration.InvalidWindow {
		if r.Problem != nil && (r.Problem.Status == 413 || r.Problem.Status == 422) {
			return batchPublishedSplit(job, results, maxTime(w.now(), r.Observation.Due)), nil, nil
		}
		if mandated {
			retries, pause, err := w.mandateFailure(ctx, eligible(), w.batchDecision(r, callErr), callErr)
			return append(results, retries...), pause, err
		}
		retries, pause, err := w.delay(eligible(), w.batchDecision(r, callErr), callErr, false)
		return append(results, retries...), pause, err
	}
	accepted, valid := AcceptedBatch(task, r.Body)
	if !valid {
		return append(results, batchBlock(eligible(), InvalidOwner)...), nil, nil
	}
	byOrdinal := make(map[int]BatchResult, len(job.Columns))
	for _, evidence := range accepted {
		for _, ordinal := range groups[evidence.ID] {
			byOrdinal[ordinal] = evidence
		}
	}
	for _, col := range job.Columns {
		evidence, found := byOrdinal[col.Ordinal]
		if !found {
			continue
		}
		if evidence.State == "MATCH" {
			match := evidence.Hits[0]
			results = append(results, BatchWorkResult{Ordinal: col.Ordinal, State: "CLOSED", Outcome: Outcome{
				State: "MATCHED_PUBLISHED", Match: &match}})
		} else {
			results = append(results, batchPending(col, BatchRequest, w.now()))
		}
	}
	return results, nil, nil
}

func batchPublishedSplit(job BatchWork, results []BatchWorkResult, now time.Time) []BatchWorkResult {
	for _, col := range job.Columns {
		if slices.ContainsFunc(results, func(r BatchWorkResult) bool { return r.Ordinal == col.Ordinal }) {
			continue
		}
		if len(job.Columns) == 1 {
			results = append(results, batchBlocked(col, "SEM_BATCH_SIZE_LIMIT"))
		} else {
			next := batchPending(col, BatchPublished, now)
			next.PublishedSolo, next.RetryAttempts, next.RetryStarted = true, col.RetryAttempts, col.RetryStarted
			results = append(results, next)
		}
	}
	return results
}

func batchPending(col BatchWorkColumn, stage string, due time.Time) BatchWorkResult {
	result := BatchWorkResult{Ordinal: col.Ordinal, Stage: stage, State: "PENDING", Due: due,
		OwnerEnd: col.OwnerEnd, CompletedCount: col.CompletedCount, Outcome: Outcome{State: "PENDING", RequestID: col.RequestID}}
	// A successful create or poll does not replenish the maintenance budget.
	if col.FrameRestarts > 0 && stage == BatchStatus {
		result.RetryStarted, result.RetryAttempts = col.RetryStarted, col.RetryAttempts
	}
	return result
}

// A spent owner window authorizes neither a replacement command nor a
// terminal outcome. Only an existing request can be polled automatically.
func pauseDiscovery(col BatchWorkColumn, stage string) BatchWorkResult {
	due := time.Time{}
	if liveID(col.RequestID) {
		stage = BatchStatus
		due = col.OwnerEnd
	}
	next := batchPending(col, stage, due)
	next.WaitReason = "DISCOVERY_WAIT_EXPIRED"
	next.RetryStarted, next.RetryAttempts = col.RetryStarted, col.RetryAttempts
	next.CheckMandate = true
	return next
}

func batchBlocked(col BatchWorkColumn, code string) BatchWorkResult {
	return BatchWorkResult{Ordinal: col.Ordinal, State: "CLOSED", RetryAttempts: col.RetryAttempts,
		RetryStarted: col.RetryStarted, OwnerEnd: col.OwnerEnd, CompletedCount: col.CompletedCount,
		Outcome: Outcome{State: "BLOCKED", Reason: code, RequestID: col.RequestID}}
}

func batchBlock(job BatchWork, code string) []BatchWorkResult {
	results := make([]BatchWorkResult, 0, len(job.Columns))
	for _, col := range job.Columns {
		results = append(results, batchBlocked(col, code))
	}
	return results
}

func batchOwnerCode(obs orchestration.OwnerObservation, err error) string {
	if !batchGapCode.MatchString(obs.Code) || obs.Code == "SUCCEEDED" || obs.Code == "OWNER_OUTCOME_UNCERTAIN" {
		return batchOwnerFailure(obs, err)
	}
	return obs.Code
}
func batchOwnerFailure(obs orchestration.OwnerObservation, err error) string {
	switch {
	case errors.Is(err, ErrEpochChanged):
		return ErrEpochChanged.Error()
	case errors.Is(err, orchestration.ErrUnauthorized) || obs.Status == 403 || obs.Status == 401:
		return "AUTHORIZATION_DENIED"
	case obs.Reason == "RETRY_WINDOW_UNAVAILABLE":
		return "RETRY_WINDOW_UNAVAILABLE"
	case errors.Is(err, orchestration.ErrResultLimit) || obs.Code == "SUCCEEDED":
		return InvalidOwner
	case obs.Status >= 400 && obs.Status < 500:
		return "OWNER_REQUEST_REJECTED"
	default:
		return "OUTCOME_REQUIRES_RECONCILIATION"
	}
}

func (w BatchWorker) batchDecision(r orchestration.Result, err error) orchestration.Decision {
	if r.Decision.Valid() {
		return r.Decision
	}
	if errors.Is(err, ErrObservationInterval) && !r.Observation.Due.IsZero() {
		return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: r, Clock: w.now})
	}
	return ownerDecision(orchestration.Mandate, r.Observation, err, w.now())
}

// settledEpoch applies the same decision as a read of the analysis. A worker
// whose store keeps no analysis accepts only the version it was given.
func (w BatchWorker) settledEpoch(ctx context.Context, c Coordinator, i orchestration.Identity, checksum string, job BatchWork) (string, error) {
	current, err := c.Epoch(ctx, i, job.Profile.UnitRef)
	if err != nil || current == job.Epoch {
		return job.Epoch, err
	}
	starts, ok := w.Store.(BatchStore)
	if c.Store, _ = w.Store.(Store); !ok || c.Store == nil {
		return job.Epoch, ErrEpochChanged
	}
	start, err := starts.ReadBatchStart(ctx, IdentityScope(i), job.AnalysisID, checksum)
	if err == nil {
		start, err = c.SettleEpoch(ctx, i, start)
	}
	return start.Epoch, err
}

func (w BatchWorker) delayWork(job BatchWork, d orchestration.Decision, cause error) ([]BatchWorkResult, *orchestration.Decision, error) {
	// A temporary authority failure precedes BeginBatchDispatch. Account
	// for that failed check once without inventing a transport receipt.
	if cause != nil && d.Action() == orchestration.Wait {
		for n := range job.Columns {
			col := &job.Columns[n]
			col.RetryAttempts = min(MaxRetryAttempts, col.RetryAttempts+1)
		}
	}
	if BatchChoiceStage(job.Stage) {
		return w.delayEffect(job, orchestration.Result{Decision: d}, cause, time.Time{})
	}
	return w.delay(job, d, cause, false)
}

func (w BatchWorker) delay(job BatchWork, decision orchestration.Decision, err error, scheduled bool) ([]BatchWorkResult, *orchestration.Decision, error) {
	obs := decision.Observation()
	var window *orchestration.WindowBudgetExhaustedError
	excluded := errors.Is(err, ErrObservationInterval)
	scheduled = scheduled || errors.As(err, &window) || excluded
	metric := ""
	if excluded {
		metric = "GET_EXCLUDED"
	}
	if decision.RateLimited() {
		metric = "429_UNATTESTED"
		if obs.Code == "SEM_BATCH_RATE_LIMITED" || obs.Code == "SEM_DISCOVERY_RATE_LIMITED" {
			metric = "429_SEMANTIC_CODE"
		}
	}
	if decision.Action() != orchestration.Wait {
		results := batchBlock(job, batchOwnerFailure(obs, err))
		results[0].TrafficMetric = metric
		return results, nil, nil
	}
	now := w.now()
	results := make([]BatchWorkResult, 0, len(job.Columns))
	var pause *orchestration.Decision
	for _, col := range job.Columns {
		started, attempts := col.RetryStarted, col.RetryAttempts
		if started.IsZero() {
			started = now
		}
		var backoff time.Duration
		if !scheduled {
			backoff = batchBackoff(attempts)
		}
		schedule := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, Result: orchestration.Result{Decision: decision}, Backoff: backoff, Number: attempts, Limit: MaxRetryAttempts, Deadline: started.Add(batchBudget)})
		due := schedule.Due()
		if schedule.PauseRoute() && (pause == nil || due.After(pause.Due())) {
			pause = &schedule
		}
		next := batchPending(col, job.Stage, due)
		if decision.RateLimited() {
			switch obs.Code {
			case "SEM_DISCOVERY_RATE_LIMITED", "SEM_CANDIDATES_RATE_LIMITED", "SEM_BATCH_RATE_LIMITED":
				next.WaitReason = obs.Code
			}
		}
		if schedule.Action() == orchestration.Stop {
			next = batchBlocked(col, schedule.Code())
		}
		next.RetryStarted, next.RetryAttempts = started, attempts
		results = append(results, next)
	}
	results[0].TrafficMetric = metric
	return results, pause, nil
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func maintenanceDecision(obs orchestration.OwnerObservation) orchestration.Decision {
	obs.Code = orchestration.DiscoveryFrameWait
	return ownerDecision(orchestration.Schedule, obs, nil, obs.At)
}

func batchDiscoveryResult(col BatchWorkColumn, stage string, r orchestration.Result) BatchWorkResult {
	var receipt struct {
		RequestID, State, RecoveryState, ErrorCode string
		BudgetDeadline                             *time.Time
	}
	if !ValidEvidenceJSON(r.Body) || json.Unmarshal(r.Body, &receipt) != nil || !CanonicalUUID(receipt.RequestID) ||
		(col.RequestID != "" && col.RequestID != receipt.RequestID) {
		return batchBlocked(col, InvalidOwner)
	}
	col.RequestID = receipt.RequestID
	if receipt.BudgetDeadline != nil && !receipt.BudgetDeadline.IsZero() && receipt.State != "SUCCEEDED" {
		if col.OwnerEnd.IsZero() {
			col.OwnerEnd = *receipt.BudgetDeadline
		}
		col.OwnerEnd = minTime(col.OwnerEnd, *receipt.BudgetDeadline)
	}
	if manifest.LiveCatalogsEnabled() {
		var timing struct {
			ContinuationRequestID string
			NextAttemptAt         *time.Time
			PollAfterSeconds      int64
		}
		if json.Unmarshal(r.Body, &timing) != nil {
			return batchBlocked(col, InvalidOwner)
		}
		poll, ok := orchestration.OwnerDelay(r.Observation.At, timing.PollAfterSeconds)
		if !ok {
			return batchBlocked(col, InvalidOwner)
		}
		if receipt.State == "RUNNING" || receipt.State == "PENDING" || receipt.State == "RETRY_WAIT" {
			r.Observation.Due = maxTime(r.Observation.Due, poll)
			if timing.NextAttemptAt != nil {
				r.Observation.Due = maxTime(r.Observation.Due, *timing.NextAttemptAt)
			}
		}
		if id := timing.ContinuationRequestID; id != "" && receipt.State == "SUCCEEDED" && (receipt.RecoveryState == "" || receipt.RecoveryState == "ACTIVE") {
			if !liveID(id) || id == receipt.RequestID {
				return batchBlocked(col, InvalidOwner)
			}
			col.RequestID, col.CompletedCount = id, nil
			return batchPending(col, BatchStatus, maxTime(r.Observation.Due, r.Observation.At))
		}
	}
	// Only a matching terminal receipt authorizes a new owner key. A failed
	// read, cancellation or exhausted budget never does.
	if receipt.State == "FAILED" && receipt.ErrorCode == orchestration.DiscoveryFrameWait &&
		(receipt.RecoveryState == "" || receipt.RecoveryState == "ACTIVE" || receipt.RecoveryState == "BLOCKED") &&
		r.Observation.Status >= 200 && r.Observation.Status < 300 && r.Observation.Reason != orchestration.InvalidWindow {
		if !col.OwnerEnd.IsZero() && !r.Observation.At.Before(col.OwnerEnd) {
			return batchBlocked(col, "DISCOVERY_STOPPED")
		}
		return BatchWorkResult{Ordinal: col.Ordinal, OwnerEnd: col.OwnerEnd, RestartDiscovery: true}
	}

	if receipt.State != "CANCELLED" && (receipt.RecoveryState == "PAUSED_EXHAUSTED" || receipt.State == "EXHAUSTED") {
		next := batchPending(col, BatchStatus, maxTime(r.Observation.Due, r.Observation.At.Add(orchestration.SlowRetry)))
		next.CheckMandate = true
		return next
	}
	switch receipt.RecoveryState {
	case "BLOCKED", "CANCELLED":
		return batchBlocked(col, "DISCOVERY_STOPPED")
	}
	due := r.Observation.Due
	if receipt.State == "SUCCEEDED" {
		col.CompletedCount = CompletedCount(col.RequestID, r.Body)
		return batchPending(col, BatchCandidates, maxTime(due, r.Observation.At))
	}
	switch receipt.State {
	case "PENDING", "RUNNING", "RETRY_WAIT":
		floor := r.Observation.At.Add(time.Duration(orchestration.PollIntervalSeconds) * time.Second)
		next := batchPending(col, BatchStatus, maxTime(due, floor))
		next.CheckMandate = receipt.State == "RETRY_WAIT" || receipt.RecoveryState == "RETRY_WAIT"
		return next
	case "FAILED", "CANCELLED":
		return batchBlocked(col, "DISCOVERY_"+receipt.State)
	default:
		if stage == BatchRequest && strings.TrimSpace(receipt.State) == "" {
			next := batchPending(col, BatchStatus, maxTime(due, r.Observation.At))
			next.CheckMandate = receipt.RecoveryState == "RETRY_WAIT"
			return next
		}
		return batchBlocked(col, InvalidOwner)
	}
}
