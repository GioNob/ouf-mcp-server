package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type TableReviewEffect struct {
	Stage               string          `json:"stage"`
	RevisionID          string          `json:"revisionId,omitempty"`
	Version             int64           `json:"version,omitempty"`
	ValidationRun       string          `json:"validationRun,omitempty"`
	Publication         *PublishedMatch `json:"publication,omitempty"`
	BatchID             string          `json:"batchId,omitempty"`
	Attempts            int             `json:"attempts"`
	Started             time.Time       `json:"started,omitzero"`
	Sent                bool            `json:"sent"`
	Code                string          `json:"code,omitempty"`
	PreviousBatchID     string          `json:"previousBatchId,omitempty"`
	PriorBatchIDs       []string        `json:"priorBatchIds,omitempty"`
	CommandKey          string          `json:"commandKey,omitempty"`
	StaleOrdinal        *int            `json:"staleOrdinal,omitempty"`
	RefreshedAssessment *TableCandidate `json:"refreshedAssessment,omitempty"`
}

type TableReviewJob struct {
	Draft       TableDraft
	Ordinal     int
	Disposition TableDisposition
	Effect      TableReviewEffect
	Fence       string
	Until       time.Time
}

type TableReviewEffects interface {
	ClaimTableReviewEffect(context.Context, Scope, string, string, time.Time) (TableReviewJob, error)
	BeginTableReviewEffect(context.Context, TableReviewJob, time.Time) error
	FinishTableReviewEffect(context.Context, TableReviewJob, time.Time, time.Time, string) error
}

func (w BatchWorker) RunTableReviewEffects(ctx context.Context, logger *slog.Logger, authorities *BatchDecisionAuthorities) {
	w.runLoop(ctx, logger, func(ctx context.Context) (bool, error) {
		id, identity, expiry := authorities.next(w.now())
		if id == "" {
			return false, nil
		}
		return w.runTableReviewEffect(ctx, id, identity, expiry)
	}, 1)
}

func (w BatchWorker) runTableReviewEffect(ctx context.Context, id string, i orchestration.Identity, expiry time.Time) (bool, error) {
	store, ok := w.Store.(TableReviewEffects)
	if !ok || w.Mandates == nil {
		return false, nil
	}
	sum, err := w.Manifest.Checksum()
	if err != nil {
		return false, err
	}
	claim, release := context.WithTimeout(ctx, 2*time.Second)
	job, err := store.ClaimTableReviewEffect(claim, IdentityScope(i), id, sum, w.now())
	release()
	if err != nil || job.Fence == "" {
		return false, err
	}
	now := w.now()
	stopAt := minTime(expiry, job.Until)
	if !job.Effect.Started.IsZero() {
		stopAt = minTime(stopAt, job.Effect.Started.Add(batchBudget))
	}
	cutoff := minTime(stopAt, time.UnixMilli(job.Draft.Start.Mandate.BoundView().ExpiresAtMs))
	finish := func(due time.Time, code string) (bool, error) {
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return true, store.FinishTableReviewEffect(end, job, due, w.now(), code)
	}
	if job.Effect.Attempts >= MaxRetryAttempts || (!job.Effect.Started.IsZero() && !now.Before(job.Effect.Started.Add(batchBudget))) {
		return finish(time.Time{}, "RETRY_BUDGET_EXHAUSTED")
	}
	if now.UnixMilli() >= job.Draft.Start.Mandate.BoundView().ExpiresAtMs {
		return finish(time.Time{}, "MANDATE_EXPIRED")
	}
	if !job.Draft.Start.CurrentCatalog(job.Draft.CatalogHash) {
		return finish(time.Time{}, "TABLE_CATALOG_CHANGED")
	}
	if !now.Before(cutoff) {
		return finish(now.Add(5*time.Second), "")
	}
	call, cancel := context.WithTimeout(WithBatchMandateGateway(ctx, w.Mandates), min(batchCallTime, cutoff.Sub(now)))
	defer cancel()
	prior := job.Effect
	job.Effect.Attempts++
	if job.Effect.Started.IsZero() {
		job.Effect.Started = now
	}
	if err = VerifyTableMandate(call, job.Draft.Start); err != nil {
		if checkpointErr := store.BeginTableReviewEffect(ctx, job, now); checkpointErr != nil {
			return true, checkpointErr
		}
		// An unavailable authority is retryable only with a classified owner response.
		return finishTableReviewFailure(finish, job, mandateObservation(err), err, w.now())
	}
	tool, args, key, mutating, err := tableReviewRequest(job, w.now())
	if err != nil {
		if errors.Is(err, ErrTableAssessmentExpired) && tableReviewCandidate(job) != nil {
			return finish(time.Time{}, TableAssessBindingStale)
		}
		return finish(time.Time{}, TableErrorCode(err))
	}
	if mutating {
		job.Effect.Sent = true
	}
	if err = store.BeginTableReviewEffect(call, job, now); err != nil {
		if errors.Is(err, ErrBatchDispatchBudget) {
			return finish(time.Time{}, err.Error())
		}
		return true, err
	}
	result, callErr := w.callTableReview(call, i, sum, job.Draft.Start.Epoch, tool, args, key, adoptionContext(job))
	at := w.now()
	if !at.Before(job.Effect.Started.Add(batchBudget)) {
		return finish(time.Time{}, "RETRY_BUDGET_EXHAUSTED")
	}
	if result.Problem != nil && result.Problem.Code == TableBatchDisabled {
		job.Effect.Sent = false
		return finish(time.Time{}, TableBatchDisabled)
	}
	if tool == "semantic.discovery.adopt" && callErr != nil {
		// The same decision controls the interactive call and queued effect.
		var paused *BatchMandateError
		job.Effect.Sent = errors.Is(callErr, ErrTableAdoptionReceiptRequired)
		if job.Effect.Sent || errors.As(callErr, &paused) && result.Observation.Due.After(at) {
			due := maxTime(result.Observation.Due, at.Add(batchBackoff(job.Effect.Attempts)))
			if job.Effect.Attempts >= MaxRetryAttempts || !due.Before(job.Effect.Started.Add(batchBudget)) {
				return finish(time.Time{}, "RETRY_BUDGET_EXHAUSTED")
			}
			return finish(due, "")
		}
		return finish(time.Time{}, TableErrorCode(callErr))
	}
	if result.Replay {
		if !mutating {
			return finish(time.Time{}, "OUTCOME_REQUIRES_RECONCILIATION")
		}
		return finish(at, "") // The next attempt reconciles by owner receipt or context.
	}
	if callErr != nil || result.Problem != nil {
		if mutating && result.Observation.Status == http.StatusTooManyRequests {
			job.Effect.Sent = false
		}
		if mutating && job.Effect.Sent && result.Observation.Reason != "RETRY_WINDOW_UNAVAILABLE" &&
			(errors.Is(callErr, orchestration.ErrIdempotencyOutcomeUnknown) ||
				result.Observation.Reason == "OWNER_TIMEOUT" || result.Observation.Status == http.StatusServiceUnavailable) {
			due := maxTime(result.Observation.Due, at.Add(batchBackoff(job.Effect.Attempts)))
			if job.Effect.Attempts >= MaxRetryAttempts || !due.Before(job.Effect.Started.Add(batchBudget)) {
				return finish(time.Time{}, "RETRY_BUDGET_EXHAUSTED")
			}
			return finish(due, "")
		}
		return finishTableReviewFailure(finish, job, result.Observation, callErr, at)
	}
	code := tableReviewResponse(&job, prior.Sent, result.Body)
	if code != "" {
		return finish(time.Time{}, code)
	}
	job.Effect.Sent = false
	due := maxTime(at, result.Observation.Due)
	if job.Effect.Stage == "DONE" {
		due = time.Time{}
	}
	return finish(due, "")
}

func finishTableReviewFailure(finish func(time.Time, string) (bool, error), job TableReviewJob, obs orchestration.OwnerObservation, err error, now time.Time) (bool, error) {
	if mandateTransient(obs) || batchTransient(obs) && obs.Code == "OWNER_REQUEST_FAILED" {
		due := maxTime(obs.Due, now.Add(batchBackoff(job.Effect.Attempts)))
		if job.Effect.Attempts >= MaxRetryAttempts || !due.Before(job.Effect.Started.Add(batchBudget)) {
			return finish(time.Time{}, "RETRY_BUDGET_EXHAUSTED")
		}
		return finish(due, "")
	}
	code := obs.Code
	if !batchGapCode.MatchString(code) || code == "SUCCEEDED" || code == "ANALYSIS_MANDATE_OUTCOME_UNVERIFIED" {
		code = batchOwnerFailure(obs, err)
	}
	return finish(time.Time{}, code)
}

func tableEffectKey(job TableReviewJob, stage, scope string) string {
	nonce := uuid.NewSHA1(uuid.NameSpaceOID, []byte(Digest([]any{"table-review.v1", job.Draft.AnalysisID, job.Draft.MappingHash, stage, scope})))
	nonce[6] = nonce[6]&0x0f | 0x40
	return nonce.String()
}

func tableReviewRequest(job TableReviewJob, now time.Time) (tool string, args map[string]any, key string, mutation bool, err error) {
	effect := job.Effect
	key = tableEffectKey(job, effect.Stage, strconv.Itoa(job.Ordinal))
	if effect.Stage == "ADD" || effect.Stage == "VALIDATE" {
		key = tableEffectKey(job, effect.Stage, effect.RevisionID)
	}
	if effect.Stage == "ADOPT" && effect.RefreshedAssessment != nil {
		key = tableEffectKey(job, "ADOPT", effect.RefreshedAssessment.AssessRef)
	}
	if effect.Stage == "RESUBMIT" || job.Draft.Start.CSV != nil && effect.Stage == "ADOPT" && effect.CommandKey != "" {
		key = effect.CommandKey
	}
	if effect.Sent {
		args = map[string]any{"commandKey": key}
		if effect.Stage == "ADD" || effect.Stage == "SUBMIT" {
			args = map[string]any{"reviewContextRef": job.Draft.AnalysisID}
		}
		if effect.Stage == "RESUBMIT" {
			args = map[string]any{"reviewBatchId": effect.PreviousBatchID}
		}
		return "semantic.proposal.read", args, "", false, nil
	}
	switch effect.Stage {
	case "CONTEXT":
		return "semantic.proposal.read", map[string]any{"reviewContextRef": job.Draft.AnalysisID}, "", false, nil
	case "ADOPT":
		candidate := tableReviewCandidate(job)
		if candidate == nil || candidate.Verdict != "FIT" || !now.Before(candidate.ExpiresAt) {
			return "", nil, "", false, ErrTableAssessmentExpired
		}
		binding := tableAssessmentBinding(job.Draft.Start, job.Draft.RowClass.ClassRef, job.Draft.CatalogHash)
		if candidate.AssessmentBinding != binding {
			return "", nil, "", false, ErrTableAssessBindingStale
		}
		if job.Draft.Start.CSV != nil {
			return "semantic.discovery.adopt", map[string]any{"assessRef": candidate.AssessRef, "analysisId": job.Draft.AnalysisID, "commandKey": key}, key, true, nil
		}
		return "semantic.discovery.adopt", map[string]any{"assessRef": candidate.AssessRef,
			"profileDigest": binding.ProfileDigest, "catalogHash": binding.CatalogHash}, key, true, nil
	case "PROPOSE":
		if json.Unmarshal(job.Disposition.Proposal, &args) != nil || args["semanticId"] == nil {
			return "", nil, "", false, ErrInvalid
		}
		delete(args, "analysisId")
		args["commandKey"] = key
		return "semantic.propose", args, key, true, nil
	case "VALIDATE":
		return "semantic.review.prepare", map[string]any{"revisionId": effect.RevisionID, "expectedRowVersion": effect.Version, "commandKey": key}, key, true, nil
	case "ADD":
		return "semantic.approval.request", map[string]any{"batchAction": "ADD", "reviewContextRef": job.Draft.AnalysisID,
			"item": BatchReviewInput{RevisionID: effect.RevisionID, ExpectedRowVersion: effect.Version, ValidationRunID: effect.ValidationRun}, "commandKey": key}, key, true, nil
	case "SUBMIT":
		return "semantic.approval.request", map[string]any{"batchAction": "SUBMIT", "reviewContextRef": job.Draft.AnalysisID, "reviewBatchId": effect.BatchID, "commandKey": key}, key, true, nil
	case "RESUBMIT":
		return "semantic.approval.request", map[string]any{"batchAction": "RESUBMIT", "reviewContextRef": job.Draft.AnalysisID,
			"reviewBatchId": effect.PreviousBatchID, "commandKey": key}, key, true, nil
	default:
		return "", nil, "", false, ErrInvalid
	}
}

var ErrTableAssessmentExpired = errors.New("TABLE_ASSESSMENT_EXPIRED")
var ErrTableAssessBindingStale = errors.New(TableAssessBindingStale)

type tableOwnerContext struct {
	Kind, ReviewContextRef, ReviewBatchID, State, SuccessorBatchID string
	AllowedActions                                                 []string
	Limits                                                         struct{ MaxItems int }
	Items                                                          []struct{ RevisionID string }
	Counts                                                         struct{ Rejected, ChangesRequested, Expired int }
}

func (owner tableOwnerContext) canResubmit() bool {
	if owner.SuccessorBatchID != "" {
		return false
	}
	resubmit := slices.Contains(owner.AllowedActions, "RESUBMIT_REVIEW")
	return owner.State == "EXPIRED" && owner.Counts.Expired > 0 && resubmit ||
		owner.State == "DECIDED" && (owner.Counts.Rejected > 0 || owner.Counts.ChangesRequested > 0) &&
			(resubmit || slices.Contains(owner.AllowedActions, "REVISE_ITEMS"))
}

func tableReviewCandidate(job TableReviewJob) *TableCandidate {
	if job.Effect.RefreshedAssessment != nil {
		return job.Effect.RefreshedAssessment
	}
	return job.Disposition.Preferred
}

func tableReviewResponse(job *TableReviewJob, read bool, raw []byte) string {
	if !ValidEvidenceJSON(raw) {
		return InvalidOwner
	}
	e := &job.Effect
	if e.Stage == "RESUBMIT" {
		var owner tableOwnerContext
		if json.Unmarshal(raw, &owner) != nil || owner.Kind != "REVIEW_BATCH" || owner.ReviewContextRef != job.Draft.AnalysisID {
			return InvalidOwner
		}
		successor := owner.ReviewBatchID
		if read {
			if owner.ReviewBatchID != e.PreviousBatchID || (owner.State != "EXPIRED" && owner.State != "DECIDED") {
				return "OUTCOME_REQUIRES_RECONCILIATION"
			}
			successor = owner.SuccessorBatchID
		} else if owner.State != "UNDER_REVIEW" && owner.State != "DECIDED" {
			return InvalidOwner
		}
		if !CanonicalUUID(successor) || successor == e.PreviousBatchID {
			return "OUTCOME_REQUIRES_RECONCILIATION"
		}
		e.BatchID, e.Stage = successor, "DONE"
		return ""
	}
	if e.Stage == "CONTEXT" || e.Stage == "ADD" || e.Stage == "SUBMIT" {
		var owner tableOwnerContext
		if json.Unmarshal(raw, &owner) != nil || owner.ReviewContextRef != job.Draft.AnalysisID {
			return InvalidOwner
		}
		if e.Stage == "CONTEXT" {
			if owner.Limits.MaxItems < job.Draft.SemanticCount {
				return "SEM_REVIEW_BATCH_CAPACITY_INSUFFICIENT"
			}
			if !slices.Contains(owner.AllowedActions, "ADD") || !slices.Contains(owner.AllowedActions, "SUBMIT") {
				return "AUTHORIZATION_DENIED"
			}
			e.Stage = "COLLECT"
			return ""
		}
		if owner.Kind != "REVIEW_BATCH" || !CanonicalUUID(owner.ReviewBatchID) {
			return InvalidOwner
		}
		if e.Stage == "ADD" {
			if read && !slices.ContainsFunc(owner.Items, func(i struct{ RevisionID string }) bool { return i.RevisionID == e.RevisionID }) {
				return "OUTCOME_REQUIRES_RECONCILIATION"
			}
			if owner.State != "COLLECTING" && owner.State != "UNDER_REVIEW" && owner.State != "DECIDED" {
				return InvalidOwner
			}
			e.BatchID, e.Stage = owner.ReviewBatchID, "DONE"
			return ""
		}
		if owner.ReviewBatchID != e.BatchID || (owner.State != "UNDER_REVIEW" && owner.State != "DECIDED") {
			return "OUTCOME_REQUIRES_RECONCILIATION"
		}
		e.Stage = "DONE"
		return ""
	}
	if read {
		var receipt struct {
			Operation                                     string
			Result                                        json.RawMessage
			HistoricalSnapshot, OwnerStateMustBeRechecked bool
		}
		operation := e.Stage
		if operation == "PROPOSE" {
			operation = "CREATE"
		}
		if json.Unmarshal(raw, &receipt) != nil || receipt.Operation != operation || !receipt.HistoricalSnapshot || !receipt.OwnerStateMustBeRechecked ||
			!ValidEvidenceJSON(receipt.Result) {
			return "OUTCOME_REQUIRES_RECONCILIATION"
		}
		raw = receipt.Result
	}
	if e.Stage == "VALIDATE" {
		args, _ := json.Marshal(BatchReviewInput{RevisionID: e.RevisionID, ExpectedRowVersion: e.Version})
		checked, ok := batchReviewEffect(BatchWork{Stage: BatchValidate}, BatchWorkColumn{
			EffectArguments: args, EffectRevision: e.RevisionID, EffectKey: tableEffectKey(*job, "VALIDATE", e.RevisionID)}, false, raw)
		if !ok {
			return InvalidOwner
		}
		if checked.EffectCode == "SEMANTIC_VALIDATION_FAILED" {
			return checked.EffectCode
		}
		var next struct{ Item BatchReviewInput }
		if json.Unmarshal(checked.EffectNextArgs, &next) != nil || !CanonicalUUID(next.Item.ValidationRunID) {
			return InvalidOwner
		}
		e.ValidationRun, e.Stage = next.Item.ValidationRunID, "ADD"
		return ""
	}
	var received struct {
		Status, RevisionID, AssessRef, BindingHash, SemanticID, SemanticVersion, PublicationSetID, Origin string
		TargetOrdinal                                                                                     *int
		RowVersion, ExpectedRowVersion                                                                    *int64
		RequestID, CandidateID                                                                            json.RawMessage
	}
	if json.Unmarshal(raw, &received) != nil || !CanonicalUUID(received.RevisionID) {
		return InvalidOwner
	}
	if e.Stage == "ADOPT" {
		c := tableReviewCandidate(*job)
		if c == nil || c.AssessRef != received.AssessRef || c.BindingHash != received.BindingHash || received.TargetOrdinal == nil ||
			*received.TargetOrdinal != job.Ordinal {
			return InvalidOwner
		}
		if c.Origin.TermRef != "" {
			iri := c.Origin.TermRef
			if csv := job.Draft.Start.CSV; csv != nil {
				fields := previewObject(raw)
				artifact, _ := fields["artifactId"].(string)
				if len(fields) != 13 || !CanonicalUUID(artifact) || received.ExpectedRowVersion == nil || *received.ExpectedRowVersion < 1 || received.RevisionID != c.Origin.TermRef || received.PublicationSetID != csv.Pin.Catalog.PublicationSetID {
					return InvalidOwner
				}
				iri = c.TermRef
			}
			if received.Origin != "PUBLISHED" || string(received.RequestID) != "null" || string(received.CandidateID) != "null" ||
				received.Status != "ACTIVE" || received.SemanticID != iri ||
				received.SemanticVersion == "" || !CanonicalUUID(received.PublicationSetID) {
				return InvalidOwner
			}
		} else {
			var requestID, candidateID string
			if !CanonicalUUID(c.Origin.RequestID) || !CanonicalUUID(c.Origin.CandidateID) ||
				json.Unmarshal(received.RequestID, &requestID) != nil || json.Unmarshal(received.CandidateID, &candidateID) != nil ||
				requestID != c.Origin.RequestID || candidateID != c.Origin.CandidateID {
				return InvalidOwner
			}
		}
	} else {
		var proposal struct{ SemanticID string }
		if json.Unmarshal(job.Disposition.Proposal, &proposal) != nil || received.SemanticID != proposal.SemanticID {
			return InvalidOwner
		}
	}
	e.RevisionID = received.RevisionID
	if received.Status == "ACTIVE" && ValidTableReference(received.SemanticID) &&
		received.SemanticVersion != "" && CanonicalUUID(received.PublicationSetID) {
		e.Publication = &PublishedMatch{RevisionID: e.RevisionID, SemanticID: received.SemanticID,
			SemanticVersion: received.SemanticVersion, PublicationSetID: received.PublicationSetID}
		e.Stage = "DONE"
		return ""
	}
	version := received.RowVersion
	if version == nil {
		version = received.ExpectedRowVersion
	}
	if received.Status != "DRAFT" || version == nil || *version < 0 || *version > (1<<53)-1 {
		return InvalidOwner
	}
	e.Version, e.Stage = *version, "VALIDATE"
	return ""
}

func (w BatchWorker) VerifyTableReviewAvailability(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) error {
	response, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, "semantic.proposal.read",
		map[string]any{"reviewContextRef": d.AnalysisID}, "")
	if err != nil {
		return err
	}
	if response.Problem != nil {
		return &BatchMandateError{Observation: response.Observation}
	}
	var owner tableOwnerContext
	if !ValidEvidenceJSON(response.Body) || json.Unmarshal(response.Body, &owner) != nil || owner.ReviewContextRef != d.AnalysisID {
		return ErrProfile
	}
	if !slices.Contains(owner.AllowedActions, "ADD") || !slices.Contains(owner.AllowedActions, "SUBMIT") {
		return orchestration.ErrUnauthorized
	}
	return nil
}

// TableReviewCanResubmit inspects the exact owner batch bound to the frozen mapping.
// The owner decides which revisions are eligible for a successor challenge.
func (w BatchWorker) TableReviewCanResubmit(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (bool, error) {
	if d.Phase != "SUBMITTED" || !d.SemanticPrepared || !CanonicalUUID(d.SemanticBatchID) || d.Reason != "" {
		return false, nil
	}
	response, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, "semantic.proposal.read", map[string]any{"reviewBatchId": d.SemanticBatchID}, "")
	if err != nil {
		return false, err
	}
	if response.Problem != nil {
		return false, &BatchMandateError{Observation: response.Observation}
	}
	var owner tableOwnerContext
	if !ValidEvidenceJSON(response.Body) || json.Unmarshal(response.Body, &owner) != nil || owner.Kind != "REVIEW_BATCH" ||
		owner.ReviewContextRef != d.AnalysisID || owner.ReviewBatchID != d.SemanticBatchID {
		return false, ErrProfile
	}
	return owner.canResubmit(), nil
}

func adoptionContext(job TableReviewJob) json.RawMessage {
	if job.Draft.Start.CSV == nil || job.Effect.Stage != "ADOPT" {
		return nil
	}
	b := tableAssessmentBinding(job.Draft.Start, job.Draft.RowClass.ClassRef, job.Draft.CatalogHash)
	raw, _ := json.Marshal(map[string]string{"profileDigest": b.ProfileDigest, "catalogHash": b.CatalogHash, "rowClassRef": b.RowClassRef})
	return raw
}

func (w BatchWorker) callTableReview(ctx context.Context, i orchestration.Identity, sum, epoch, tool string, args map[string]any, key string, contexts ...json.RawMessage) (orchestration.Result, error) {
	return w.executeTableReview(ctx, i, sum, epoch, tool, args, key, false, contexts...)
}

func (w BatchWorker) executeTableReview(ctx context.Context, i orchestration.Identity, sum, epoch, tool string, args map[string]any, key string, csvPublication bool, contexts ...json.RawMessage) (orchestration.Result, error) {
	var tc json.RawMessage
	if len(contexts) > 0 && (tool == TableAssess || tool == "semantic.discovery.adopt") {
		tc = contexts[0]
	}
	cap, ok := w.semanticCapability(tool, i.ActorType)
	if csvPublication && !slices.Contains(i.Scopes, "ouf.semantic.consultation.read") {
		return orchestration.Result{}, ErrScope
	}
	if tool == TableAssess && len(tc) == 0 {
		// A draft without CSV context retains the historical policy.
		cap.OperationClass, cap.RequiredAuthorization = "READ", "ouf.semantic.search"
	}
	if len(tc) > 0 {
		if !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
			return orchestration.Result{}, ErrScope
		}
		if tool == TableAssess {
			cap.RequiredAuthorization = cap.CapabilityID
		} else {
			cap.RequiredAuthorization = "ouf.semantic.discovery"
		}
		cap.OperationClass = "COMMAND"
	}
	if !ok {
		return orchestration.Result{}, ErrUnavailable
	}
	var cost struct{ HardMaxResultBytes, HardMaxDistinctObjects, HardMaxElapsedMs int64 }
	if json.Unmarshal(cap.BaseCostEnvelope, &cost) != nil || cost.HardMaxResultBytes < 1 || cost.HardMaxElapsedMs < 1 {
		return orchestration.Result{}, ErrUnavailable
	}
	var budgetProfile string
	if tool == "semantic.proposal.read" && (args["reviewBatchId"] != nil || args["reviewContextRef"] != nil) {
		budgetProfile = orchestration.ReviewBatchReadBudgetProfile
		cost.HardMaxDistinctObjects = orchestration.ReviewBatchPageSize
	}
	raw, err := json.Marshal(args)
	if err == nil && len(tc) > 0 {
		raw, err = canonicalCSVArguments(raw)
	}
	if err != nil {
		return orchestration.Result{}, err
	}
	if key == "" {
		key = uuid.NewString()
	}
	invocation := orchestration.Invocation{
		CSVPublication: csvPublication, TableContext: tc, Identity: i, ManifestChecksum: sum, CapabilityID: cap.CapabilityID, AuthorizationCapabilityID: cap.RequiredAuthorization,
		Owner: cap.Owner, OperationClass: cap.OperationClass, GatewayBindingRef: cap.GatewayBindingRef, Arguments: raw, IdempotencyKey: key,
		CorrelationID: uuid.NewString(), Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold,
		BudgetProfile: budgetProfile, Timeout: min(batchCallTime, time.Duration(cost.HardMaxElapsedMs)*time.Millisecond),
		Maximum:  orchestration.Cost{ToolCalls: 1, DistinctObjects: cost.HardMaxDistinctObjects, ResultBytes: cost.HardMaxResultBytes},
		Resource: orchestration.ResourceContext{ResourceType: "semantic.proposalcommand", TenantID: i.TenantID, Attributes: map[string]string{"module": "SEMANTIC"}},
		CheckDecision: func(d orchestration.AuthorizationDecision) error {
			if decisionEpoch(d) != epoch {
				return ErrEpochChanged
			}
			return nil
		},
	}
	if tool == TableAssess && len(tc) > 0 {
		return w.semanticAttempt(ctx, invocation, orchestration.Assess)
	}
	if tool == "semantic.discovery.adopt" {
		return w.semanticAttempt(ctx, invocation, orchestration.Adopt)
	}
	result, err := w.Service.Call(ctx, invocation)
	if err == nil && csvPublication && result.Problem != nil {
		if refusal := CSVRejection(0, result.Problem.Status, result.Problem.Code); refusal != nil {
			return result, refusal
		}
	}
	return result, err
}

// Walk durable admissions in order. Only DecideAttempt can advance the
// transport slot. Each invocation still checks policy and the same epoch.
func (w BatchWorker) semanticAttempt(ctx context.Context, in orchestration.Invocation, op orchestration.AttemptOperation) (orchestration.Result, error) {
	end := w.now().Add(batchBudget)
	for n := 1; n <= MaxRetryAttempts; n++ {
		if len(in.TableContext) > 0 {
			in.CSVSemanticAttempt = n
			in.CSVSemanticBackoff = batchBackoff(n)
		}
		result, err := w.Service.Call(ctx, in)
		now := w.now()
		obs := result.Observation
		if n == 1 && !obs.At.IsZero() {
			end = obs.At.Add(batchBudget)
		}
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{
			Operation: op, Result: result, Err: err, Now: now,
			Number: n, Limit: MaxRetryAttempts, Deadline: end, Timeout: in.Timeout,
		})
		switch decision.Action {
		case orchestration.Accept:
			return result, nil
		case orchestration.ReadReceipt:
			return result, ErrTableAdoptionReceiptRequired
		case orchestration.Wait:
			obs.Due = decision.Due
			if obs.Reason == "" {
				obs.Reason = "TRANSIENT_OWNER_WAIT"
			}
			result.Observation = obs
			if op == orchestration.Adopt && decision.Uncertain {
				return result, ErrTableAdoptionReceiptRequired
			}
			return result, &BatchMandateError{Observation: obs}
		case orchestration.Retry:
			if len(in.TableContext) == 0 || result.AttemptID == uuid.Nil {
				return result, ErrConflict
			}
			in.CorrelationID = uuid.NewString()
		default:
			if decision.Diagnosis != nil {
				return result, decision.Diagnosis
			}
			if err != nil {
				return result, err
			}
			// A terminal problem may also contain Retry-After. Only Wait can
			// issue a timed continuation.
			obs.Due = time.Time{}
			result.Observation = obs
			return result, &BatchMandateError{Observation: obs}
		}
	}
	return orchestration.Result{}, ErrCapacity
}
