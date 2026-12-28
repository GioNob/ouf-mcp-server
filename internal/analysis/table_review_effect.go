package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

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
	ConsecutiveFailures int             `json:"consecutiveFailures,omitempty"`
	Looks               int             `json:"looks,omitempty"`
	ResendAt            time.Time       `json:"resendAt,omitzero"`
	Confirmed           bool            `json:"confirmed,omitempty"`
	ReviewSlot          int             `json:"reviewSlot,omitempty"`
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
	FinishTableReviewEffect(context.Context, TableReviewJob, orchestration.Decision, time.Time) error
}

func (w BatchWorker) RunTableReviewEffects(ctx context.Context, logger *slog.Logger, authorities *BatchDecisionAuthorities) {
	links := csvQueue(ctx)
	w.runLoop(ctx, logger, func(ctx context.Context) (bool, error) {
		// A delegation can outlive its ready reviews. Check each at most
		// once per pass before spending the shared worker on catalog work.
		pass := w.now()
		for ctx.Err() == nil {
			id, identity, expiry := authorities.nextBefore(w.now(), pass)
			if id == "" {
				break
			}
			if worked, err := w.runTableReviewEffect(ctx, id, identity, expiry); worked || err != nil {
				return worked, err
			}
		}
		if links != nil && ctx.Err() == nil {
			return w.runCSVLink(ctx, links)
		}
		return false, nil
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
	prior := job.Effect
	finish := func(d orchestration.Decision) (bool, error) {
		if d.CSVWait() != orchestration.CSVFailure {
			job.Effect.Attempts = prior.Attempts
		}
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return true, store.FinishTableReviewEffect(end, job, d, w.now())
	}
	fail := func(cause error) (bool, error) {
		return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, Err: cause}))
	}
	if gate := retryBudget(w.now, job.Effect.Attempts, job.Effect.Started); gate.Action() == orchestration.Stop {
		return finish(gate)
	}
	if now.UnixMilli() >= job.Draft.Start.Mandate.BoundView().ExpiresAtMs {
		return fail(errors.New("MANDATE_EXPIRED"))
	}
	if !job.Draft.Start.CurrentCatalog(job.Draft.CatalogHash) {
		return fail(errors.New("TABLE_CATALOG_CHANGED"))
	}
	if !now.Before(cutoff) {
		return finishTablePause(finish, &job, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now}), now)
	}
	call, cancel := context.WithTimeout(WithBatchMandateGateway(ctx, w.Mandates), min(batchCallTime, cutoff.Sub(now)))
	defer cancel()
	if !prior.Sent {
		job.Effect.Attempts++
	}
	if job.Effect.Started.IsZero() {
		job.Effect.Started = now
	}
	if err = VerifyTableMandate(call, job.Draft.Start); err != nil {
		if checkpointErr := store.BeginTableReviewEffect(ctx, job, now); checkpointErr != nil {
			return true, checkpointErr
		}
		// An unavailable authority is retryable only with a classified owner response.
		return finishTableReviewFailure(finish, &job, mandateDecision(err), err, w.now())
	}
	resumeOp := orchestration.ResumeReview
	if prior.Stage == "ADOPT" && prior.Looks == 0 {
		resumeOp = orchestration.ResumeAdoption
	}
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: resumeOp, PriorUnknown: prior.Sent, Clock: w.now})
	lookup := resume.Action() == orchestration.Lookup
	tool, args, key, mutating, err := reviewRequestFor(job, w.now(), resume)
	if err != nil {
		if errors.Is(err, ErrTableAssessmentExpired) && tableReviewCandidate(job) != nil {
			return fail(errors.New(TableAssessBindingStale))
		}
		return fail(errors.New(TableErrorCode(err)))
	}
	if mutating {
		job.Effect.Sent = true
	}
	if err = store.BeginTableReviewEffect(call, job, now); err != nil {
		if errors.Is(err, ErrBatchDispatchBudget) {
			return fail(err)
		}
		return true, err
	}
	if gate := attemptBudget(w.now, 0, cutoff); gate.Action() == orchestration.Stop {
		return finish(gate)
	}
	if mutating && job.Draft.Start.CSV != nil {
		w.csvReviewAttempt = prior.ReviewSlot
	}
	w.termsReceipt = prior.Sent && !mutating && !prior.Confirmed
	result, callErr := w.executeTableReview(call, i, sum, &job.Draft.Start, tool, args, key, nil, lookup, adoptionContext(job))
	decision := result.Decision
	immediate := decision.Action() == orchestration.ReadReceipt
	if immediate {
		tool, args, key, mutating, err = reviewRequestFor(job, w.now(), decision)
		if err != nil {
			return fail(errors.New(TableErrorCode(err)))
		}
		if gate := attemptBudget(w.now, 0, cutoff); gate.Action() == orchestration.Stop {
			return finish(gate)
		}
		job.Effect.Confirmed = decision.State() == orchestration.Succeeded
		job.Effect.ReviewSlot = max(job.Effect.ReviewSlot, result.CSVSemanticAttempt)
		w.csvReviewAttempt, w.termsReceipt = 0, !job.Effect.Confirmed
		result, callErr = w.callTableReview(call, i, sum, &job.Draft.Start, tool, args, key)
		decision = result.Decision
		prior.Sent = true
	}
	at := w.now()
	if gate := retryBudget(w.now, 0, job.Effect.Started); gate.Action() == orchestration.Stop {
		return finish(gate)
	}
	if !decision.Valid() {
		op := orchestration.ReadOwner
		if mutating {
			op = orchestration.ReviewEffect
		}
		decision = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, PriorUnknown: prior.Sent, Clock: func() time.Time { return at }, Result: result, Err: passing(result, callErr)})
	}
	if prior.Sent && !mutating && decision.Action() == orchestration.Retry {
		if prior.ResendAt.IsZero() && immediate {
			job.Effect.ConsecutiveFailures++
			job.Effect.ResendAt = at.Add(batchBackoff(job.Effect.ConsecutiveFailures))
		}
		if at.Before(job.Effect.ResendAt) {
			due := job.Effect.receiptDue(at, job.Effect.ResendAt, orchestration.Decision{})
			return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, SavedDue: due, Deadline: job.Effect.Started.Add(batchBudget)}))
		}
		job.Effect.Sent = false
		job.Effect.ReviewSlot = max(1, job.Effect.ReviewSlot) + 1
		job.Effect.Looks, job.Effect.ResendAt = 0, time.Time{}
		return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: at}))
	}
	if decision.Action() != orchestration.Accept && decision.Action() != orchestration.Proceed {
		if mutating {
			job.Effect.Sent = decision.Uncertain() || decision.HoldBinding()
			job.Effect.ReviewSlot = max(job.Effect.ReviewSlot, result.CSVSemanticAttempt)
			job.Effect.Confirmed = prior.Confirmed || result.Replay && result.AttemptState == "SUCCEEDED"
		}
		return finishTableReviewFailure(finish, &job, decision, callErr, at)
	}
	code := tableReviewResponse(&job, prior.Sent, result.Body)
	if code != "" {
		return fail(errors.New(code))
	}
	job.Effect.Sent = false
	job.Effect.Confirmed = false
	job.Effect.ConsecutiveFailures = 0
	job.Effect.Looks, job.Effect.ResendAt, job.Effect.ReviewSlot = 0, time.Time{}, 0
	due := maxTime(at, result.Observation.Due)
	if job.Effect.Stage == "DONE" {
		due = time.Time{}
	}
	return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: due}))
}

func finishTableReviewFailure(finish func(orchestration.Decision) (bool, error), job *TableReviewJob, decision orchestration.Decision, err error, now time.Time) (bool, error) {
	if decision.Action() == orchestration.Wait {
		return finishTablePause(finish, job, decision, now)
	}
	code := reviewFailureCode(decision.Observation(), err)
	if decision.Action() == orchestration.Stop && (decision.Diagnosis() != nil || decision.Code() == code) {
		return finish(decision)
	}
	return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, Err: errors.New(code)}))
}

func finishTablePause(finish func(orchestration.Decision) (bool, error), job *TableReviewJob, prior orchestration.Decision, now time.Time) (bool, error) {
	started := job.Effect.Started
	if started.IsZero() {
		started = now
	}
	e := &job.Effect
	due := now.Add(firstLook)
	if prior.CSVWait() == orchestration.CSVFailure {
		looking := e.Sent && prior.Observation().Status < 400
		if !looking || !now.Before(e.ResendAt) {
			e.ConsecutiveFailures++
		}
		due = now.Add(batchBackoff(e.ConsecutiveFailures))
		if looking {
			due = e.receiptDue(now, due, prior)
		}
	}
	return finish(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now }, Result: orchestration.Result{Decision: prior}, SavedDue: due, Number: job.Effect.Attempts, Limit: MaxRetryAttempts, Deadline: started.Add(batchBudget)}))
}

func reviewFailureCode(obs orchestration.OwnerObservation, err error) string {
	code := obs.Code
	if !batchGapCode.MatchString(code) || code == "SUCCEEDED" || code == "ANALYSIS_MANDATE_OUTCOME_UNVERIFIED" {
		code = batchOwnerFailure(obs, err)
	}
	return code
}

func tableEffectKey(job TableReviewJob, stage, scope string) string {
	nonce := uuid.NewSHA1(uuid.NameSpaceOID, []byte(Digest([]any{"table-review.v1", job.Draft.AnalysisID, job.Draft.MappingHash, stage, scope})))
	nonce[6] = nonce[6]&0x0f | 0x40
	return nonce.String()
}

func tableReviewRequest(job TableReviewJob, now time.Time) (string, map[string]any, string, bool, error) {
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview, PriorUnknown: job.Effect.Sent, Clock: func() time.Time { return now }})
	return reviewRequestFor(job, now, d)
}

func reviewRequestFor(job TableReviewJob, now time.Time, decision orchestration.Decision) (tool string, args map[string]any, key string, mutation bool, err error) {
	action := decision.Action()
	reopening := action == orchestration.Lookup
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
	if action == orchestration.ReadReceipt {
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
		if candidate == nil || candidate.Verdict != "FIT" || !reopening && !now.Before(candidate.ExpiresAt) {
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
var ErrTableAssessBindingStale = orchestration.ErrStaleBinding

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
				if len(fields) != 13 || !CanonicalUUID(artifact) || received.ExpectedRowVersion == nil || *received.ExpectedRowVersion < 0 || *received.ExpectedRowVersion == 0 && !liveCSV(csv) || received.RevisionID != c.Origin.TermRef || received.PublicationSetID != csv.Pin.Catalog.PublicationSetID {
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
	response, err := w.callTableReview(ctx, i, sum, &d.Start, "semantic.proposal.read",
		map[string]any{"reviewContextRef": d.AnalysisID}, "")
	if err != nil {
		return err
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
	response, err := w.callTableReview(ctx, i, sum, &d.Start, "semantic.proposal.read", map[string]any{"reviewBatchId": d.SemanticBatchID}, "")
	if err != nil {
		return false, err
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

func (w BatchWorker) callTableReview(ctx context.Context, i orchestration.Identity, sum string, start *BatchStart, tool string, args map[string]any, key string, contexts ...json.RawMessage) (orchestration.Result, error) {
	return w.executeTableReview(ctx, i, sum, start, tool, args, key, nil, false, contexts...)
}

func (w BatchWorker) executeTableReview(ctx context.Context, i orchestration.Identity, sum string, start *BatchStart, tool string, args map[string]any, key string, historicalReadFailure error, lookupOnly bool, contexts ...json.RawMessage) (orchestration.Result, error) {
	var tc json.RawMessage
	if len(contexts) > 0 && (tool == TableAssess || tool == "semantic.discovery.adopt") {
		tc = contexts[0]
	}
	cap, ok := w.semanticCapability(tool, i.ActorType)
	csvGet := tool == "semantic.get" && start.CSV != nil
	csvPublication := csvGet && !w.csvTermDetail
	if csvGet && !slices.Contains(i.Scopes, "ouf.semantic.consultation.read") {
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
		return orchestration.Result{}, ErrSemanticBinding
	}
	var cost struct{ HardMaxResultBytes, HardMaxDistinctObjects, HardMaxElapsedMs int64 }
	if json.Unmarshal(cap.BaseCostEnvelope, &cost) != nil || cost.HardMaxResultBytes < 1 || cost.HardMaxElapsedMs < 1 {
		return orchestration.Result{}, ErrSemanticCost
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
	if tool == "semantic.propose" && start != nil {
		LinkProposal(ctx, w.Store, i, start.ID, key)
	}
	invocation := orchestration.Invocation{
		CSVReviewAttempt:  w.csvReviewAttempt,
		CSVReviewRecovery: w.csvReviewRecovery,
		LookupOnly:        lookupOnly, CSVPublication: csvPublication, ServerCheck: csvGet, TableContext: tc, Identity: i, ManifestChecksum: sum, CapabilityID: cap.CapabilityID, AuthorizationCapabilityID: cap.RequiredAuthorization,
		Owner: cap.Owner, OperationClass: cap.OperationClass, GatewayBindingRef: cap.GatewayBindingRef, Arguments: raw, IdempotencyKey: key,
		CorrelationID: uuid.NewString(), Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold,
		BudgetProfile: budgetProfile, Timeout: min(batchCallTime, time.Duration(cost.HardMaxElapsedMs)*time.Millisecond),
		Maximum:       orchestration.Cost{ToolCalls: 1, DistinctObjects: cost.HardMaxDistinctObjects, ResultBytes: cost.HardMaxResultBytes},
		Resource:      orchestration.ResourceContext{ResourceType: "semantic.proposalcommand", TenantID: i.TenantID, Attributes: map[string]string{"module": "SEMANTIC"}},
		CheckDecision: steadyDecision(start.Epoch),
	}
	if tool == "semantic.search" && start.CSV != nil {
		invocation.Resource = orchestration.ResourceContext{ResourceType: "semantic.artifact", TenantID: i.TenantID}
	}
	switch tool {
	case "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates":
		invocation.Resource = orchestration.ResourceContext{}
	}
	if csvGet && w.csvTermDetail {
		invocation.Resource = orchestration.ResourceContext{ResourceType: "semantic.validation", TenantID: i.TenantID}
	}
	if tool == TableAssess && len(tc) > 0 {
		return w.semanticAttempt(ctx, invocation, orchestration.Assess)
	}
	if tool == "semantic.discovery.adopt" {
		return w.semanticAttempt(ctx, invocation, orchestration.Adopt)
	}
	if invocation.OperationClass != "READ" && invocation.OperationClass != "SEARCH" {
		return w.Service.Call(ctx, invocation)
	}

	// A fresh admission key must still respect the clock of the same owner read.
	saved, err := w.Service.SavedObservation(ctx, invocation.Identity, invocation.CapabilityID, invocation.OperationClass, invocation.Arguments)
	gate := ownerDecision(orchestration.Resume, saved, err, w.now())
	if gate.Action() != orchestration.Proceed {
		return orchestration.Result{Decision: gate, Observation: saved}, attemptFailure(gate, err)
	}
	result, err := w.Service.Call(ctx, invocation)
	if tool == TableAssess && start.CSV == nil && result.Problem != nil && result.Problem.Status != 403 && result.Problem.Status != 401 {
		historicalReadFailure = ErrUnavailable
	}
	result.Decision = orchestration.DecideAttempt(orchestration.AttemptEvent{
		Operation: orchestration.ReadOwner, Result: result, Err: passing(result, err), Clock: w.now,
		TermsReceipt: w.termsReceipt && tool == "semantic.proposal.read",
		Historical:   start.CSV == nil, HistoricalReadFailure: historicalReadFailure,
	})
	switch result.Decision.Action() {
	case orchestration.Proceed, orchestration.Accept:
		return result, nil
	default:
		return result, attemptFailure(result.Decision, err)
	}
}

// Walk durable admissions in order. Only DecideAttempt can advance the
// transport slot. Each invocation still checks policy and the same epoch.
func (w BatchWorker) semanticAttempt(ctx context.Context, in orchestration.Invocation, op orchestration.AttemptOperation) (orchestration.Result, error) {
	end := w.now().Add(batchBudget)
	// A negative receipt advances the journal past an uncertain admission.
	// Keep the existing adoption namespace, including older 429 chains.
	first := max(1, in.CSVReviewAttempt)
	limit := MaxRetryAttempts
	slot := orchestration.ColumnAssessmentSlot(ctx)
	if slot != nil && op == orchestration.Assess {
		first = max(1, *slot)
		limit, end = 0, time.Time{}
	}
	admissions, _ := ctx.Value(columnAdmissionsKey{}).(*csvAdmissions)
	if admissions == nil || op != orchestration.Assess {
		admissions = new(csvAdmissions)
	}
	for n := first; ; n++ {
		if slot != nil && op == orchestration.Assess {
			*slot = n
			if err := ctx.Err(); err != nil {
				return orchestration.Result{}, err
			}
		}
		if len(in.TableContext) > 0 {
			if in.CSVReviewRecovery != "" {
				in.CSVReviewAttempt = n
			} else {
				in.CSVSemanticAttempt = n
			}
			in.CSVSemanticBackoff = admissions.prepare(&in, n)
		}
		result, err := w.Service.Call(ctx, in)
		result.CSVSemanticAttempt = n
		obs := result.Observation
		// A renewed journal already bounds its read-only lookup by the
		// current session. A historic dispatch deadline governs sends.
		if n == first && !obs.At.IsZero() && !w.termsLookup && limit != 0 {
			end = obs.At.Add(batchBudget)
		}
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{
			Operation: op, Result: result, Err: passing(result, err), Clock: w.now, LeaseUntil: w.AdoptionLeaseUntil, Historical: len(in.TableContext) == 0, Reopening: in.LookupOnly,
			TermsLookup: w.termsLookup,
			Number:      n - admissions.Free, LookBackoff: in.CSVLookBackoff, Limit: limit, Deadline: end, Timeout: in.Timeout,
		})
		result.Decision = decision
		result.Observation = decision.Observation()
		switch decision.Action() {
		case orchestration.Accept:
			if slot != nil && op == orchestration.Assess && len(result.Body) == 0 {
				// Reconcile the recorded delivery under the same command key.
				return result, ErrUnavailable
			}
			return result, nil
		case orchestration.Retry:
			admissions.record(decision.CSVWait() == orchestration.CSVLook)
			in.CorrelationID = uuid.NewString()
		default:
			return result, attemptFailure(decision, err)
		}
	}
}
