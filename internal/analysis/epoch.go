package analysis

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The policy version of an open analysis (task 430, voce 91).
//
// The version covers the permissions of everybody. A new one says nothing
// about this person and this source, so it never closes the work by itself.
// SettleEpoch is the only place that decides what it means:
//
//	same    -- the version did not change ------------------> go on
//	moves   -- the same person keeps every needed right ----> save the version, go on
//	held    -- a needed right is missing --------------------> stop, nothing saved
//	waits   -- no answer, or the version is still changing --> wait, nothing saved
//	closed  -- no live mandate or no recorded authority -----> stays closed
//	foreign -- another identity, body or authority ----------> refused
//
// held and waits are decided again at every read, so the work goes on by
// itself when the permission or the service comes back. A moved version is not
// an authorization: every call to an owner is still authorized when it is made.
type epochVerdict int

const (
	epochSame epochVerdict = iota
	epochMoves
	epochHeld
	epochWaits
	epochClosed
	epochForeign
)

type epochFacts struct {
	foreign    bool // not the authority that opened the analysis
	closed     bool // no recorded authority, or nothing left to go on with
	changed    bool // the saved version is not the current one
	denied     bool // a needed right is missing now
	unanswered bool // the permissions could not be read as one version
}

func (f epochFacts) verdict() epochVerdict {
	switch {
	case f.foreign:
		return epochForeign
	case f.unanswered:
		return epochWaits
	case f.denied:
		return epochHeld
	case !f.changed:
		return epochSame
	case f.closed:
		return epochClosed
	}
	return epochMoves
}

// RightsHeldError names the right that an open analysis needs and has lost.
type RightsHeldError struct {
	CapabilityID string
	Reason       string
	cause        error
}

func (e *RightsHeldError) Error() string { return e.cause.Error() }
func (e *RightsHeldError) Unwrap() error { return e.cause }

// EpochStage is the saved progress that tells which rights are still needed.
type EpochStage struct {
	State string // of the last proposal, empty before the first
	Terms *CSVTerms
}

type EpochStore interface {
	ReadEpochStage(context.Context, Scope, string) (EpochStage, error)
	// MoveBatchEpoch saves the new version only over the one just read. A lost
	// race returns the version that the winner saved.
	MoveBatchEpoch(context.Context, Scope, string, BatchStart, string) (BatchStart, error)
}

// OpeningEpoch is the version that names the analysis and its mandate. It
// never changes, while Epoch follows the permissions.
func (s BatchStart) OpeningEpoch() string {
	if s.Opened != "" {
		return s.Opened
	}
	return s.Epoch
}

const epochRounds = 3

// SettleEpoch returns the analysis under the policy version of now.
func (c Coordinator) SettleEpoch(ctx context.Context, i orchestration.Identity, start BatchStart) (BatchStart, error) {
	for range epochRounds {
		facts := epochFacts{foreign: start.Authority != "" && start.Authority != BatchAuthorityBinding(i), closed: start.epochClosed(time.Now())}
		var current string
		var held *RightsHeldError
		if !facts.foreign {
			var err error
			if current, err = c.settleRight(ctx, i, epochRight{tool: previewTool(start.Profile.UnitRef)}); err != nil {
				if !errors.As(err, &held) {
					return start, err
				}
				facts.denied = true
			}
			facts.changed = current != start.Epoch
		}
		if facts.verdict() == epochMoves {
			rights, err := c.epochRights(ctx, i, start)
			if err != nil {
				return start, err
			}
			for _, right := range rights {
				seen, err := c.settleRight(ctx, i, right)
				if errors.As(err, &held) {
					facts.denied = true
					break
				}
				if err != nil {
					return start, err
				}
				facts.unanswered = facts.unanswered || seen != current
			}
		}
		switch facts.verdict() {
		case epochSame:
			return start, nil
		case epochForeign:
			return start, ErrScope
		case epochHeld:
			return start, held
		case epochClosed:
			return start, ErrEpochChanged
		case epochWaits:
			continue // The version changed between two answers: read them again.
		}
		store, ok := c.Store.(EpochStore)
		if !ok {
			return start, ErrEpochChanged
		}
		sum, err := c.Manifest.Checksum()
		if err != nil {
			return start, err
		}
		moved, err := store.MoveBatchEpoch(ctx, IdentityScope(i), sum, start, current)
		if err != nil {
			return start, err
		}
		if moved.Epoch == current {
			return moved, nil
		}
		start = moved
	}
	return start, policyMoving()
}

// policyMoving pauses work that met a newer version halfway. The next read
// settles it. It must never be saved as a refusal.
func policyMoving() error {
	return attemptFailure(policyMovingDecision(time.Now()), nil)
}

func policyMovingDecision(now time.Time) orchestration.Decision {
	return ownerDecision(orchestration.Mandate, orchestration.OwnerObservation{Code: "TRANSIENT_OWNER_WAIT", Reason: "TRANSIENT_OWNER_WAIT"}, nil, now)
}

// steadyDecision and steadyEpoch fence the calls of a settled analysis.
func steadyDecision(epoch string) func(orchestration.AuthorizationDecision) error {
	return func(d orchestration.AuthorizationDecision) error {
		if decisionEpoch(d) != epoch {
			return policyMoving()
		}
		return nil
	}
}

func (c Coordinator) steadyEpoch(ctx context.Context, i orchestration.Identity, start BatchStart) error {
	current, err := c.Epoch(ctx, i, start.Profile.UnitRef)
	if err == nil && start.Epoch != "" && current != start.Epoch {
		return policyMoving()
	}
	return err
}

// epochClosed reports work that a new version cannot carry on: the mandate
// was not issued yet, or the file work has none left. The file itself is safe
// and can be opened again.
func (s BatchStart) epochClosed(now time.Time) bool {
	return s.Authority == "" || !s.Started() || s.MandateOver(now)
}

// MandateOver reports a file work that can no longer change. What it already
// sent goes on without it, and can always be read.
func (s BatchStart) MandateOver(now time.Time) bool {
	m := s.Mandate
	return s.CSV != nil && s.Started() && (m.State != "ACTIVE" || now.UnixMilli() >= m.BoundView().ExpiresAtMs)
}

// Started reports an opening that finished. Before that only the same plan
// can go on with it.
func (s BatchStart) Started() bool {
	m := s.Mandate
	return s.Seeded && !s.ReaderOpening && (m.StartRef == "" || m.Ref != "" && m.State != "PENDING")
}

type epochRight struct {
	tool     string
	resource orchestration.ResourceContext
}

// settleRight reads one right. Only a refusal of the policy is a missing
// right. Silence, or a service still without a policy, is a wait.
func (c Coordinator) settleRight(ctx context.Context, i orchestration.Identity, right epochRight) (string, error) {
	cap, ok := Find(c.Manifest, right.tool)
	if !ok || cap.PublicationState != "ACTIVE" {
		return "", ErrPreviewBinding
	}
	d, err := c.decisionOn(ctx, i, cap, right.resource)
	if err == nil {
		return decisionEpoch(d), nil
	}
	if orchestration.DecisionFromError(err).Action() == orchestration.Wait {
		return "", err
	}
	var denied *orchestration.AuthorizationDeniedError
	if errors.As(err, &denied) {
		switch {
		case denied.ReasonCode == "STALE_POLICY_BUNDLE" || denied.ReasonCode == "NO_POLICY_BUNDLE":
			return "", policyMoving()
		case denied.CapabilityID != "":
			return "", &RightsHeldError{CapabilityID: denied.CapabilityID, Reason: denied.ReasonCode, cause: err}
		}
		return "", err
	}
	if orchestration.ExchangeTransient(0, err) {
		return "", policyMoving()
	}
	return "", err
}

// epochRights lists what the analysis still uses, besides the preview. A
// right that the session never carried was not used, and is not required.
func (c Coordinator) epochRights(ctx context.Context, i orchestration.Identity, s BatchStart) ([]epochRight, error) {
	var stage EpochStage
	if store, ok := c.Store.(EpochStore); ok && s.CSV != nil {
		var err error
		if stage, err = store.ReadEpochStage(ctx, IdentityScope(i), s.ID); err != nil {
			return nil, err
		}
	}
	var rights []epochRight
	asked := map[string]bool{}
	add := func(resource orchestration.ResourceContext, tools ...string) {
		for _, tool := range tools {
			cap, ok := Find(c.Manifest, tool)
			// Several tools may share one permission, with its own name.
			if !ok || cap.PublicationState != "ACTIVE" || !slices.Contains(i.Scopes, cap.RequiredAuthorization) || asked[cap.RequiredAuthorization] {
				continue
			}
			asked[cap.RequiredAuthorization] = true
			rights = append(rights, epochRight{tool, resource})
		}
	}
	search := func() {
		add(orchestration.ResourceContext{}, BatchTool, "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates")
	}
	switch {
	case s.Row != nil:
		if s.Row.Contracts.Model == rowV2 {
			add(orchestration.ResourceContext{}, "source.api.prepare")
		}
		return rights, nil
	case s.CSV == nil:
		search()
		return rights, nil
	}
	pin := s.CSV.Pin
	source := orchestration.ResourceContext{TenantID: i.TenantID, ResourceType: "source", ResourceID: pin.SourceID, Attributes: map[string]string{"onboardingVersionId": pin.PracticeRef}}
	add(source, "source.onboarding.read")
	if stage.onlyWatched() {
		return rights, nil
	}
	add(source, "source.onboarding.review.prepare")
	if stage.State == "" || stage.State == CSVPrepared || CSVEditable(stage.State) {
		search()
		add(orchestration.ResourceContext{}, TableRowClasses, TableAssess)
	}
	if stage.Terms.collects() {
		proposal := orchestration.ResourceContext{ResourceType: "semantic.proposalcommand", TenantID: i.TenantID, Attributes: map[string]string{"module": "SEMANTIC"}}
		add(proposal, "semantic.propose", "semantic.review.prepare")
	}
	return rights, nil
}

// onlyWatched reports a proposal that others move: the owner that checks or
// loads it, or the person with the card.
func (s EpochStage) onlyWatched() bool {
	switch s.State {
	case "VERIFYING", "IN_REVIEW", CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED", "CURRENT":
		return true
	}
	return CSVRevision{State: s.State}.Publishing()
}

// collects reports terms that are being sent to their own review.
func (j *CSVTerms) collects() bool {
	if j == nil {
		return false
	}
	stage := j.Stage
	if stage == "HELD" {
		stage = j.StoppedAt
	}
	switch stage {
	case "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "REMOVE", "SUBMIT", "RESUBMIT":
		return true
	}
	return false
}

// RightsStop reports a saved stop whose only cause was the policy: its
// version, or a right missing at that time.
func RightsStop(code string) bool {
	switch code {
	case ErrEpochChanged.Error(), "POLICY_EPOCH_CHANGED", "POLICY_CHANGED", "RIGHTS_CHANGED", "CURRENT_RIGHTS_DENIED", "AUTHORIZATION_DENIED", orchestration.ErrUnauthorized.Error():
		return true
	}
	return orchestration.OwnerDenial(code) || PermissionHold(code)
}

// ReopenRights resumes the searches that such a stop had closed.
func (r *TableRowClass) ReopenRights(now time.Time, s BatchStart) bool {
	end := time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)
	reopened := false
	reopen := func(retry *CSVMeaningRetry) {
		if retry != nil && RightsStop(retry.Stop) {
			if retry.WaitSince.IsZero() {
				*retry = CSVMeaningRetry{Started: now, Deadline: minTime(now.Add(batchBudget), end), ServiceWait: true}
			} else {
				// Other columns may still be waiting on an owner.
				retry.Stop = ""
				retry.Deadline = end
			}
			reopened = true
		}
	}
	reopen(r.ClassRetry)
	reopen(r.MeaningRetry)
	if r.Pipeline != nil {
		reopen(&r.Pipeline.Retry)
	}
	return reopened
}

// ReopenRights resumes the terms from the step where such a stop left them.
func (j *CSVTerms) ReopenRights() bool {
	if j == nil || j.Stage != "HELD" || j.StoppedAt == "" || !RightsStop(j.Reason) || j.transitionTerms(reconcileTerms) == rejectEvent {
		return false
	}
	j.ServiceWait, j.ConsecutiveFailures, j.Due = true, 0, time.Time{}
	j.Serial++
	return true
}

// ReopenRights resumes a proposal that such a stop had closed. The practice is
// read first, so the same command is sent again only if it never arrived.
func (r CSVRevision) ReopenRights() (CSVRevision, bool) {
	if r.State == "CHANGES_REQUESTED" && r.MeaningTargets != nil && r.TargetHeld && len(r.Reasons) == 1 && orchestration.OwnerDenial(r.Reasons[0]) {
		r.TargetHeld, r.Reasons = false, nil
		r.Serial++
		return r, true
	}
	if r.DispatchOpen && (r.StoppedAt != CSVUncertain || r.Delivery != DeliveryUncertain || r.Dispatches < 1) {
		return r, false
	}
	if r.State != "HELD" || r.Reading == nil || !CanonicalUUID(r.CommandKey) || len(r.Reasons) != 1 || !RightsStop(r.Reasons[0]) ||
		r.StoppedAt != CSVUncertain && r.StoppedAt != CSVPrepared {
		return r, false
	}
	return r.reopened(), true
}

// RightsMoved reports a mandate that its owner refuses only because it was
// issued under the previous version (AnalysisMandateRegistry in Onboarding).
func RightsMoved(code string) bool {
	return code == "POLICY_EPOCH_CHANGED" || code == "POLICY_CHANGED" || code == "RIGHTS_CHANGED"
}

// OpenBatchStore finds the analysis that this person already has open on the file.
type OpenBatchStore interface {
	OpenTableAnalysis(context.Context, Scope, string, Profile, string) (string, error)
}

func (c Coordinator) openBatch(ctx context.Context, i orchestration.Identity, store BatchStore, sum string, requested Profile) (BatchStart, bool, error) {
	finder, ok := c.Store.(OpenBatchStore)
	if !ok || !manifest.RowModelV2Enabled() {
		return BatchStart{}, false, nil
	}
	scope := IdentityScope(i)
	id, err := finder.OpenTableAnalysis(ctx, scope, sum, requested, BatchAuthorityBinding(i))
	if err != nil || id == "" {
		return BatchStart{}, false, err
	}
	start, err := store.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		return BatchStart{}, false, err
	}
	if start.epochClosed(time.Now()) || !matchesBatchProfile(start.Profile, requested) || start.checkRowSelection(i.TenantID) != nil {
		return BatchStart{}, false, nil
	}
	start, err = c.SettleEpoch(ctx, i, start)
	start.Resumed = true
	return start, true, err
}
