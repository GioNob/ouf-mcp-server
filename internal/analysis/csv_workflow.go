package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Each transition is fenced under the draft lock. No lock spans a remote call.
type CSVStore interface {
	CSVSnapshot(context.Context, Scope, string, string) (TableDraft, []TableReviewItem, *CSVRevision, error)
	SaveCSV(context.Context, Scope, string, TableDraft, *CSVRevision, CSVRevision) error
}

// A legacy 422 left the attempt uncertain. Only the exact admission
// observation can close it without dispatch or a new recovery session.
func (r CSVRevision) heldProposal() bool {
	legacy := r.Reading == nil && r.StoppedAt == ""
	return r.State == "HELD" && (r.StoppedAt == CSVUncertain || legacy) &&
		r.Delivery == DeliveryUncertain && !r.EarlierUnknown && !r.DispatchOpen && r.Dispatches > 0 &&
		CanonicalUUID(r.CommandKey) && len(r.Reasons) == 1 && r.Reasons[0] != orchestration.AttemptBudgetCode
}

func (r CSVRevision) propertyRefusal() CSVRevision {
	r.refuse(ErrCSVPropertyRepeated.Error())
	r.StoppedAt, r.StoppedReasons = "", nil
	r.Serial++
	return r
}

func (r CSVRevision) HeldProposalClaim(s BatchStart) (key, hash string) {
	if !r.heldProposal() {
		return "", ""
	}
	args := r.proposal(s)
	if expected, err := mutationHash("PROPOSE", args); err != nil || expected != r.RequestHash {
		return "", ""
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return "", ""
	}
	hash, err = csvArgumentsHash(raw)
	if err != nil {
		return "", ""
	}
	key = r.CommandKey
	if r.Dispatches > 1 {
		key = "csv-propose:" + strconv.Itoa(r.Dispatches) + ":" + key
	}
	return key, hash
}

type CSVCommand struct {
	AnalysisID       string     `json:"analysisId"`
	Action           string     `json:"rowAction"`
	CommandKey       string     `json:"commandKey"`
	ExpectedRevision int64      `json:"expectedRevision"`
	Reading          CSVReading `json:"csvPlan"`
	// Intent of the command as it arrived, when OUF resumes it on a later
	// revision of the draft. The agent cannot set it.
	received string
}

// jsonb may reorder embedded node and transformation objects.
func (cmd CSVCommand) intentHash(pin CSVPin, live bool) string {
	if cmd.received != "" {
		return cmd.received
	}
	if pin.AccessPolicyRef == "" {
		cmd.Reading.Dataset = csvDataset
	}
	if !live {
		return Digest(cmd)
	}
	raw, _ := json.Marshal(cmd)
	return Digest(previewObject(raw))
}

func (r CSVRevision) chargedAttempts() int {
	return r.Attempts - r.AdmissionWaits
}

func (r CSVRevision) sessionAttempts() int {
	if n := len(r.Recoveries); n > 0 {
		return r.chargedAttempts() - r.Recoveries[n-1].PriorAttempts
	}
	return r.chargedAttempts()
}

func (r CSVRevision) Deadline(s BatchStart) time.Time {
	// Only the signed authority constrains execution. Slow retries retain
	// their original start and their original owner key.
	return time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)
}

// WatchUntil is the time given to one follow-up of a practice whose analysis
// is closed. Each new read gives it again: a load has no end of its own.
func (r CSVRevision) WatchUntil(s BatchStart, now time.Time) time.Time {
	if end := r.Deadline(s); now.Before(end) {
		return end
	}
	return now.Add(batchBudget)
}

func (r *CSVRevision) pause(now time.Time, decision orchestration.Decision) {
	switch {
	case decision.CSVWait() != orchestration.CSVFailure:
		r.pauseAfter(now, decision, 0)
	case !r.awaiting():
		r.climb(now, decision)
	case now.Before(r.ResendAt) && decision.Action() != orchestration.Stop:
		r.ServiceWait = r.ServiceWait || serviceFault(decision)
		r.look(now, decision)
	default:
		r.unanswered(now, decision)
	}
}

func (r *CSVRevision) climb(now time.Time, decision orchestration.Decision) {
	r.ConsecutiveFailures++
	r.pauseAfter(now, decision, r.ConsecutiveFailures)
}

// Consecutive failures select the delay. The cumulative clock survives restart.
func (r *CSVRevision) pauseAfter(now time.Time, decision orchestration.Decision, failures int) {
	kind := decision.CSVWait()
	if kind != orchestration.CSVFailure {
		failures = 0
		// Delivery checkpoints count pauses for CanAdvance, including a
		// return to PREPARED. The terms and catalog clocks have no delivery.
		if kind == orchestration.CSVAdmission && r.Delivery != "" {
			r.Attempts++
			r.AdmissionWaits++
		}
	} else {
		r.Attempts++
		r.ServiceWait = r.ServiceWait || serviceFault(decision)
	}
	deadline := r.Started.Add(batchBudget)
	if n := len(r.Recoveries); n > 0 {
		deadline = r.Recoveries[n-1].Deadline
	}
	if !r.ownWork() {
		deadline = time.Time{}
	}
	limit := MaxRetryAttempts
	if r.MeaningTargets != nil || r.RefreshedBy != "" {
		if r.TargetWaitSince.IsZero() {
			r.TargetWaitSince = now
		}
		r.TargetIncident = !now.Before(r.TargetWaitSince.Add(24 * time.Hour))
	}
	if r.ServiceWait && !r.Started.IsZero() {
		deadline = r.Started.Add(batchBudget)
	}
	if !r.TargetWaitSince.IsZero() {
		limit, deadline = 0, time.Time{}
	} else if r.hasV2Proposal() {
		// D-155 turns the old ceiling into an escalation threshold.
		// checkDeadline still enforces the active mandate.
		threshold := orchestration.AttemptEvent{Number: failures, Limit: MaxRetryAttempts, Deadline: r.Started.Add(batchBudget)}
		if r.VocabularyIncident.IsZero() && threshold.Slow(now) {
			r.VocabularyIncident = now
		}
		if failures > 0 && !r.VocabularyIncident.IsZero() {
			failures = MaxRetryAttempts
		}
		deadline = r.Started.Add(batchBudget)
	}
	delay := firstLook
	if failures > 0 {
		delay = batchBackoff(failures)
		if r.MeaningTargets != nil || r.RefreshedBy != "" {
			// Cap the local delay, before the schedule applies Retry-After.
			delay = min(delay, 15*time.Minute)
		}
	}
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now }, SavedDue: r.Due, Result: orchestration.Result{Decision: decision}, Backoff: delay, Number: r.sessionAttempts(), Limit: limit, Deadline: deadline})
	r.Due, r.WindowEnd = d.Due(), time.Time{}
	if d.Action() == orchestration.Stop {
		r.stop(d.Code())
	} else if decision.AdmissionWait() {
		r.WindowEnd = r.Due
	}
}

// observed schedules the next look at a load that is simply in progress. A successful
// reading is not a failed attempt: it consumes no retry and never climbs the failure ladder.
func (r *CSVRevision) observed(now time.Time, result orchestration.Result, deadline time.Time) {
	var body struct {
		Next struct {
			PollAfterSeconds int `json:"pollAfterSeconds"`
		} `json:"next"`
	}
	_ = json.Unmarshal(result.Body, &body)
	due := now.Add(time.Duration(min(max(body.Next.PollAfterSeconds, 30), 60)) * time.Second)
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now }, SavedDue: due, Result: result, Deadline: deadline, Timeout: PracticeTimeout})
	r.Due = d.Due()
	if d.Action() == orchestration.Stop {
		r.stop(d.Code())
	}
}

func (r *CSVRevision) checkDeadline(s BatchStart) {
	if r.Due.IsZero() {
		return
	}
	if s.Mandate.BoundView().ExpiresAtMs <= 0 {
		r.stop("ANALYSIS_MANDATE_UNAVAILABLE")
	}
}

// The delegated read may skip intermediate observations while chat is closed.
// These are owner states, never instructions to issue grants or run a lot.
var csvPublicationStates = []string{"APPROVED", "CANDIDATE_FROZEN", "RESERVED", "COMPATIBLE", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED", "VISIBLE"}
var csvBundle = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.:-]*:[A-Za-z0-9][A-Za-z0-9_.-]*:sha256:[0-9a-f]{64}$")
var csvType = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")

func (r CSVRevision) observing() bool {
	switch r.State {
	case "HELD":
		return len(r.Reasons) == 0
	case CSVPrepared, CSVUncertain, "VERIFYING", "PASS", "IN_REVIEW", "BLOCKED", "CHANGES_REQUESTED":
		return true
	}
	return slices.Contains(csvPublicationStates, r.State)
}

// changeable tells whether the card may still replace the revision: while it is
// checked, under review, or held before any approval (a duplicate, for one).
func (r CSVRevision) changeable() bool {
	switch r.State {
	case "VERIFYING", "IN_REVIEW", "PASS":
		return true
	}
	return r.State == "HELD" && r.observing() && r.LastPublication == ""
}

// Duplicate reports a practice held because its content is already published.
func (r CSVRevision) Duplicate() bool {
	return r.State == "HELD" && len(r.Reasons) == 0 && strings.TrimPrefix(r.ExecutionStop, "CSV_") == "DUPLICATE"
}

// Publishing covers the approved work that runs without the person.
func (r CSVRevision) Publishing() bool { return slices.Contains(csvPublicationStates, r.State) }

func (r CSVRevision) transition(next string) bool {
	if next == "CURRENT" {
		return r.changeable() && r.State != "VERIFYING"
	}
	from, to := slices.Index(csvPublicationStates, r.State), slices.Index(csvPublicationStates, next)
	if r.State == CSVPrepared {
		return next == CSVUncertain || next == CSVRefused
	}
	if r.State == CSVUncertain {
		return next == "VERIFYING" || next == CSVRefused || next == CSVPrepared
	}
	if next == CSVExecutionBlocked {
		return from >= 0 || r.State == "PASS" || r.State == "IN_REVIEW" || r.State == "HELD" && r.observing()
	}
	if r.State == "HELD" && r.observing() {
		// Before the approval the owner holds a checked practice without
		// moving it: the card, or the person, can still go on from there.
		if r.LastPublication == "" && slices.Contains([]string{"PASS", "IN_REVIEW", "CHANGES_REQUESTED", "REJECTED"}, next) {
			return true
		}
		return to >= 0 && to >= slices.Index(csvPublicationStates, r.LastPublication) || next == "REVOKED" || next == "CANCELLED" || next == "STALE"
	}
	if from >= 0 {
		return to > from || next == "REVOKED" || next == "CANCELLED" || next == "STALE" || next == "HELD"
	}
	if to >= 0 || next == "HELD" {
		return r.State == "PASS" || r.State == "IN_REVIEW"
	}
	if next == "STALE" {
		return r.observing()
	}

	switch r.State {
	case "CHANGES_REQUESTED":
		return next == "IN_REVIEW" && r.TargetStop != "" && r.TargetDispatches > 0 && !r.TargetHeld
	case "VERIFYING":
		return next == "PASS" || next == "BLOCKED"
	case "PASS", "BLOCKED", "IN_REVIEW":
		return next == "CHANGES_REQUESTED" || next == "IN_REVIEW" && r.State == "PASS" || next == "REJECTED" || next == "STALE" || next == "REVOKED" || next == "CANCELLED"
	}
	return false
}
func (r CSVRevision) proposal(s BatchStart) csvObject {
	args := csvObject{"practiceRef": s.CSV.Pin.PracticeRef, "analysisId": s.CSV.ModelID, "batchId": s.ID, "expectedVersion": r.OwnerVersion, "commandKey": r.CommandKey, "basis": r.Basis}
	if s.CSV.ReviewMeanings() != (r.MeaningOffers != nil) || !r.validOffers() {
		return nil
	}
	if r.MeaningOffers != nil {
		args["meaningOffers"] = r.MeaningOffers
	}
	// SaveCSV increments the discovery revision exactly once on preparation.
	// Never take this selector from the current practice or a later draft.
	if (s.CSV.Pin.public() || manifest.CodelistEnabled()) && hasReaderProofs(r.Basis) {
		if s.CSV.ReaderRevision != nil {
			if *s.CSV.ReaderRevision < 0 || *s.CSV.ReaderRevision > 2147483647 {
				return nil
			}
			args["expectedRevision"] = *s.CSV.ReaderRevision
			return args
		}
		draft := r.DraftRevision
		if r.ReaderDraft > 0 {
			draft = r.ReaderDraft
		}
		if draft < 1 || draft > 1<<31 {
			return nil
		}
		args["expectedRevision"] = draft - 1
	}
	return args
}
func hasReaderProofs(raw json.RawMessage) bool {
	var basis struct{ Evidence []struct{ ID, Ref string } }
	if json.Unmarshal(raw, &basis) != nil {
		return false
	}
	for _, e := range basis.Evidence {
		if e.ID == readerMarker && csvReaders[e.Ref] != nil {
			return true
		}
	}
	return false
}

const CSVAllRowsQuarantined = "CSV_ALL_ROWS_QUARANTINED"

func (r *CSVRevision) rememberReasons(practice, link string) {
	r.ReviewURL, r.ReasonsURL = "", ""
	if CSVReasonsLink(practice, link) {
		r.ReasonsURL, r.ReviewURL = link, link
	}
}

func (r *CSVRevision) refuse(code string) {
	r.State, r.Delivery, r.Reasons = CSVRefused, DeliveryRefused, []string{code}
	r.DispatchOpen = false
	r.Due = time.Time{}
	r.answered()
	if r.Correction != nil {
		r.Feedback = r.Correction.Feedback
		r.Recheck = r.Correction.Recheck
	}
}
func (r *CSVRevision) reconcile(s BatchStart, raw []byte) error {
	reply, err := ownerReceipt(raw, r.RequestHash)
	if c := reply.continuation; c != nil {
		p := s.CSV.Pin
		if !c.For(p.SourceID, p.PracticeRef, p.ProfileHash) || c.Version < r.OwnerVersion || c.Terminal {
			return ErrConflict
		}
		if err == ErrUnavailable {
			if c.Revision != r.Revision-1 || c.Version != r.OwnerVersion {
				return ErrConflict
			}
			r.Continuation = c
		}
	}
	if errors.Is(err, ErrConflict) && reply.Status == "REJECTED" && r.transition(CSVRefused) {
		if reply.continuation != nil {
			if reply.Code == CSVAllRowsQuarantined {
				return r.quarantine(s.CSV, reply.Code, raw)
			}
			if err := r.refusalContinuation(s.CSV.Pin, raw); err != nil {
				return err
			}
		}
		if r.HasProposals() && reply.Code != CSVAllRowsQuarantined && reply.Code != TableAssessBindingStale {
			reply.Code = ErrCSVVocabulary.Error()
		}
		r.refuse(reply.Code)
		return nil
	}
	if err != nil {
		return err
	}
	return r.accept(s, reply)
}
func (r *CSVRevision) accept(s BatchStart, reply reconcileReply) error {
	if c := reply.continuation; c != nil {
		p := s.CSV.Pin
		if !c.For(p.SourceID, p.PracticeRef, p.ProfileHash) || !c.IsPracticeRead(c.Next) || c.Revision != r.Revision || c.BasisHash != r.BasisHash || c.Terminal {
			return ErrConflict
		}
	}
	if r.HasProposals() {
		reply.State = codelistPhase(reply.State)
	}
	if reply.State != "VERIFYING" && reply.State != "VERIFIED" && reply.State != "PASS" && reply.State != "BLOCKED" {
		return ErrConflict
	}
	if !r.transition("VERIFYING") || reply.PracticeRef != s.CSV.Pin.PracticeRef || reply.Version <= r.OwnerVersion {
		return ErrConflict
	}
	r.Continuation = reply.continuation
	r.State, r.Delivery, r.OwnerVersion = "VERIFYING", CSVReceived, reply.Version
	r.answered()
	r.Correction = nil
	r.DispatchOpen = false
	return nil
}
func (c Coordinator) csvAuthority(ctx context.Context, i orchestration.Identity, s BatchStart) error {
	if err := c.csvLocalAuthority(ctx, i, s); err != nil {
		return err
	}
	return VerifyTableMandate(ctx, s)
}

// CSVObserve reads the practice of a sent proposal under the permissions of
// now. The closed analysis cannot advance, so nothing is saved or sent.
func (c Coordinator) CSVObserve(ctx context.Context, i orchestration.Identity, s BatchStart, r CSVRevision) (CSVRevision, error) {
	sum, err := c.Manifest.Checksum()
	if err != nil {
		return r, err
	}
	epoch, err := c.Epoch(ctx, i, s.Profile.UnitRef)
	if err != nil {
		return r, err
	}
	p := s.CSV.Pin
	result, err := c.csvPracticeRead(ctx, i, sum, epoch, p, s.CSV.ReviewMeanings())
	if err != nil {
		return r, err
	}
	var reply struct {
		AccessRevision, MeaningChange, MeaningRefresh, MeaningReview, MeaningTargets json.RawMessage
		ReviewRenewal                                                                json.RawMessage
		ChallengeID                                                                  string
		SourceID, OnboardingVersionID, ProfileHash, BasisHash, State                 string
		Version, LockVersion, Revision                                               int64
		ChallengeRenewable, HumanReviewPending                                       bool
		ReviewURL, PublicationRef, CanonicalType                                     string
		Message                                                                      string
		ExpiresAt                                                                    time.Time
		Next                                                                         json.RawMessage
	}
	if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &reply) != nil || reply.LockVersion != reply.Version || reply.ProfileHash != p.ProfileHash || reply.SourceID != p.SourceID || reply.OnboardingVersionID != p.PracticeRef || reply.Version < r.OwnerVersion || !rowOwnerNext(reply.Next) ||
		reply.State == "VISIBLE" && !CSVPublication(reply.PublicationRef, reply.CanonicalType) {
		return r, ErrProfile
	}
	if p.public() {
		reply.Message = ""
		step := previewObject(reply.Next)
		delete(step, "userMessage")
		reply.Next, _ = json.Marshal(step)
	}
	if !r.practiceOutcomes(p, result.Body) {
		return r, ErrProfile
	}
	if reply.MeaningRefresh != nil && !s.CSV.ReviewMeanings() {
		return r, ErrProfile
	}
	if s.CSV.ReviewMeanings() {
		if r.MeaningOffers == nil {
			return r, ErrProfile
		}
		if !r.endedUntold(reply.State, reply.AccessRevision, reply.MeaningChange, reply.MeaningRefresh, reply.MeaningReview) {
			err = r.matchReview(p, reply.AccessRevision, reply.MeaningChange, reply.MeaningRefresh, reply.MeaningReview, reply.Revision, reply.Version, reply.BasisHash)
		}
		if err != nil {
			return r, err
		}
	}
	if err := r.readTargets(reply.MeaningTargets, reply.State, reply.Version); err != nil {
		return r, err
	}
	if r.HasProposals() {
		if reply.Revision != r.Revision || reply.BasisHash != r.BasisHash || r.ValidateSummaries(s.CSV) != nil {
			return r, ErrProfile
		}
		reply.State = codelistPhase(reply.State)
	}
	blocked := r.State == CSVExecutionBlocked || r.transition(CSVExecutionBlocked)
	r.Due, r.Reasons, r.Feedback, r.Recheck, r.Nodes = time.Time{}, nil, nil, nil, nil
	if r.Delivery != CSVReceived && reply.Revision < r.Revision {
		r.State = CSVUncertain
		return r, nil
	}
	r.State, r.OwnerVersion, r.ChallengeRenewable = reply.State, reply.Version, reply.ChallengeRenewable
	r.PublicationRef, r.CanonicalType, r.ReviewURL = reply.PublicationRef, reply.CanonicalType, ""
	if err := r.continuation(p, result.Body); err != nil {
		return r, err
	}
	r.VersionCounts = versionCounts(result.Body, p)
	r.Outcome = nil
	if r.State == "VISIBLE" {
		if !p.public() {
			r.Outcome = csvOutcome(result.Body).withHeader(s.CSV.snapshot().Projection.Header)
		}
	}
	if reply.Revision != r.Revision || r.HasProposals() && reply.BasisHash != r.BasisHash {
		r.CodelistSummaries, r.UnrecognizedColumns = nil, nil
		r.Basis = nil // The card opened other columns after the saved read.
	}
	if reply.State == "BLOCKED" && blocked {
		r.State = CSVExecutionBlocked
	}
	r.DuplicateLink = duplicatePage(result.Body)
	switch r.State {
	case CSVExecutionBlocked:
		r.ExecutionStop = csvExecutionReason(reply.Next, reply.Message)
		if r.ExecutionStop == CSVAllRowsQuarantined {
			if !p.public() {
				r.Outcome = csvOutcome(result.Body).withHeader(nil)
			}
			r.rememberReasons(p.PracticeRef, reply.ReviewURL)
		}
	case "HELD":
		r.observeHold(reply.Next, reply.Message)
	}
	if c := r.Continuation; c != nil && c.ReviewURL != "" {
		r.ReviewURL, r.ReviewEnd = c.ReviewURL, reply.ExpiresAt
	} else if reply.State == "IN_REVIEW" && reply.HumanReviewPending {
		if !p.public() {
			r.ReviewRows = csvReviewRows(result.Body)
		}
		if r.TargetRequest != "" {
			if err := r.reviewReplacement(reply.ReviewRenewal, reply.ChallengeID, reply.ReviewURL, reply.Version); err != nil {
				return r, err
			}
		}
		r.ReviewURL, r.ReviewEnd = reply.ReviewURL, reply.ExpiresAt
	}
	return r, nil
}

// Watchable tells whether the practice goes on, or ends, without a command
// from the closed analysis.
func (r CSVRevision) Watchable() bool {
	switch r.State {
	case "VERIFYING", "HELD", CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED", "CURRENT":
		return true
	case "IN_REVIEW":
		return !r.ChallengeRenewable
	}
	return r.Publishing()
}

func (c Coordinator) csvLocalAuthority(ctx context.Context, i orchestration.Identity, s BatchStart) error {
	if s.CSV == nil || !FileUnitBatchEnabled() || s.Authority != BatchAuthorityBinding(i) || s.checkRowSelection(i.TenantID) != nil || s.Mandate.tableVersion() != 1 {
		return ErrScope
	}
	if s.Mandate.State != "ACTIVE" || time.Now().UnixMilli() >= s.Mandate.BoundView().ExpiresAtMs {
		return orchestration.ErrUnauthorized
	}
	err := c.steadyEpoch(ctx, i, s)
	if orchestration.ExchangeTransient(0, err) {
		return attemptFailure(mandateDecision(err), err) // The chat waits by itself.
	}
	return err
}
func (c Coordinator) checkCSV(ctx context.Context, i orchestration.Identity, s BatchStart, sum string) error {
	if err := c.csvAuthority(ctx, i, s); err != nil {
		return err
	}
	pin, err := c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
	if err != nil {
		return err
	}
	if !sameCSVPin(pin, s.CSV.Pin) {
		if liveCSV(s.CSV) && s.CSVSuccessor(pin) {
			return ErrTableAssessBindingStale
		}
		return ErrEpochChanged
	}
	return nil
}

func sameCSVPin(pin, previous CSVPin) bool {
	a, _ := json.Marshal(pin)
	b, _ := json.Marshal(previous)
	x, e := rowHash(previewObject(a))
	y, f := rowHash(previewObject(b))
	return e == nil && f == nil && x == y
}

// A release change is only actionable after the bound owner reports STALE.
// No other part of the frozen file selection may change.
func (s BatchStart) CSVSuccessor(pin CSVPin) bool {
	if s.CSV == nil {
		return false
	}
	next := *s.CSV
	old := next.Pin
	next.Pin = pin
	if pin.Version <= old.Version || next.Validate(old.Tenant, s.Profile) != nil {
		return false
	}
	old.Version, old.Catalog, old.Generation = pin.Version, pin.Catalog, pin.Generation
	return sameCSVPin(pin, old)
}

// ReferenceUUID also excludes the nil UUID from reference selectors and results.
func ReferenceUUID(id string) bool { return liveID(id) }

// A summary belongs to this read only. Never checkpoint the URL or the notice.
type CSVSummary struct {
	ReferenceReview bool `json:",omitempty"`
	VersionCounts   *CSVVersionCounts
	CSVVisibility
	Linked  bool
	RetryAt time.Time
	Passing bool // The page was not read because a service did not answer.
	// Numbered tells that the list has no code and OUF numbers its rows.
	Numbered bool
	Outcome  *CSVOutcome
}

func (c Coordinator) CSVPublishedSummary(ctx context.Context, i orchestration.Identity, practice, source, publication, canonical string) CSVSummary {
	s, r, err := c.csvLoaded(ctx, i, practice, source, publication, canonical)
	if err != nil {
		if practice != "" { // A search without a practice has no link to lose.
			linkLost(ctx, "PRACTICE_"+SafeError(err))
		}
		var out CSVSummary
		out.readFailure(err)
		return out
	}
	return c.csvSummary(ctx, i, s, r)
}

// linkLost leaves one line, without values, for every answer that tells the
// loaded data and not the page to manage them.
func linkLost(ctx context.Context, cause string) {
	slog.WarnContext(ctx, "CSV_PUBLISHED_LINK_LOST", "cause", cause)
}

// csvSummary reads the known fields of the owner and ignores the others: a new
// field of Onboarding must not hide the number and the link.
func (c Coordinator) csvSummary(ctx context.Context, i orchestration.Identity, s BatchStart, r CSVRevision) CSVSummary {
	out := CSVSummary{Outcome: r.Outcome.withHeader(s.CSV.snapshot().Projection.Header), Numbered: r.numbered()}
	if r.VersionCounts.For(s.CSV.Destination) {
		out.VersionCounts = r.VersionCounts
	}
	lost := func(cause string) CSVSummary {
		linkLost(ctx, cause)
		return out
	}
	sum, err := c.Manifest.Checksum()
	if err != nil {
		return lost("MANIFEST_CHECKSUM")
	}
	epoch, err := c.Epoch(ctx, i, s.Profile.UnitRef)
	if err != nil {
		out.readFailure(err)
		return lost("AUTHORIZATION_" + SafeError(err))
	}
	result, err := c.csvRowRead(ctx, i, sum, epoch, s)
	if err != nil {
		out.readFailure(err)
		return lost("READ_" + SafeError(err))
	}
	if result.Replay {
		out.Passing = true // The key is new at every read: only a race gives this.
		return lost("READ_REPLAYED")
	}
	var reply struct {
		AnalysisID, PracticeRef, State, PublicationRef, CanonicalType string
		Version                                                       int64
		Next                                                          json.RawMessage
	}
	practice := s.CSV.Pin.PracticeRef
	fields := previewObject(result.Body)
	switch {
	case !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &reply) != nil || !rowOwnerNext(reply.Next):
		out.Passing = true
		return lost("ANSWER_SHAPE")
	case reply.AnalysisID != s.ID || reply.PracticeRef != practice:
		return lost("ANSWER_OF_ANOTHER_PRACTICE")
	case reply.State != "PASS":
		// ROW_MODEL keeps the verification state; Onboarding adds the link only once the publication is visible.
		return lost("ANSWER_STATE")
	case reply.Version < r.OwnerVersion:
		return lost("ANSWER_VERSION")
	case reply.PublicationRef != "" && reply.PublicationRef != r.PublicationRef || reply.CanonicalType != "" && reply.CanonicalType != r.CanonicalType:
		return lost("ANSWER_OF_ANOTHER_PUBLICATION")
	}
	v, ok := r.visibility(fields, practice)
	if _, present := fields["publicColumns"]; !ok && present {
		// The number informs the person and binds nothing. Without it the page
		// is checked exactly as in a direct read of the practice.
		slog.WarnContext(ctx, "CSV_PUBLIC_COLUMNS_IGNORED", "loaded", r.loadedColumns())
		delete(fields, "publicColumns")
		v, ok = r.visibility(fields, practice)
	}
	if !ok {
		return lost("LINK_NOT_VALID")
	}
	if v.Link == "" && v.VisibilityURL == "" && v.OpenData == nil {
		linkLost(ctx, "OWNER_LINK_ABSENT")
	}
	if reply.Version != r.OwnerVersion && manifest.CSVPublicLinksEnabled() && v.VisibilityURL == "" {
		return lost("LINK_OF_ANOTHER_VERSION")
	}
	// A visible publication, a link count and an open citation say nothing
	// about a HUMAN decision. Only the current owner read can request one.
	out.ReferenceReview = manifest.ReferencesEnabled() && reply.Version == r.OwnerVersion && fields["referenceReviewPending"] == true
	out.CSVVisibility, out.Linked = v, reply.Version == r.OwnerVersion && manifest.CSVPublicLinksEnabled() && r.HasLinked()
	if counts := versionCounts(result.Body, s.CSV.Pin); counts.For(s.CSV.Destination) && reply.PublicationRef == r.PublicationRef {
		out.VersionCounts = counts
	}
	return out
}

func (c Coordinator) csvRowRead(ctx context.Context, i orchestration.Identity, sum, epoch string, s BatchStart) (orchestration.Result, error) {
	return c.csvCall(ctx, i, sum, epoch, csvRead, orchestration.RowRead, csvObject{"batchId": s.ID, "analysisId": s.CSV.ModelID, "practiceRef": s.CSV.Pin.PracticeRef, "unitProfileRef": s.Profile.unitProfileRef(), "view": "ROW_MODEL", "contract": rowV2}, s.CSV.Pin)
}

// CSVPracticeAnalysis finds the analysis that this person used for a practice.
func (c Coordinator) CSVPracticeAnalysis(ctx context.Context, i orchestration.Identity, practice, source, profile string) (string, bool, error) {
	store, sent := c.Store.(interface {
		CSVAnalysis(context.Context, Scope, string, string) (string, error)
	})
	drafts, open := c.Store.(interface {
		CSVProposalDraft(context.Context, Scope, string, string, string) (string, bool, error)
	})
	if !sent && !open {
		return "", false, ErrScope
	}
	// The analysis that sent the proposal wins over other drafts of the same practice.
	if sent {
		id, err := store.CSVAnalysis(ctx, IdentityScope(i), practice, source)
		passing, _ := orchestration.StoreFault(err)
		if passing || !open || err == nil && id != "" {
			return id, true, err
		}
	}
	return drafts.CSVProposalDraft(ctx, IdentityScope(i), practice, source, profile)
}

// csvSaved finds the practice that this person sent.
func (c Coordinator) csvSaved(ctx context.Context, i orchestration.Identity, practice, source string) (s BatchStart, r CSVRevision, err error) {
	store, ok := c.Store.(interface {
		BatchStore
		CSVAnalysis(context.Context, Scope, string, string) (string, error)
		CSVHead(context.Context, Scope, string) (*CSVRevision, error)
	})
	if !ok {
		return s, r, ErrScope
	}
	scope := IdentityScope(i)
	id, err := store.CSVAnalysis(ctx, scope, practice, source)
	if err != nil {
		return s, r, err
	}
	sum, err := c.Manifest.Checksum()
	if err != nil {
		return s, r, err
	}
	s, err = store.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		return s, r, err
	}
	head, err := store.CSVHead(ctx, scope, id)
	if err != nil {
		return s, r, err
	}
	if s.CSV == nil || s.CSV.Pin.PracticeRef != practice || s.CSV.Pin.SourceID != source || head == nil || !head.Sent() {
		return s, r, ErrScope
	}
	return s, *head, nil
}

// csvLoaded proves that the practice of this publication is VISIBLE. The saved
// state is enough while the permissions are the same. Nothing is saved.
func (c Coordinator) csvLoaded(ctx context.Context, i orchestration.Identity, practice, source, publication, canonical string) (BatchStart, CSVRevision, error) {
	s, r, err := c.csvSaved(ctx, i, practice, source)
	if err != nil {
		return s, r, err
	}
	if r.State != "VISIBLE" || c.CheckEpoch(ctx, i, s.Epoch, s.Profile.UnitRef) != nil {
		if r, err = c.CSVObserve(ctx, i, s, r); err != nil {
			return s, r, err
		}
	}
	if r.State != "VISIBLE" || r.PublicationRef != publication || r.CanonicalType != canonical {
		return s, r, ErrScope
	}
	return s, r, nil
}

// The proposal bounds the number of loaded columns, never their visibility.
// It is unknown when the card opened other columns after the saved read.
func (r CSVRevision) loadedColumns() int {
	var basis struct {
		Plan struct{ Leaves []struct{ Action string } }
	}
	// A checkpoint without a proposal reads back as null, which is valid JSON.
	if json.Unmarshal(r.Basis, &basis) != nil || len(basis.Plan.Leaves) == 0 {
		return -1
	}
	n := 0
	for _, l := range basis.Plan.Leaves {
		switch l.Action {
		case "INCLUDE":
			n++
		case "EXCLUDE":
		default:
			return -1
		}
	}
	return n
}

// Limit new admissions per pass. The last call retains its full timeout.
const csvPassTime = 4 * time.Second

// CSVAdvance repeats the saved steps that need nobody, so that the pace of
// the chat does not set the pace of the verification. Every step is saved.
func (c Coordinator) CSVAdvance(ctx context.Context, i orchestration.Identity, s BatchStart) (CSVRevision, error) {
	ctx = context.WithValue(ctx, targetObservationKey{}, true)
	end := time.Now().Add(csvPassTime)
	rev, err := c.CSVStep(ctx, i, s, nil)
	if err != nil {
		return rev, heldOperation{"source.analysis.read/ROW_MODEL", err}
	}
	for rev.Terms != nil && rev.State == "CSV_TERMS" && rev.Due.IsZero() && rev.Terms.continues() && time.Now().Before(end) && ctx.Err() == nil {
		next, e := c.CSVStep(ctx, i, s, nil)
		if e != nil {
			// The saved progress stands. The next read reports the cause.
			break
		}
		rev = next
	}
	return rev, err
}

// A draft edit, a terms checkpoint and an owner checkpoint have independent
// fences. Only a change to one of them can make the same resolved plan progress.
type csvProposalVersion struct {
	draft, terms, revision, serial int64
}

func proposalVersion(d TableDraft, prev *CSVRevision) csvProposalVersion {
	v := csvProposalVersion{draft: d.Revision}
	if d.Terms != nil {
		v.terms = d.Terms.Serial
	}
	if prev != nil {
		v.revision, v.serial = prev.Revision, prev.Serial
	}
	return v
}

var ErrCSVReviewKey = errors.New("CSV review key differs")
var ErrCSVReviewChanged = errors.New("CSV review no longer offered")
var ErrCSVReviewStructure = errors.New("CSV review plan differs")

// Resolve before any key search or mutation. Only a pending, versioned
// field correction with no new options may consume this decision.
func (d TableDraft) reviewCommand(cmd CSVCommand, items []TableReviewItem, prev *CSVRevision) (CSVCommand, bool, error) {
	closed := cmd.Action == manifest.CSVContinueReview
	r := cmd.Reading
	legacy := cmd.Action == "PROPOSE" && r.Grain != csvCitedGrain && r.Answer != csvReviewAnswer && len(r.Key) > 0
	if !closed && !legacy {
		return cmd, false, nil
	}
	if closed && Digest(r) != Digest(CSVReading{}) {
		return cmd, false, ErrInvalid
	}
	// The durable receipt identifies the decision even after its offer has
	// disappeared. Keep the ordered key for legacy requests, never their prose.
	receipt := cmd
	receipt.Action = manifest.CSVContinueReview
	receipt.Reading.Grain, receipt.Reading.Reason, receipt.Reading.Answer = "", "", ""
	hash := receipt.intentHash(d.Start.CSV.Pin, true)
	if j := d.Terms; j != nil && j.Command.CommandKey == cmd.CommandKey && j.Intent == hash ||
		prev != nil && prev.CommandKey == cmd.CommandKey && prev.Intent == hash {
		cmd.Action, cmd.received = "PROPOSE", hash
		return cmd, true, nil
	}
	if prev != nil && prev.State == "CHANGES_REQUESTED" && d.Terms == nil {
		correction := d.WithCSVReviewCorrection(items, *prev)
		if p := correction.CSVPlan; p != nil && len(correction.CSVReviewColumns) > 0 && correction.ReviewScope != nil && !correction.ReviewScope.grain {
			if cmd.ExpectedRevision != d.Revision {
				return cmd, false, errors.Join(ErrConflict, ErrCSVReviewChanged)
			}
			if legacy {
				if !slices.Equal(p.Key, r.Key) {
					return cmd, false, errors.Join(ErrConflict, ErrCSVReviewKey)
				}
				saved := *p
				saved.Grain, saved.Reason, saved.Answer = "", "", ""
				// Older clients may send just the key, or the full saved shape.
				if Digest(receipt.Reading) != Digest(CSVReading{Key: p.Key}) && Digest(receipt.Reading) != Digest(saved) {
					return cmd, false, errors.Join(ErrConflict, ErrCSVReviewStructure)
				}
			}
			cmd.Action, cmd.Reading, cmd.received = "PROPOSE", *p, hash
			return cmd, true, nil
		}
	}
	if closed {
		return cmd, false, errors.Join(ErrConflict, ErrCSVReviewChanged)
	}
	return cmd, false, nil
}

var ErrCSVProposalUnchanged = errors.New("CSV proposal checkpoint unchanged")

func (c Coordinator) CSVStep(ctx context.Context, i orchestration.Identity, s BatchStart, cmd *CSVCommand) (result CSVRevision, stepErr error) {
	var zero CSVRevision
	store, ok := c.Store.(CSVStore)
	if !ok || s.CSV == nil {
		return zero, ErrScope
	}
	sum, err := c.Manifest.Checksum()
	if err != nil {
		return zero, err
	}
	scope := IdentityScope(i)
	d, items, prev, err := store.CSVSnapshot(ctx, scope, s.ID, sum)
	if err != nil {
		return zero, err
	}
	waiting := cmd.waiting() // The plan in our hands, whatever the draft has now.
	defer func() { c.settleCSVPlan(ctx, scope, sum, waiting, result, stepErr) }()
	for n := range items {
		items[n].Disposition = items[n].Disposition.CSVDisposition()
	}
	defer func() {
		// Include early plan diagnostics as well as paged catalog choices.
		// Scope is a projection of this snapshot, never a saved grant.
		if prev != nil {
			var key *CSVKeyPropertyError
			if errors.As(stepErr, &key) {
				key.ReviewScope = prev.TableScope()
			} else if result.Terms != nil && !result.Terms.Active() {
				result.Terms.ReviewScope = prev.TableScope()
			}
		}
		if stepErr == nil && result.Terms != nil {
			result.Terms.filterCatalog(result.Terms.withLinked(items), result.Terms.ReviewScope)
			result.Terms.Repeated = result.Terms.repeatedColumns(items)
			result.Terms.countColumns(items)
			result.Terms.enqueue(ctx, i, s.ID)
		}
	}()
	if d.Start.CSV == nil || d.Start.CSV.ModelID != s.CSV.ModelID || !s.CurrentCatalog(d.CatalogHash) {
		return zero, ErrProfile
	}
	if s.CSV.ReviewMeanings() != d.Start.CSV.ReviewMeanings() || !sameCSVPin(s.CSV.Pin, d.Start.CSV.Pin) {
		return zero, ErrEpochChanged
	}
	if wake, ok := ctx.Value(targetWorkerKey{}).(CSVTargetWake); ok && (prev == nil || prev.Serial != wake.Serial || prev.Revision != wake.Revision || prev.wakeRequest() != wake.RequestID || d.Start.CSV.Pin.PracticeRef != wake.PracticeRef || s.Mandate.Key() != d.Start.Mandate.Key()) {
		return zero, ErrConflict
	}
	s = d.Start
	if err = c.csvLocalAuthority(ctx, i, s); err != nil {
		return zero, err
	}
	defer func() {
		if stepErr == nil && (result.followCard() || result.State == CSVTargetWait) && ctx.Value(targetWorkerKey{}) == nil {
			if q := csvQueue(ctx); q != nil {
				q.observe(s.ID, i, batchCallTime)
			}
		}
	}()
	if prev != nil && prev.MeaningTargets != nil {
		if cmd != nil {
			return zero, ErrConflict
		}
		// Local identity and mandate expiry were checked above. A saved
		// wait alone grants no access to the owner's card or counts.
		if time.Now().Before(prev.Due) {
			return CSVRevision{State: CSVTargetWait, Due: prev.Due}, nil
		}
		if err := VerifyTableMandate(ctx, s); err != nil {
			decision := mandateDecision(err)
			if decision.Action() != orchestration.Wait || prev.TargetHeld {
				return zero, err
			}
			next := *prev
			next.pause(time.Now().UTC(), decision)
			next.Serial++
			if err = store.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
				return zero, err
			}
			return CSVRevision{State: CSVTargetWait, Due: next.Due}, nil
		}
	}
	if prev != nil && (prev.MeaningTargets != nil || prev.RefreshedBy != "" && (prev.State == CSVPrepared || prev.State == CSVUncertain) && ctx.Value(targetWorkerKey{}) == nil) {
		if cmd != nil {
			return zero, ErrConflict
		}
		return *prev, nil
	}
	if prev != nil && prev.Closed() {
		if cmd != nil {
			return zero, ErrConflict
		}
		// Of everything closed, only a publication can still change: a person can withdraw it.
		// The checkpoint stays. A failed read says nothing new.
		if prev.State == "VISIBLE" {
			if now, err := c.CSVObserve(ctx, i, s, *prev); err == nil && withdrawalAfterVisible(prev.Continuation, now.Continuation) {
				return now, nil
			}
		}
		return *prev, nil
	}
	if prev != nil && prev.waitingRows() {
		if cmd != nil {
			return zero, ErrConflict
		}
		return c.repeatCSV(ctx, i, sum, d, *prev)
	}
	// Another plan has left the page, once its terms are in progress.
	if prev != nil && prev.State == CSVRefused && (prev.KeyAgain || prev.identicalQuestion() && d.Terms == nil) {
		if cmd == nil {
			return c.repeatCSV(ctx, i, sum, d, *prev)
		}
		if prev.KeyAgain && cmd.CommandKey != prev.CommandKey {
			return zero, ErrConflict
		}
	}
	if prev != nil && prev.KeyReturn != nil && prev.KeyBinding != prev.returnBinding() {
		// Historical cards extracted from prose cannot be shown.
		prior := *prev
		prior.KeyReturn = nil
		prev = &prior
	}
	var intent string
	var arrived CSVCommand
	var continued bool
	if cmd != nil {
		if p := d.RowClass.Pipeline; cmd.received == "" && p != nil && p.Plan != nil && p.Plan.Revision == d.Revision && p.Plan.Command.CommandKey == cmd.CommandKey {
			// The same command twice: its key is still being searched.
			if p.Plan.Received != cmd.intentHash(s.CSV.Pin, true) {
				return zero, ErrKeyReuse
			}
			return zero, ErrCSVKeySearch
		}
		if d.RowClass.Pipeline.planPending(items) && !d.replacesKeySearch(items, cmd) {
			return zero, ErrConflict
		}
		arrived = *cmd
		if liveCSV(s.CSV) && s.CSV.ReviewMeanings() && cmd.received == "" {
			resolved, ok, e := d.reviewCommand(*cmd, items, prev)
			if e != nil {
				return zero, e
			}
			cmd, continued = &resolved, ok
		}
		if cmd.Action != "PROPOSE" && !(cmd.Action == manifest.CSVProposeLocal && s.CSV.allowsLocal()) || cmd.AnalysisID != s.ID || !CanonicalUUID(cmd.CommandKey) {
			return zero, ErrInvalid
		}
		if liveCSV(s.CSV) {
			resolved := *cmd
			if resolved.Reading, err = d.citedPlan(cmd.Reading, items, prev); err != nil {
				return zero, err
			}
			cmd = &resolved
		}
		if cmd.Reading.Dataset != "" {
			return zero, ErrInvalid
		}
		// A stale citation or revision needs a fresh offer. For a current,
		// resolved command, check a lost race after the transaction closes.
		// Never publish a failed save as progress or retry the mutation here.
		if cmd.ExpectedRevision == d.Revision && (prev == nil || prev.CommandKey != cmd.CommandKey) {
			before := proposalVersion(d, prev)
			defer func() {
				// Once prepared, delivery and reconciliation own the outcome.
				if d.Revision != before.draft || result.State != "" {
					return
				}
				if !errors.Is(stepErr, ErrConflict) && !errors.Is(stepErr, ErrExpired) && !errors.Is(stepErr, ErrCursor) {
					return
				}
				if orchestration.DecisionFromError(stepErr).Action() == orchestration.Wait {
					return
				}
				head, _, latest, err := store.CSVSnapshot(ctx, scope, s.ID, sum)
				if err != nil {
					stepErr = err
				} else if before == proposalVersion(head, latest) {
					stepErr = errors.Join(stepErr, ErrCSVProposalUnchanged)
				}
			}()
		}
		intent = cmd.intentHash(s.CSV.Pin, liveCSV(s.CSV))
		if prev != nil {
			if liveCSV(s.CSV) {
				for _, session := range prev.Recoveries {
					if session.DecisionRef == cmd.CommandKey {
						if session.Intent != intent {
							return zero, ErrKeyReuse
						}
						return *prev, nil
					}
				}
				if key := prev.RecoveryKey(); key != "" && cmd.CommandKey == key {
					return c.resumeCSV(ctx, i, sum, d, *prev, *cmd)
				}
			}
			if err = prev.Admit(cmd.CommandKey, intent); err != nil {
				return zero, err
			}
			if prev.identicalQuestion() && cmd.CommandKey != prev.CommandKey && prev.keyUnanswered(*cmd) {
				return zero, ErrConflict // Only the page answers for the same plan.
			}
			// A resumed plan had its answers when it arrived, on that draft.
			if d.Terms == nil && cmd.received == "" && prev.keyUnanswered(*cmd) {
				out := *prev
				out.KeyOffer = out.keyOffer(d, items)
				out.AskNext(out.KeyOffer, *cmd)
				return out, nil
			}
		}
	}
	if prev != nil {
		gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, Clock: time.Now, SavedDue: prev.Due, PriorUnknown: prev.State == CSVUncertain})
		if gate.Action() == orchestration.Wait {
			return *prev, nil
		}
	}
	if liveCSV(s.CSV) && (d.Terms != nil || cmd != nil && (prev == nil || prev.CommandKey != cmd.CommandKey)) {
		j := d.Terms
		if j != nil && cmd != nil {
			previous := j.PriorIntents[cmd.CommandKey]
			if cmd.CommandKey == j.Command.CommandKey {
				previous = j.Intent
			}
			if previous != "" {
				if previous != intent {
					return zero, ErrKeyReuse
				}
				if j.transitionTerms(replayTerms) == returnProgress {
					return j.progress(d), nil
				}
			}
			for _, session := range j.Recoveries {
				if session.DecisionRef == cmd.CommandKey {
					if intent != session.Intent {
						return zero, ErrKeyReuse
					}
					return j.progress(d), nil
				}
			}
			if j.RecoveryKey() != "" {
				return c.resumeCSVTerms(ctx, i, sum, d, *cmd)
			}
			event := changeColumn
			if cmd.ExpectedRevision == j.Command.ExpectedRevision {
				event = changePlan
				prior := j.Command
				prior.CommandKey = cmd.CommandKey
				if prior.intentHash(s.CSV.Pin, true) == intent && j.Reason != "CSV_TERMS_EXPIRED" {
					if j.SearchExhausted() {
						return j.progress(d), nil
					}
					return zero, ErrConflict
				}
			} else if j.RowClass != d.RowClass.ClassRef {
				event = changeClass
			}
			if j.transitionTerms(event) != recollect {
				return zero, ErrKeyReuse
			}
		}
		if j == nil || cmd != nil {
			if cmd == nil || cmd.ExpectedRevision != d.Revision || d.Phase != "DRAFT" || d.AdoptionPending || d.Reason != "" {
				return zero, ErrConflict
			}
			if err = cmd.numbersFault(); err != nil {
				return zero, err
			}
			key := cmd.confirmation(prev, d)
			wait := csvKeyPlan{Command: *cmd, Received: arrived.intentHash(s.CSV.Pin, true), Intent: intent}
			if replaced, err := c.replaceKeyPlan(ctx, scope, sum, &d, wait, key); err != nil {
				return zero, err
			} else if replaced != nil {
				waiting = replaced
			} else if err = c.keepConfirmedKey(ctx, scope, sum, &d, key); err != nil {
				return zero, err
			}
			if err = d.numberRows(items, cmd.Reading, prev); err != nil {
				return zero, err
			}
			// Freeze the local key confirmed on this revision. Intent keeps
			// the submitted command for replay.
			resolved := *cmd
			resolved.ExpectedRevision = d.Revision
			if cmd.Action == manifest.CSVProposeLocal {
				var changed bool
				if resolved.Reading, changed = cmd.Reading.withLocalKeys(s.CSV, items); !changed {
					return zero, ErrLocalKeyInvalid
				}
			}
			if s.CSV.ReviewMeanings() {
				plan, e := d.prepareMeanings(items, resolved.Reading, prev, true)
				var key *CSVKeyPropertyError
				if errors.As(e, &key) {
					if wait := c.searchKey(ctx, scope, sum, d, items, plan, prev, wait); wait != nil {
						return zero, wait
					}
				}
				if e != nil {
					return zero, e
				}
				if len(plan.emptyCorrections(items, prev)) > 0 && !continued && Digest(arrived.Reading) != Digest(emptyContinuation()) {
					return zero, ErrConflict
				}
				items, resolved.Reading = plan.items, plan.reading
			} else if err := resolved.Reading.applyCSVPaths(items); err != nil {
				return zero, err
			}
			resolved.Reading = resolved.Reading.detached(items)
			if err := resolved.Reading.checkNodeEvidence(items); err != nil {
				return zero, err
			}
			if columns, plan := resolved.Reading.unkeyed(items); columns != nil {
				return zero, &CSVKeyPropertyError{Cause: ErrCSVNodeKey, NodeColumns: columns, NodePlan: plan}
			}
			if key := d.rowKeyError(items, resolved.Reading, prev); key != nil && !(key.RowKey.Fault == RowKeyRedundant && s.CSV.localKeyOpen(resolved.Reading, items)) {
				return zero, key
			}
			j, err = collectCSVTerms(d, items, resolved)
			if errors.Is(err, ErrRecordPropertyRequired) {
				key := &CSVKeyPropertyError{Cause: err}
				key.searchOptions(d, items, prev)
				return zero, key
			}
			if err != nil {
				return zero, err
			}
			j.Intent = intent
			if s.CSV.ReviewMeanings() {
				for _, item := range items {
					j.Provisional = append(j.Provisional, item.Disposition)
				}
			}
			for n, item := range items {
				// A search on another column would close the plan before this
				// omission is reported. The searched column can still change.
				if (j.Stage != "CHANGE" || n != j.Index) && resolved.Reading.Fields[item.Name].missingCodelist(item) {
					return zero, ErrCSVVocabulary
				}
			}
			if j.Stage != "CHANGE" || j.Reason == "NO_FIT_CANDIDATE" {
				// Check the key before asking for another term.
				_, e := buildCSV(d, items, resolved.Reading, prev, true)
				var key *CSVKeyPropertyError
				var same *csvRepeatedProperty
				if errors.As(e, &key) {
					if key.alternatives(d, items, resolved.Reading, prev); j.Stage != "CHANGE" || key.LocalPlan != nil || key.Excluded || key.Repeated != nil {
						return zero, key
					}
				} else if errors.As(e, &same) {
					key = &CSVKeyPropertyError{Cause: e, Repeated: same.columns}
					key.searchOptions(d, items, prev)
					return zero, key
				} else if resolved.Reading.RowNumbers && errors.Is(e, ErrRecordPropertyRequired) {
					key = &CSVKeyPropertyError{Cause: e}
					key.searchOptions(d, items, prev)
					return zero, key
				} else if e != nil && j.Stage != "CHANGE" {
					return zero, e
				}
			}
			if question := d.confirmKey(items, resolved.Reading, prev); question != nil {
				return zero, question
			}
			if prev != nil {
				j.restoreRevision(*prev)
				if d.Terms == nil {
					j.renewCatalog(prev.CatalogBudgets, s.CSV.Pin)
				}
			}
			if old := d.Terms; old != nil {
				// Changing just the proposal cannot reopen an exhausted
				// column or discard the FITs offered on this revision.
				if old.SearchExhausted() && old.Command.ExpectedRevision == d.Revision &&
					j.Reason == "NO_FIT_CANDIDATE" && j.Index == old.Index {
					return old.progress(d), nil
				}
				if err = j.inherit(*old); err != nil {
					return zero, err
				}
			}
			if j.Stage == "CHANGE" && j.Reason == "NO_FIT_CANDIDATE" && slices.Contains(i.Scopes, "ouf.semantic.search") &&
				j.Index >= 0 && j.Index < len(items) && csvCatalogSearchable(d, resolved.Reading, items[j.Index]) {
				j.transitionTerms(discoverCatalog)
			}
			store, ok := c.Store.(CSVTermsStore)
			if !ok {
				return zero, ErrScope
			}
			j.Serial++
			if err = store.SaveCSVTerms(ctx, scope, sum, d, *j); err != nil {
				return zero, err
			}
			return j.progress(d), nil
		}
		work := *j
		if s.CSV.ReviewMeanings() && j.Stage == "READY" {
			if len(j.Provisional) > 0 && len(j.Provisional) != len(items) {
				return zero, ErrProfile
			}
			items = slices.Clone(items)
			for n, v := range j.Provisional {
				if !j.NeedsTerm(TableReviewItem{Name: items[n].Name, Disposition: v}) {
					items[n].Disposition = v
				}
			}
		}
		if work.enqueue(ctx, i, s.ID) {
			return work.progress(d), nil
		}
		if work.transitionTerms(resumeTerms) == prepareCSV && (pendingMeaning(items) || work.needsAssessment(items)) {
			work.transitionTerms(reconcileTerms)
		}
		if work.transitionTerms(resumeTerms) != prepareCSV {
			return c.csvTermsStep(ctx, i, sum, d, items, work, prev)
		}
		if orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: j.Due}).Action() == orchestration.Wait {
			return j.progress(d), nil
		}
		// Fence READY against a practice change even if the catalog is unchanged.
		if err = c.checkCSV(ctx, i, s, sum); err == nil {
			var version int64
			version, err = c.termsPracticeVersion(ctx, i, sum, d, s.CSV.Pin, prev)
			if err == nil && version != j.OwnerVersion {
				err = ErrTableAssessBindingStale
			}
		}
		if err != nil {
			return c.csvTermsFailure(ctx, i, sum, d, *j, err)
		}
		resolved := j.Command
		if resolved.Reading.hasLocalChoice() {
			resolved.Action = "PROPOSE"
		}
		cmd = &resolved
		intent = j.Intent
	}
	if err = VerifyTableMandate(ctx, s); err != nil {
		// A mandate check cannot grant a new proposal or change delivery.
		if j := d.Terms; liveCSV(s.CSV) && j != nil && j.Stage == "READY" {
			return c.csvTermsFailure(ctx, i, sum, d, *j, err)
		}
		if prev == nil || !prev.observing() {
			return zero, err
		}
		now := time.Now().UTC()
		decision := mandateDecision(err)
		if decision.Action() != orchestration.Wait {
			return zero, err
		}
		rev := *prev
		rev.pause(now, decision)
		rev.checkDeadline(s)
		rev.Serial++
		return rev, store.SaveCSV(ctx, scope, sum, d, prev, rev)
	}
	defer func() {
		if stepErr == nil && result.State == "BLOCKED" && result.Due.IsZero() && len(result.Repeated) > 0 {
			result.NodeChoices = result.nodeChoices(d, items)
		}
		if stepErr == nil && result.asksToRepeat() {
			result.KeyOffer = result.keyOffer(d, items)
		}
	}()
	if prev != nil && prev.reopens() && liveCSV(s.CSV) && (cmd == nil || cmd.CommandKey == prev.CommandKey) && !(prev.heldProposal() && d.CSVPropertyRefused) {
		next := prev.reopened()
		return next, store.SaveCSV(ctx, scope, sum, d, prev, next)
	}
	if cmd != nil {
		if prev != nil && prev.CommandKey == cmd.CommandKey && prev.State == "HELD" && len(prev.Reasons) == 1 {
			decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeProposal, PriorUnknown: prev.Delivery == DeliveryUncertain, Result: orchestration.Result{Observation: orchestration.OwnerObservation{Code: prev.Reasons[0]}}})
			return *prev, decision.Diagnosis()
		}
		if prev != nil && prev.CommandKey == cmd.CommandKey && prev.State != CSVPrepared && prev.State != CSVUncertain {
			return *prev, nil
		}
		if prev == nil || prev.CommandKey != cmd.CommandKey {
			if cmd.ExpectedRevision != d.Revision {
				return zero, ErrConflict
			}
			// Bind replay to the submitted reading. Derive local fields only
			// for a fresh command on the exact revision the person confirmed.
			reading := cmd.Reading
			if cmd.Action == manifest.CSVProposeLocal {
				var changed bool
				reading, changed = reading.withLocalKeys(s.CSV, items)
				if !changed {
					return zero, ErrLocalKeyInvalid
				}
			}
			if err = cmd.numbersFault(); err != nil {
				return zero, err
			}
			if !liveCSV(s.CSV) {
				if err = c.keepConfirmedKey(ctx, scope, sum, &d, cmd.confirmation(prev, d)); err != nil {
					return zero, err
				}
				if question := d.confirmKey(items, reading, prev); question != nil {
					return zero, question
				}
			}
			rev, e := BuildCSV(d, items, reading, prev)
			if e != nil {
				var moved *planMoved
				if j := d.Terms; j != nil && s.CSV.ReviewMeanings() && errors.As(e, &moved) {
					next := *j
					if next.followPlan(moved) {
						terms, ok := store.(CSVTermsStore)
						if !ok {
							return zero, ErrScope
						}
						next.Serial++
						return next.progress(d), terms.SaveCSVTerms(ctx, scope, sum, d, next)
					}
				}
				// A plan saved before the key was checked can still be READY.
				// Release it: the file is the same and another key can work.
				if j := d.Terms; errors.Is(e, ErrCSVRowKey) && j != nil && j.Stage == "READY" {
					terms, ok := store.(CSVTermsStore)
					if !ok {
						return zero, ErrScope
					}
					next := *j
					next.transitionTerms(refutedKey)
					next.Serial++
					return next.progress(d), terms.SaveCSVTerms(ctx, scope, sum, d, next)
				}
				if errors.Is(e, ErrCSVRowKey) {
					if key := d.rowKeyError(items, reading, prev); key != nil {
						return zero, key
					}
				}
				var same *csvRepeatedProperty
				if errors.As(e, &same) {
					// READY may have been saved before property validation.
					// Release the edit fence even when a read completed the work.
					if j := d.Terms; j != nil && j.Stage == "READY" {
						terms, ok := store.(CSVTermsStore)
						if !ok {
							return zero, ErrScope
						}
						next := *j
						next.Repeated = same.columns
						next.transitionTerms(noFit)
						next.Reason = same.Error()
						next.Serial++
						return next.progress(d), terms.SaveCSVTerms(ctx, scope, sum, d, next)
					}
					key := &CSVKeyPropertyError{Cause: e, Repeated: same.columns}
					key.ReviewScope = key.searchOptions(d, items, prev)
					return zero, key
				}
				var key *CSVKeyPropertyError
				if errors.As(e, &key) {
					key.alternatives(d, items, cmd.Reading, prev)
				} else if errors.Is(e, ErrRecordPropertyRequired) {
					key = &CSVKeyPropertyError{Cause: e}
					key.searchOptions(d, items, prev)
					return zero, key
				}
				return zero, e
			}
			rev.Started = time.Now().UTC()
			if prev != nil {
				rev.KeyAsked = prev.KeyAsked
			}
			if liveCSV(s.CSV) {
				rev.Reading = &reading
				if j := d.Terms; j != nil {
					rev.Started, rev.Attempts = j.Started, j.Attempts
					rev.AssessmentRevision = j.AssessmentRevision
					rev.TermHistory, rev.Recoveries, rev.ServiceWait = j.History, j.Recoveries, j.ServiceWait
					rev.StaleProofs = j.StaleProofs
					rev.CatalogBudgets = j.catalogBudgets(s.CSV.Pin)
					rev.OwnerVersion = max(rev.OwnerVersion, j.OwnerVersion)
				}
			}
			rev.CommandKey, rev.State, rev.Delivery, rev.Intent = cmd.CommandKey, CSVPrepared, DeliveryPrepared, intent
			args := rev.proposal(s)
			if args == nil {
				return zero, ErrInvalid
			}
			rev.RequestHash, e = mutationHash("PROPOSE", args)
			if e != nil {
				return zero, e
			}
			if body, e := json.Marshal(args); e != nil || len(body) > 2<<20 {
				return zero, ErrInvalid
			}
			if e = store.SaveCSV(ctx, scope, sum, d, prev, rev); e != nil {
				return zero, e
			}
			prev = &rev
			d.Revision++
		}
	}
	if prev == nil {
		return zero, ErrConflict
	}
	if cmd == nil && prev.heldProposal() && d.CSVPropertyRefused {
		next := prev.propertyRefusal()
		return next, store.SaveCSV(ctx, scope, sum, d, prev, next)
	}
	if !prev.observing() {
		return *prev, nil
	}
	save := func(next CSVRevision) error {
		if err := store.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
			return err
		}
		prev = &next
		return nil
	}
	wait := func(decision orchestration.Decision) (CSVRevision, error) {
		rev := *prev
		now := time.Now().UTC()

		rev.pause(now, decision)
		rev.checkDeadline(s)
		rev.Serial++
		return rev, save(rev)
	}
	readFailure := func(err error, obs orchestration.OwnerObservation) (CSVRevision, error) {
		d := ownerDecision(orchestration.ReadOwner, obs, err, time.Now())
		if d.Action() == orchestration.Wait {
			return wait(d)
		}
		return zero, err
	}
	if prev.State == CSVPrepared || prev.State == CSVUncertain {
		var saveErr error
		result, err := c.deliverCSV(ctx, i, sum, d, items, *prev, func(next CSVRevision) error {
			saveErr = save(next)
			return saveErr
		})
		// Only a known unsent refresh can be refused locally. Use the latest
		// checkpoint, including any successful publication reads.
		if err != nil && !errors.Is(err, errShortDelegation) && saveErr == nil && prev.State == CSVPrepared && prev.RefreshedBy != "" &&
			!prev.DispatchOpen && !prev.EarlierUnknown && ctx.Err() == nil &&
			!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) &&
			!errors.Is(err, ErrConflict) && mandateDecision(err).Action() != orchestration.Wait {
			next := *prev
			// The person reads that the refreshed proposal could not be
			// verified. The log keeps the actual cause.
			slog.WarnContext(ctx, "CSV_REFRESH_REFUSED", "cause", SafeError(err))
			next.refuse(CSVTermUnverifiable)
			next.Serial++
			return next, save(next)
		}
		return result, err
	}
	var changed *CSVPin
	if prev.State == "VERIFYING" && !s.CSV.Pin.HasColumnAccess() {
		pin, e := c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
		if e != nil {
			return readFailure(e, orchestration.OwnerObservation{})
		}
		if !sameCSVPin(pin, s.CSV.Pin) {
			if !s.CSVSuccessor(pin) {
				return zero, ErrEpochChanged
			}
			changed = &pin
		}
	}
	rev := *prev
	rev.Serial++
	rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
	rev.VocabularyIncident = time.Time{}
	var verifiedCard *CSVRevision
	stage := rev.State
	if stage == "VERIFYING" && s.CSV.Pin.AccessPolicyRef == csvAccessPolicy {
		// THS may have advanced while chat was closed. Read the owner's
		// selection before checking the attestation against a specific basis.
		stage = "CHECK_ACCESS"
	}
	if changed != nil {
		stage = "CHECK_STALE"
	}
	// A successful observation of ongoing work is not a failed transport
	// attempt. Respect the owner clock and original deadline.
	inProgress := func(result orchestration.Result) (CSVRevision, error) {
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: rev.Due, Result: result, Deadline: rev.Deadline(s), Timeout: PracticeTimeout})
		if decision.Action() == orchestration.Stop {
			rev.stop(decision.Code())
		}
		rev.Due = decision.Due()
		return rev, save(rev)
	}
	// The proposal keeps its original catalog through every new check.
	// Only the attestation names the catalog that the owner used.
	attested := s.CSV.Pin.Catalog
	readModel := func() (orchestration.Result, error) {
		return c.csvRowRead(ctx, i, sum, s.Epoch, s)
	}
	invalidModel := func(result orchestration.Result, err error) (CSVRevision, error) {
		if stage != "VERIFYING" {
			err = ErrConflict
		}
		if s.CSV.Pin.CodelistV2() && rev.foreignDigest(s, attested, result.Body) {
			// Never use a mismatched document, even on a later read.
			rev = *prev
			rev.Serial++
			now := time.Now().UTC()
			if rev.VocabularyIncident.IsZero() {
				rev.VocabularyIncident = now
			}
			rev.pause(now, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: result}))
			rev.checkDeadline(s)
			return rev, save(rev)
		}
		return zero, err
	}
	// An unreadable summary cannot attest a revision. Keep the receipt of
	// delivery and isolate only the proposal identified in the frozen plan.
	readError := func(result orchestration.Result, err error) (CSVRevision, error) {
		if result.Problem != nil && result.Problem.Code == orchestration.CodelistInvalid && prev.State == "VERIFYING" && !prev.humanRevision() && changed == nil {
			version := rev.OwnerVersion
			rev = *prev
			rev.OwnerVersion = version
			if err := rev.isolateSummary(s.CSV, result.Body); err != nil {
				return zero, err
			}
			rev.Serial++
			rev.State, rev.Reasons, rev.Due = "BLOCKED", []string{orchestration.CodelistInvalid}, time.Time{}
			rev.ReviewURL, rev.ReviewEnd = "", time.Time{}
			return rev, save(rev)
		}
		return readFailure(err, result.Observation)
	}
	switch stage {
	case "VERIFYING":
		result, err := readModel()
		if err != nil {
			return readError(result, err)
		}
		if err = rev.verified(s, result.Body); err != nil {
			return invalidModel(result, err)
		}
		if rev.State == "VERIFYING" {
			return inProgress(result)
		}
	default:
		p := s.CSV.Pin
		// Check the ledger first. A concurrent preparation finishing after
		// the owner read must never invalidate its own key.
		prepared := false
		if manifest.CSVVersionEnabled() && rev.State == "PASS" && !rev.AwaitsPage() && c.CSVReviewArgs != nil && slices.Contains(i.Scopes, csvReview) {
			if args := c.CSVReviewArgs(rev.OwnerVersion, rev.Releases); args != nil {
				delete(args, "analysisId")
				args["rowModelBinding"] = fileReviewBinding(s, s.CSV.ModelID)
				past, e := c.csvCall(ctx, i, sum, s.Epoch, csvReview, 0, args, p)
				if e != nil && !errors.Is(e, orchestration.ErrAttemptNotFound) && past.AttemptState == "" {
					return readFailure(e, past.Observation)
				}
				prepared = e == nil && past.Replay && past.AttemptState == "SUCCEEDED"
			}
		}
		result, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, p, s.CSV.ReviewMeanings())
		if err != nil {
			return readError(result, err)
		}
		err = rev.review(p, result.Body)
		if errors.Is(err, errCSVAttestation) {
			model, e := readModel()
			if e != nil {
				return readError(model, e)
			}
			version := rev.OwnerVersion
			if rev.Meaning != nil {
				attested = s.attestedCatalog(model.Body)
			}
			if e = rev.verifiedBehind(prev.Continuation, s, attested, model.Body); e != nil {
				return invalidModel(model, e)
			}
			if rev.State == "VERIFYING" || rev.OwnerVersion != version {
				return zero, ErrConflict
			}
			if rev.State == "PASS" && prev.State == "VERIFYING" && rev.MeaningOffers != nil && !rev.humanRevision() && rev.Revision == prev.Revision {
				verified := rev
				verifiedCard = &verified
			}
			err = rev.reviewProgress(p, result.Body, true)
		}
		if err != nil {
			return zero, err
		}
		if changed != nil && rev.State != "STALE" {
			return zero, ErrEpochChanged
		}
		// Closed practices no longer expose a pin. For an open practice
		// validate it after the observation, including skipped revisions.
		if p.HasColumnAccess() && (prev.State == "VERIFYING" || rev.Revision != prev.Revision) {
			state := rev.State
			if rev.Duplicate() {
				state = "PASS" // Held before the approval: still open.
			}
			switch state {
			case "VERIFYING", "PASS", "BLOCKED", "IN_REVIEW", "CHANGES_REQUESTED":
				pin, e := c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
				if e != nil {
					return readFailure(e, orchestration.OwnerObservation{})
				}
				same := sameCSVPin(pin, p)
				if !same && (!s.CSV.ReviewMeanings() || !s.CSVSuccessor(pin)) {
					return zero, ErrEpochChanged
				}
				if !same && rev.Meaning == nil || rev.State != "VERIFYING" && pin.Catalog != attested {
					// The owner published again between these reads. The next
					// page carries the revision checked with this pin.
					rev = *prev
					if rev.State != "VERIFYING" {
						return rev, nil
					}
					rev.Serial++
					rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
					return inProgress(result)
				}
			}
		}
		// A conversational observation may wake the delegated worker, but
		// only the worker checkpoints a newly requested refresh.
		if rev.MeaningTargets != nil && ctx.Value(targetObservationKey{}) != nil {
			return rev, nil
		}
		// The owner may have opened the card since the previous read.
		// Persist the verified receipt first, after checking the pin, so
		// both ordinary transitions survive a restart between the writes.
		if verifiedCard != nil && (rev.State == "IN_REVIEW" || rev.State == "CHANGES_REQUESTED") {
			if err = save(*verifiedCard); err != nil {
				return zero, err
			}
			rev.Serial++
		}
		if rev.Closed() {
			return rev, save(rev)
		}
		if rev.Comparing() {
			return inProgress(result)
		}
		if rev.Comparison == "READY" && prepared && prev.Revision == rev.Revision && prev.OwnerVersion == rev.OwnerVersion {
			rev.Releases++
		}
		if rev.State == "VERIFYING" || rev.AwaitsPage() {
			return inProgress(result)
		}
		if rev.State == "STALE" {
			var pin CSVPin
			if changed != nil {
				pin = *changed
			} else {
				pin, err = c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
			}
			if err != nil {
				return readFailure(err, orchestration.OwnerObservation{})
			}
			if !sameCSVPin(pin, p) {
				if !s.CSVSuccessor(pin) {
					return zero, ErrEpochChanged
				}
				rev.PreviousPin, rev.ReplacementPin = &p, &pin
				if liveCSV(s.CSV) && rev.Reading != nil {
					key := csvCommandKey([]any{"CSV_STALE", s.ID, rev.CommandKey, pin.Catalog, pin.Generation})
					rev.Terms = newCSVTerms(CSVCommand{AnalysisID: s.ID, CommandKey: key, Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: *rev.Reading}, s.CSV.Pin, rev.Started, rev.Attempts)
					rev.Terms.restoreRevision(rev)
					rev.Terms.resumeCatalog(rev.CatalogBudgets, s.CSV.Pin)
					rev.Terms.Serial, rev.Terms.RenewAll = 1, rev.StaleProof()
					rev.Terms.transitionTerms(reconcileTerms)
				}
			} else if rev.RecheckProofs(d, time.Now()) {
				if err = store.SaveCSV(ctx, scope, sum, d, prev, rev); err != nil {
					return zero, err
				}
				return rev.Terms.progress(d), nil
			}
		}
		if rev.OwnerStopped() && !rev.Duplicate() {
			if prev.OwnerStopped() && prev.ExecutionStop == rev.ExecutionStop && prev.OwnerVersion == rev.OwnerVersion && prev.Due.IsZero() {
				return *prev, nil
			}
			return rev, store.SaveCSV(ctx, scope, sum, d, prev, rev)
		}
		if rev.State == "HELD" || rev.State == prev.State && slices.Contains(csvPublicationStates, rev.State) && rev.State != "VISIBLE" {
			if rev.State == "HELD" && !rev.Duplicate() {
				// Still stopped at the owner: keep slowing down.
				rev.ConsecutiveFailures = prev.ConsecutiveFailures
				rev.pause(time.Now(), orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: result}))
			} else {
				// Also a duplicate. Nobody works on it and looking again costs
				// no attempt, so it resumes whenever the owner releases it.
				rev.observed(time.Now(), result, rev.Deadline(s))
			}
			return rev, store.SaveCSV(ctx, scope, sum, d, prev, rev)
		}
		if rev.State != prev.State && slices.Contains(csvPublicationStates, rev.State) && rev.State != "VISIBLE" {
			rev.Due = result.Observation.Due
		}
	}
	if rev.State == prev.State && rev.OwnerVersion == prev.OwnerVersion && rev.ChallengeRenewable == prev.ChallengeRenewable && prev.ConsecutiveFailures == 0 && rev.Releases == prev.Releases && !prev.Comparing() && rev.AwaitsPage() == prev.AwaitsPage() && Digest(rev.Continuation) == Digest(prev.Continuation) {
		// Only a fresh, stable owner observation can wake the side search.
		// Preserve the real persisted serial (rev.Serial is speculative).
		if manifest.LiveCatalogsEnabled() && rev.State == "IN_REVIEW" && rev.Revision == prev.Revision && rev.ReviewEnd.After(time.Now()) {
			observed := rev
			observed.Serial = prev.Serial
			if _, e := c.advanceLive(ctx, i, sum, d, items, &observed); e != nil {
				return zero, e
			}
		}
		return rev, nil
	}
	return rev, store.SaveCSV(ctx, scope, sum, d, prev, rev)
}

// attestedCatalog reads the catalog of a new check. An open practice must
// also show it in its current pin, a closed one no longer exposes the pin.
func (s BatchStart) attestedCatalog(body []byte) RowCatalog {
	pin := s.CSV.Pin
	var reply struct{ VerifiedCatalog RowCatalog }
	if json.Unmarshal(body, &reply) != nil || reply.VerifiedCatalog == pin.Catalog {
		return pin.Catalog
	}
	next := pin
	next.Version++
	next.Catalog = reply.VerifiedCatalog
	if !s.CSVSuccessor(next) {
		return pin.Catalog
	}
	return next.Catalog
}

// modelHash is the basis that the owner verified: this proposal with the
// catalog of the check, also in its versioned value maps.
func (r CSVRevision) modelHash(from, to RowCatalog) (string, error) {
	if from == to {
		return r.BasisHash, nil
	}
	doc, err := r.modelBasis(from, to)
	if err != nil {
		return "", err
	}
	return rowHash(doc)
}

// The proposed basis as the owner keeps it after checking it on another catalog.
func (r CSVRevision) modelBasis(from, to RowCatalog) (csvObject, error) {
	doc := previewObject(r.Basis)
	if from == to {
		return doc, nil
	}
	plan, _ := doc["plan"].(csvObject)
	for _, section := range []string{"valueMaps", "leaves"} {
		entries, _ := plan[section].([]any)
		for _, v := range entries {
			entry, _ := v.(csvObject)
			ref, ok := entry["valueMapRef"].(string)
			if !ok {
				continue
			}
			id, found := strings.CutSuffix(ref, "@"+from.PublicationSetID)
			if !found {
				return nil, ErrProfile
			}
			entry["valueMapRef"] = id + "@" + to.PublicationSetID
		}
	}
	doc["catalog"] = csvObject{"hash": to.Hash, "version": to.Version, "publicationSetId": to.PublicationSetID}
	return doc, nil
}

func (r *CSVRevision) verified(s BatchStart, body []byte) error {
	return r.verifiedIn(s, s.CSV.Pin.Catalog, body)
}

func (r *CSVRevision) verifiedIn(s BatchStart, attested RowCatalog, body []byte) error {
	next := *r
	if s.CSV.Pin.public() {
		if attested != s.CSV.Pin.Catalog {
			return ErrConflict
		}
		if err := next.continuation(s.CSV.Pin, body); err != nil {
			return err
		}
		if !next.publicOutcomes(body, s.CSV.Pin.ColumnCount) {
			return ErrProfile
		}
	}
	if e := next.verifyReply(s, attested, body); e != nil {
		return e
	}
	*r = next
	return nil
}

// The model attests the check, not the lot. A practice already published is
// ahead of it, never undone by it: compare the attestation with what was
// known before reading the practice. The caller then reviews that page again.
func (r *CSVRevision) verifiedBehind(before *orchestration.CSVContinuation, s BatchStart, attested RowCatalog, body []byte) error {
	r.Continuation = before
	return r.verifiedIn(s, attested, body)
}
func (r *CSVRevision) verifyReply(s BatchStart, attested RowCatalog, body []byte) error {
	var reply rowReadReply
	fields := previewObject(body)
	known := r.proposedFields()
	_, ignored, _ := csvOpenData(fields, s.CSV.Pin.PracticeRef)
	openDataIgnored(ignored)
	// Counts for the person, never evidence of the attested model.
	for _, key := range []string{"openData", "heldRows", "rowCount", "rowOutcome", "referenceReviewPending"} {
		delete(fields, key)
	}
	if s.CSV.Pin.public() {
		if c := r.Continuation; c != nil {
			if !c.IsPracticeRead(c.Next) || c.Terminal {
				return ErrProfile
			}
			if len(known) == 0 && fields["model"] != nil {
				projectPublicModel(fields["model"])
			}
			if catalog, ok := fields["verifiedCatalog"].(csvObject); ok {
				retainCSVFields(catalog, "version", "hash", "publicationSetId")
			}
			body, _ = json.Marshal(fields)
			// Verification consumes a projection, never the extended owner document.
			for key := range fields {
				switch key {
				case "analysisId", "state", "practiceRef", "version", "next", "model", "evidenceVerified", "verifiedReceiptRef", "verifiedCatalog", "failedRules", "codelistSummaries", "publishedDataUrl", "visibilityUrl", "closedByOther", "publicColumns", "publicColumnOrdinals":
				default:
					delete(fields, key)
				}
			}
		} else if replyNext, _ := fields["next"].(csvObject); replyNext["action"] != "DONE" || replyNext["reasonCode"] != "ROW_MODEL_RECORDED" || replyNext["outcome"] != "SUCCEEDED" {
			return ErrProfile
		}
		if fields["state"] == "BLOCKED" {
			if r.FailedRules == nil {
				return ErrProfile
			}
			r.Reasons = nil
			for _, rule := range r.FailedRules {
				r.Reasons = append(r.Reasons, rule.Code)
			}
			delete(fields, "failedRules")
		}
		if fields["state"] != "VERIFYING" {
			catalog, _ := json.Marshal(fields["verifiedCatalog"])
			if _, ok := closedFields(catalog, "hash", "version", "publicationSetId"); !ok {
				return ErrProfile
			}
		}
	}
	for key := range fields {
		switch key {
		case "basisHash", "revision", "codelistSummaries":
			if len(known) == 0 {
				return ErrProfile
			}
		case "analysisId", "state", "practiceRef", "version", "next", "model", "evidenceVerified", "verifiedReceiptRef", "verifiedCatalog":
		case "publishedDataUrl", "visibilityUrl", "closedByOther", "publicColumns", "publicColumnOrdinals":
			// Publication may finish before this first read of the attestation.
			// The link is never retained. CSVPublishedSummary reads it again.
			if fields["verifiedReceiptRef"] == nil {
				return ErrProfile
			}
		default:
			return ErrProfile
		}
	}
	if _, ok := r.visibility(fields, s.CSV.Pin.PracticeRef); !ok {
		return ErrProfile
	}
	b := s.CSV
	if !ValidEvidenceJSON(body) || json.Unmarshal(body, &reply) != nil || reply.AnalysisID != s.ID || reply.PracticeRef != b.Pin.PracticeRef || reply.Version < r.OwnerVersion || !rowOwnerNext(reply.Next) {
		return ErrProfile
	}
	if len(known) > 0 {
		if b.Pin.reduced() && !b.Pin.public() {
			expected := csvObject{"contract": "ouf.next-step.v1", "action": "DONE", "reasonCode": "ROW_MODEL_RECORDED", "userMessage": "Verifica della tabella.", "outcome": "SUCCEEDED"}
			if reply.Version >= 1<<53 || Digest(previewObject(reply.Next)) != Digest(expected) || !slices.Contains([]string{"VERIFYING", "PASS", "BLOCKED"}, reply.State) {
				return ErrProfile
			}
		}
		reply.State = codelistPhase(reply.State)
	}
	if reply.State == "VERIFYING" && reply.Version == r.OwnerVersion && len(reply.Model) == 0 && len(fields) == 5 {
		return nil
	}
	if !CanonicalUUID(reply.VerifiedReceiptRef) || !reply.EvidenceVerified || reply.VerifiedCatalog != attested || reply.State != "PASS" && reply.State != "VERIFIED" && reply.State != "BLOCKED" {
		return ErrProfile
	}
	if _, ok := closedFields(reply.Model, "contract", "analysisId", "revision", "result"); ok && len(known) == 0 && (b.Pin.public() || manifest.CodelistEnabled()) {
		return r.verifyPlain(b, reply)
	}
	if len(known) > 0 {
		known, err := r.boundProposals(b)
		if err != nil || reply.State != "PASS" && reply.State != "BLOCKED" {
			return ErrProfile
		}
		catalog, _ := json.Marshal(fields["verifiedCatalog"])
		if _, ok := closedFields(catalog, "hash", "version", "publicationSetId"); !ok {
			return ErrProfile
		}
		return r.verifySummaries(body, reply, known, b.Pin)
	}
	if b.Pin.public() {
		return ErrProfile
	}
	basis, err := r.modelHash(b.Pin.Catalog, attested)
	if err != nil {
		return err
	}
	m, err := parseBoundedRowModel(reply.Model, attested, rowV2, 2<<20)
	if err != nil || m.AnalysisID != b.ModelID || m.Tenant != b.Pin.Tenant || m.Revision != r.Revision || m.Result.Binding.BasisHash != basis || m.Result.Binding.ProfileHash != b.Pin.ProfileHash || !r.transition(m.Result.Status) {
		return ErrConflict
	}
	if m.Result.Approval != nil {
		return ErrConflict
	}
	if m.hasLocalKey() && !b.allowsLocal() {
		return ErrConflict
	}
	if (reply.State == "BLOCKED") != (m.Result.Status == "BLOCKED") {
		return ErrConflict
	}
	if m.Result.Status == "BLOCKED" {
		for _, rule := range m.Result.Rules {
			if rule.Status != "PASS" && rowReasonCode.MatchString(rule.Code) {
				r.Reasons = append(r.Reasons, rule.Code)
			}
		}
		if len(r.Reasons) == 0 {
			return ErrProfile
		}
		if slices.Contains(r.Reasons, CSVNodeKeyRepeated) {
			r.Repeated = repeatedKeys(m, b.snapshot().Projection.Header)
		}
	}
	r.OwnerVersion, r.State, r.Receipt = reply.Version, m.Result.Status, reply.VerifiedReceiptRef
	return nil
}

var errCSVAttestation = errors.New("CSV_ATTESTATION_REQUIRED")

func (r *CSVRevision) review(p CSVPin, body []byte) error {
	return r.reviewProgress(p, body, false)
}

func csvExecutionReason(raw json.RawMessage, message string) string {
	var step struct{ Action, ReasonCode, UserMessage string }
	if json.Unmarshal(raw, &step) != nil || step.Action != "BLOCKED" {
		return ""
	}
	code := step.ReasonCode
	if manifest.CSVVersionEnabled() && code != "CSV_BLOCKED" && orchestration.CSVVersionCode(code) {
		return code
	}
	// RowCsvExecution uses CSV_BLOCKED for multiple closures. Recognize
	// fixed owner phrases only. Never persist or forward free text.
	if message == "" {
		message = step.UserMessage
	}
	switch {
	case strings.HasPrefix(message, "Da questa pratica non è stato pubblicato nulla, perché i dati erano già pubblicati da una tua pratica precedente. Quella pubblicazione è stata ritirata"):
		code = "DUPLICATE_WITHDRAWN"
	case strings.HasPrefix(message, "Questa pratica è stata sostituita da una più recente con lo stesso file, che poi si è fermata"):
		code = "SUPERSEDED_STOPPED"
	case code == "CSV_BLOCKED" || code == "":
		switch {
		case strings.HasPrefix(message, "Questo file è già pubblicato."), strings.HasPrefix(message, "I dati di questo file sono già pubblicati da una tua pratica precedente"):
			code = "DUPLICATE"
		case strings.HasPrefix(message, "Caricamento fermato: dopo la tua approvazione il vocabolario condiviso è cambiato"):
			code = "VOCABULARY"
		}
	}
	switch strings.TrimPrefix(code, "CSV_") {
	case "ALL_ROWS_QUARANTINED", "BLOCKED", "DUPLICATE", "DUPLICATE_WITHDRAWN", "VOCABULARY", "SUPERSEDED", "SUPERSEDED_STOPPED",
		"WITHDRAWN", "REVOKED", "CONSENT_EXPIRED", "CONTENT_CHANGED", "VETO_CONFIRMED", "INCOMPATIBLE", "CSV_INCOMPATIBLE", "INVALID", "CONFLICT",
		"OUTCOME_SCHEMA", "OUTCOME_HASH", "OUTCOME_COVERAGE", "OUTCOME_PENDING_SUMMARY", "OUTCOME_ROWS", "OUTCOME_INVALID":
		return code
	}
	return ""
}

// A target stop consumes exactly one version. A renewed card may be
// several versions ahead, but cannot itself be the first replacement.
func (r *CSVRevision) reviewReplacement(raw json.RawMessage, current, link string, version int64) error {
	first := r.TargetReplacementVersion
	if !CanonicalUUID(current) || !orchestration.CSVChallengeLink(link, current) || first < 1 || version < first {
		return ErrConflict
	}
	replacement := current
	if version > first {
		// Older practice reads omit renewal evidence. They can preserve a
		// confirmed first card but must never infer it from a later one.
		if raw == nil && CanonicalUUID(r.TargetReplacement) && current != r.TargetReplacement {
			return nil
		}
		var origin struct {
			RequestID, ReplacementChallengeID string
			ReplacementVersion                int64
		}
		_, ok := closedFields(raw, "requestId", "replacementChallengeId", "replacementVersion")
		if !ok || json.Unmarshal(raw, &origin) != nil || origin.RequestID != r.TargetRequest ||
			origin.ReplacementVersion != first || !CanonicalUUID(origin.ReplacementChallengeID) || origin.ReplacementChallengeID == current {
			return ErrConflict
		}
		replacement = origin.ReplacementChallengeID
	} else if raw != nil {
		return ErrConflict
	}
	if r.TargetReplacement != "" && r.TargetReplacement != replacement {
		return ErrConflict
	}
	r.TargetReplacement = replacement
	return nil
}

func (r *CSVRevision) reviewProgress(p CSVPin, body []byte, justVerified bool) error {
	var reply struct {
		AccessRevision, MeaningChange, MeaningRefresh, MeaningReview, MeaningTargets json.RawMessage
		ReviewRenewal                                                                json.RawMessage
		ChallengeID, ConfigurationHash                                               string
		SourceID, OnboardingVersionID, State                                         string
		Version, LockVersion                                                         int64
		ChallengeRenewable, ChallengeExpired, HumanReviewPending                     bool
		ChallengeStatus                                                              string
		ExpiresAt                                                                    time.Time
		Revision                                                                     int64
		ProfileHash, BasisHash, ReceiptRef                                           string
		PublicationRef, CanonicalType, ReviewURL                                     string
		ReviewFeedback                                                               []CSVFeedback
		Message                                                                      string
		Next                                                                         json.RawMessage
	}
	if !ValidEvidenceJSON(body) || json.Unmarshal(body, &reply) != nil || reply.LockVersion != reply.Version || reply.ProfileHash != p.ProfileHash || reply.SourceID != p.SourceID || reply.OnboardingVersionID != p.PracticeRef || reply.Version < r.OwnerVersion || !rowOwnerNext(reply.Next) {
		return ErrProfile
	}
	if r.HasProposals() {
		reply.State = codelistPhase(reply.State)
	}
	if p.public() {
		reply.Message = ""
		step := previewObject(reply.Next)
		delete(step, "userMessage")
		reply.Next, _ = json.Marshal(step)
	}
	if !r.practiceOutcomes(p, body) {
		return ErrProfile
	}
	if reply.State == "STALE" && p.HasColumnAccess() && reply.ReceiptRef != "" {
		return ErrProfile
	}
	r.DuplicateLink = duplicatePage(body)
	r.VersionCounts = versionCounts(body, p)
	r.Comparison, r.ComparisonEnd = "", time.Time{}
	r.OwnerWait = false
	if reply.State == "VERIFYING" {
		r.observeWait(reply.Next)
	}
	if r.State == "HELD" && reply.State != "HELD" {
		r.ExecutionStop, r.OwnerCause = "", ""
		if r.LastPublication == "" {
			// The next preparation of the card is a new command.
			r.Releases++
		}
	}
	previous := r.Revision
	ended := r.endedUntold(reply.State, reply.AccessRevision, reply.MeaningChange, reply.MeaningRefresh, reply.MeaningReview)
	if !ended {
		if err := r.matchReview(p, reply.AccessRevision, reply.MeaningChange, reply.MeaningRefresh, reply.MeaningReview, reply.Revision, reply.Version, reply.BasisHash); err != nil {
			return err
		}
	}
	if err := r.readTargets(reply.MeaningTargets, reply.State, reply.Version); err != nil {
		return err
	}
	if err := r.continuation(p, body); err != nil {
		return err
	}
	// An identical update closes at review, before publication. Onboarding
	// returns the practice identity and revision but no receipt or read step.
	if reply.State == "CURRENT" {
		if !r.transition(reply.State) || reply.Version <= r.OwnerVersion || reply.ReceiptRef != "" && reply.ReceiptRef != r.Receipt {
			return ErrConflict
		}
		r.State, r.OwnerVersion, r.ChallengeRenewable = reply.State, reply.Version, false
		r.ReviewURL, r.ReviewEnd = "", time.Time{}
		return nil
	}
	if r.State == "VERIFYING" && p.AccessPolicyRef == csvAccessPolicy && reply.State != "STALE" {
		if reply.State == "VERIFYING" {
			if reply.ReceiptRef != "" || previous == r.Revision && reply.Version != r.OwnerVersion {
				return ErrProfile
			}
			r.OwnerVersion = reply.Version
			return nil
		}
		if !CanonicalUUID(reply.ReceiptRef) || r.humanRevision() && reply.Version == r.OwnerVersion {
			return ErrProfile
		}
		// A rejected practice exposes neither ROW_MODEL nor the private pin.
		// Record only the terminal refusal, never infer a successful check.
		if reply.State == "REJECTED" && r.humanRevision() {
			r.State, r.OwnerVersion, r.Receipt = reply.State, reply.Version, reply.ReceiptRef
			if !r.attestedProgress() {
				return ErrConflict
			}
			return nil
		}
		r.OwnerVersion = reply.Version
		return errCSVAttestation
	}
	if r.Receipt != "" && reply.State != "STALE" && !ended && reply.ReceiptRef != r.Receipt {
		return ErrProfile
	}
	if reply.ChallengeRenewable && (reply.State != "IN_REVIEW" || !reply.ChallengeExpired || reply.HumanReviewPending || reply.ExpiresAt.IsZero() || time.Now().Before(reply.ExpiresAt) || (reply.ChallengeStatus != "EXPIRED" && reply.ChallengeStatus != "CREATED")) {
		return ErrProfile
	}
	if reply.State == "BLOCKED" && r.Receipt != "" && r.transition(CSVExecutionBlocked) && (justVerified || r.State != "PASS" || reply.Version > r.OwnerVersion) {
		r.State, r.OwnerVersion, r.ChallengeRenewable = CSVExecutionBlocked, reply.Version, false
		r.ExecutionStop = csvExecutionReason(reply.Next, reply.Message)
		if r.ExecutionStop == CSVAllRowsQuarantined {
			if !p.public() {
				r.Outcome = csvOutcome(body).withHeader(nil)
			}
			r.rememberReasons(p.PracticeRef, reply.ReviewURL)
		}
		return nil
	}
	if reply.State == "HELD" && (r.transition("HELD") || r.State == "HELD" && r.observing()) {
		if slices.Contains(csvPublicationStates, r.State) {
			r.LastPublication = r.State
		}
		r.State, r.OwnerVersion, r.ChallengeRenewable = "HELD", reply.Version, false
		r.observeHold(reply.Next, reply.Message)
		if phase, _, _, _ := csvComparisonStep(reply.Next, reply.State, p.SourceID, p.PracticeRef, reply.Version); phase == CSVComparisonEnded {
			r.ExecutionStop = phase
		}
		return nil
	}
	if slices.Contains(csvPublicationStates, reply.State) {
		if r.State != reply.State && !r.transition(reply.State) || r.Receipt == "" {
			return ErrConflict
		}
		if r.Confirmed.IsZero() && !r.Publishing() && r.State != "HELD" {
			r.Confirmed = time.Now().UTC()
		}
		if reply.PublicationRef != "" || reply.CanonicalType != "" || reply.State == "VISIBLE" {
			if !CSVPublication(reply.PublicationRef, reply.CanonicalType) || r.PublicationRef != "" && (reply.PublicationRef != r.PublicationRef || reply.CanonicalType != r.CanonicalType) {
				return ErrProfile
			}
			r.PublicationRef, r.CanonicalType = reply.PublicationRef, reply.CanonicalType
		}
		if reply.State == "VISIBLE" {
			if !p.public() {
				r.Outcome = csvOutcome(body)
			}
		}
		r.State, r.OwnerVersion, r.ChallengeRenewable = reply.State, reply.Version, false
		return nil
	}
	r.ReviewURL, r.ReviewEnd = "", time.Time{}
	if c := r.Continuation; c != nil && c.ReviewURL != "" {
		r.ReviewURL, r.ReviewEnd = c.ReviewURL, reply.ExpiresAt
	} else if reply.State == "IN_REVIEW" && r.Receipt != "" && reply.HumanReviewPending && reply.ChallengeStatus == "CREATED" && !reply.ChallengeExpired && time.Now().Before(reply.ExpiresAt) {
		if !p.public() {
			r.ReviewRows = csvReviewRows(body)
		}
		if r.TargetRequest != "" {
			if err := r.reviewReplacement(reply.ReviewRenewal, reply.ChallengeID, reply.ReviewURL, reply.Version); err != nil {
				return err
			}
		}
		r.LiveChallenge, r.LiveConfiguration = reply.ChallengeID, reply.ConfigurationHash
		r.ReviewURL, r.ReviewEnd = reply.ReviewURL, reply.ExpiresAt
	}
	if r.State == "IN_REVIEW" && reply.State == "IN_REVIEW" {
		if r.ChallengeRenewable && !reply.ChallengeRenewable && reply.Version == r.OwnerVersion {
			return ErrConflict
		}
		r.ChallengeRenewable, r.OwnerVersion = reply.ChallengeRenewable, reply.Version
		return nil
	}
	switch reply.State {
	case "CHANGES_REQUESTED":
		if r.MeaningTargets != nil && len(reply.ReviewFeedback) != 0 {
			return ErrConflict
		}
		if r.State == reply.State && reply.Version == r.OwnerVersion {
			return nil
		}
	case "IN_REVIEW", "REJECTED", "REVOKED", "CANCELLED", "STALE", "HELD":
		if !r.transition(reply.State) {
			return ErrConflict
		}
		r.State, r.OwnerVersion, r.ChallengeRenewable = reply.State, reply.Version, reply.ChallengeRenewable
		if reply.State == "STALE" {
			var step struct{ ReasonCode string }
			if json.Unmarshal(reply.Next, &step) == nil && (CSVCorrectable(step.ReasonCode) || step.ReasonCode == TableAssessBindingStale) {
				r.Reasons = []string{step.ReasonCode}
			}
		}
		return nil
	case "VERIFIED", "PASS", "BLOCKED":
		if manifest.CSVVersionEnabled() {
			r.Comparison, _, r.Due, r.ComparisonEnd = csvComparisonStep(reply.Next, reply.State, p.SourceID, p.PracticeRef, reply.Version)
			if r.Comparison != "" {
				r.observeWait(reply.Next)
			}
		}
		if r.State == "HELD" && reply.State != "BLOCKED" && r.transition("PASS") && r.Receipt != "" {
			// Released before the approval. The checks that passed stand.
			r.State, r.OwnerVersion, r.ChallengeRenewable = "PASS", reply.Version, false
			return nil
		}
		if r.State != "PASS" && r.State != "BLOCKED" || reply.Version != r.OwnerVersion || (reply.State == "BLOCKED") != (r.State == "BLOCKED") {
			return ErrConflict
		}
		return nil
	default:
		return ErrConflict
	}
	if r.MeaningTargets != nil {
		if len(reply.ReviewFeedback) != 0 || !r.transition(reply.State) || reply.Version == r.OwnerVersion && !justVerified {
			return ErrConflict
		}
		r.State, r.OwnerVersion, r.ChallengeRenewable = reply.State, reply.Version, false
		r.Feedback = nil
		return nil
	}
	if !r.transition(reply.State) || len(reply.ReviewFeedback) == 0 || reply.Version == r.OwnerVersion && !justVerified {
		return ErrConflict
	}
	var basis struct {
		Source csvSource
		Plan   csvObject
	}
	if json.Unmarshal(r.Basis, &basis) != nil || basis.Plan == nil {
		return ErrProfile
	}
	groups, _ := basis.Plan["groups"].([]any)
	for n, f := range reply.ReviewFeedback {
		if utf8.RuneCountInString(f.Note) > 500 {
			return ErrProfile
		}
		reply.ReviewFeedback[n].Note = strings.TrimSpace(f.Note)
		var question string
		switch f.Section {
		case "FIELD":
			// impact checks the field against the frozen header.
			if p.public() {
				f.Comment = ""
			}
			if f.SearchHint == "COUNT" {
				question = countQuestion(f.Target)
			} else {
				question = fieldQuestion(f.Target, f.Comment)
			}
		case "IDENTITY":
			if !slices.ContainsFunc(groups, func(v any) bool {
				group, ok := v.(csvObject)
				return ok && group["id"] == f.Target
			}) {
				return ErrProfile
			}
			question = "Come si identificano le righe del gruppo “" + f.Target + "”?"
		case "SEMANTIC":
			if f.Target != "grain" {
				return ErrProfile
			}
			question = "Che cosa rappresenta una riga della tabella?"
		default:
			return ErrProfile
		}
		reply.ReviewFeedback[n].Comment = question
		if !p.public() || f.SearchHint != "COUNT" || f.Section != "FIELD" || f.Note == "" {
			reply.ReviewFeedback[n].SearchHint = ""
		}
		if p.public() && f.Reason != "CHANGES_REQUESTED" {
			return ErrProfile
		}
	}
	updated := *r
	updated.ChallengeRenewable = false
	updated.State, updated.OwnerVersion, updated.Feedback = reply.State, reply.Version, reply.ReviewFeedback
	if _, _, err := updated.impact(updated, basis.Plan, basis.Plan, basis.Source.Projection.Header); err != nil {
		return err
	}
	*r = updated
	return nil
}

// The delivery decision is shared with Semantic and maintenance (DecideAttempt).
// RowCsvPractice.java:501-521 checks owner identity, commandKey and the digest
// of [operation,args] (RowIntent.java:14-17). Lines 542-555 bind the batch,
// insert one revision and enqueue verification in one transaction. Reconcile
// needs that binding (471-475).

func (c Coordinator) deliverCSV(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, head CSVRevision, save func(CSVRevision) error) (CSVRevision, error) {
	s := d.Start
	rev := head
	persist := func() (CSVRevision, error) {
		rev.Serial++
		err := save(rev)
		return rev, err
	}
	// The refusal and the journal that repairs it cross the same checkpoint.
	refused := func() (CSVRevision, error) {
		recheck := rev.RecheckProofs(d, time.Now())
		if saved, err := persist(); err != nil || !recheck {
			return saved, err
		}
		return rev.Terms.progress(d), nil
	}
	pause := func(decision orchestration.Decision) (CSVRevision, error) {
		now := time.Now().UTC()
		rev.pause(now, decision)
		rev.checkDeadline(s)
		return persist()
	}
	failure := func(err error, obs orchestration.OwnerObservation) (CSVRevision, error) {
		// A refused pin or receipt is not evidence that the command failed.
		// Keep its delivery state until a newly authorized read settles it.
		var denied *orchestration.AuthorizationDeniedError
		if errors.As(err, &denied) && denied.Owner && orchestration.OwnerDenial(denied.ReasonCode) {
			rev.stop(denied.ReasonCode)
			if _, e := persist(); e != nil {
				return CSVRevision{}, e
			}
			return rev, err
		}
		decision := ownerDecision(orchestration.Mandate, obs, err, time.Now())
		if decision.Action() == orchestration.Wait {
			return pause(decision)
		}
		return CSVRevision{}, err
	}
	args := rev.proposal(s)
	hash, err := mutationHash("PROPOSE", args)
	if err != nil || hash != rev.RequestHash {
		return CSVRevision{}, ErrKeyReuse
	}
	stopTarget := func(err error) (CSVRevision, error) {
		next := rev.stoppedTarget(targetProofStop(err))
		return next, save(next)
	}
	// A negative receipt closes this dispatch, not the command. Persist
	// that fact before touching the body or starting another admission.
	absent := func() (CSVRevision, error) {
		rev.State, rev.Delivery = CSVPrepared, DeliveryPrepared
		rev.DispatchOpen, rev.EarlierUnknown, rev.Continuation = false, false, nil
		rev.answered()
		rev.Attempts++
		rev.Due = time.Time{}
		return persist()
	}
	if rev.State == CSVUncertain && rev.ServiceWait && !rev.DispatchOpen && liveCSV(s.CSV) && rev.Reading != nil {
		next, decision, obs, e := c.settle(ctx, i, sum, s, rev)
		if e != nil {
			return failure(e, obs)
		}
		rev = next
		if decision.Valid() {
			return pause(decision)
		}
		saved, e := refused()
		if e == nil && rev.State == "HELD" {
			e = ErrConflict
		}
		return saved, e
	}
	if rev.State == CSVPrepared {
		if rev.RefreshedBy != "" && ctx.Value(targetWorkerKey{}) == nil {
			return rev, nil
		}
		var frozen RowModel
		if json.Unmarshal(rev.Basis, &frozen) != nil {
			return CSVRevision{}, ErrProfile
		}
		local := frozen.hasLocalKey()
		if local && (!s.CSV.allowsLocal() || len(frozen.Plan.Leaves) != len(items) || validateLocalPlan(previewObject(rev.Basis)) != nil) {
			return CSVRevision{}, ErrLocalKeyInvalid
		}
		review := rev.MeaningOffers != nil
		if review {
			items, err = d.deliveryMeanings(items, rev, frozen)
			if err != nil {
				return CSVRevision{}, err
			}
		}
		proposals := rev.proposedFields()
		used := make([]TableReviewItem, 0, len(items))
		for n, item := range items {
			if n < len(frozen.Plan.Leaves) && frozen.Plan.Leaves[n].Target["propertyIri"] == csvListIdentifier && frozen.Plan.Roots["dataset"] == csvDataset {
				leaf := frozen.Plan.Leaves[n]
				if item.Ordinal != n || item.Name != leaf.Field {
					return CSVRevision{}, ErrProfile
				}
				if leaf.NativeList != nil && leaf.NativeList.Kind == "LIST" {
					continue
				}
			}
			if local || review {
				leaf := frozen.Plan.Leaves[n]
				if item.Ordinal != n || item.Name != leaf.Field {
					return CSVRevision{}, ErrProfile
				}
				if leaf.Target["role"] == "LOCAL_KEY" || leaf.Action != "INCLUDE" {
					continue
				}
			}
			if proposals[item.Name] {
				v := item.Disposition
				if n >= len(frozen.Plan.Leaves) || item.Ordinal != n || frozen.Plan.Leaves[n].Field != item.Name || !v.hasMeaning() || v.MeaningOptions[0].TermRef != frozen.Plan.Leaves[n].Target["propertyIri"] {
					return rev, ErrConflict
				}
				if !review && v.Kind != "PUBLISHED" {
					continue
				}
			}
			item.Disposition = s.CSV.originalValue(item.Disposition)
			if item.Disposition.Kind == "NATIVE_KEY" {
				item.Disposition.Kind = "PUBLISHED"
			}
			if local || review {
				v := item.Disposition
				pub := v.Publication
				if v.Kind == "CODELIST" && v.Preferred != nil && v.Preferred.Codelist != nil {
					pub = v.Preferred.Codelist.Property
				}
				if v.Kind != "PUBLISHED" && v.Kind != "CODELIST" || pub == nil || pub.SemanticID != frozen.Plan.Leaves[n].Target["propertyIri"] || !s.CSV.accepts(*pub) {
					return CSVRevision{}, ErrProfile
				}
			} else if item.Disposition.Kind != "PUBLISHED" && item.Disposition.Kind != "CODELIST" {
				continue
			}
			used = append(used, item)
		}
		worker := BatchWorker{Service: c.Service, Manifest: c.Manifest}
		_, err = worker.verifyTableMapping(ctx, i, sum, d, used, rev.Verified, func(key string) error {
			rev.Verified, rev.ConsecutiveFailures = append(slices.Clone(rev.Verified), key), 0
			_, e := persist()
			return e
		})
		if errors.Is(err, ErrCSVShape) {
			rev.refuse(ErrCSVShape.Error())
			return persist()
		}
		var unverified *csvUnverifiableTerm
		if rev.RefreshedBy != "" && rev.unsentMeanings() && (errors.Is(err, ErrProfile) || errors.Is(err, ErrTableAssessmentExpired) || errors.As(err, &unverified)) {
			return stopTarget(err)
		}
		if errors.As(err, &unverified) && rev.Reading != nil && !rev.DispatchOpen && !rev.EarlierUnknown {
			rev.refuse(CSVTermUnverifiable)
			key := csvCommandKey([]any{CSVTermUnverifiable, s.ID, rev.CommandKey, unverified.term})
			j := newCSVTerms(CSVCommand{AnalysisID: s.ID, CommandKey: key, Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: *rev.Reading}, s.CSV.Pin, rev.Started, rev.Attempts)
			j.restoreRevision(rev)
			j.resumeCatalog(rev.CatalogBudgets, s.CSV.Pin)
			j.Serial, j.Index, j.RowClass, j.Unverifiable = 1, unverified.ordinal, d.RowClass.ClassRef, unverified.term
			if unverified.ordinal < 0 || !slices.Contains(i.Scopes, "ouf.semantic.search") {
				j.transitionTerms(noFit)
			} else {
				j.CatalogDiscovery = true
			}
			rev.Terms = j
			if _, e := persist(); e != nil {
				return CSVRevision{}, e
			}
			return j.progress(d), nil
		}
		if err != nil && !errors.Is(err, errCSVPublicationGone) {
			return failure(err, orchestration.OwnerObservation{})
		}
	}
	// Just one fresh pin after the read-only checks, including on resume.
	verifyErr := err
	// A receipt for an uncertain refresh is authoritative even if the
	// catalog has moved. A negative answer returns through PREPARED.
	if rev.State == CSVUncertain && rev.RefreshedBy != "" {
		err = c.csvAuthority(ctx, i, s)
	} else {
		err = c.checkCSV(ctx, i, s, sum)
	}
	if err != nil {
		if liveCSV(s.CSV) {
			err = propagationDelay(err)
		}
		// A changed pin invalidates the prepared basis. Only an unsent
		// proposal can be replaced without an owner receipt.
		if errors.Is(err, ErrTableAssessBindingStale) && rev.RefreshedBy != "" && rev.unsentMeanings() {
			return stopTarget(err)
		}
		if errors.Is(err, ErrTableAssessBindingStale) && liveCSV(s.CSV) && rev.Reading != nil && rev.State == CSVPrepared && !rev.DispatchOpen && !rev.EarlierUnknown {
			rev.refuse(TableAssessBindingStale)
			key := csvCommandKey([]any{"CSV_UNSENT", s.ID, rev.CommandKey, rev.BasisHash})
			rev.Terms = newCSVTerms(CSVCommand{AnalysisID: s.ID, CommandKey: key, Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: *rev.Reading}, s.CSV.Pin, rev.Started, rev.Attempts)
			rev.Terms.restoreRevision(rev)
			rev.Terms.resumeCatalog(rev.CatalogBudgets, s.CSV.Pin)
			rev.Terms.Serial = 1
			rev.Terms.RequireSuccessor = errors.Is(verifyErr, errCSVPublicationGone)
			rev.Terms.transitionTerms(reconcileTerms)
			if _, e := persist(); e != nil {
				return CSVRevision{}, e
			}
			return rev.Terms.progress(d), nil
		}
		return failure(err, orchestration.OwnerObservation{})
	}
	if verifyErr != nil {
		if rev.RefreshedBy != "" && rev.unsentMeanings() && errors.Is(verifyErr, errCSVPublicationGone) {
			return stopTarget(verifyErr)
		}
		return failure(verifyErr, orchestration.OwnerObservation{})
	}
	gate := orchestration.AttemptEvent{Operation: orchestration.ResumeProposal, PriorUnknown: rev.State == CSVUncertain, Bound: rev.Revision > 1 || rev.HasProposals() || liveCSV(s.CSV) && rev.Reading != nil, Reopening: rev.DispatchOpen, Clock: time.Now, Number: max(rev.sessionAttempts()+1, rev.Dispatches), Limit: MaxRetryAttempts, Timeout: csvDispatchLease, Deadline: rev.Deadline(s)}
	if s.CSV.Pin.CodelistV2() && rev.hasV2Proposal() || rev.ServiceWait || rev.RefreshedBy != "" {
		gate.Limit = 0
	}
	dispatch := orchestration.DecideAttempt(gate)
	action := dispatch.Action()
	query := rev.reconcileQuery(s)
	// A crash can precede admission. A lookup must never create the
	// missing attempt before a scoped negative receipt has been read.
	var result orchestration.Result
	var lookupErr error
	missing := false
	if action == orchestration.Lookup {
		result, lookupErr = c.csvRequest(ctx, i, sum, s.Epoch, csvReview, orchestration.RowPropose, args, rev.Dispatches, false, true, s.CSV.Pin)
		missing = errors.Is(lookupErr, orchestration.ErrAttemptNotFound)
	}
	if action == orchestration.ReadReceipt || missing {
		result, e := c.csvCall(ctx, i, sum, s.Epoch, csvRead, orchestration.RowReconcile, query, s.CSV.Pin)
		if e != nil {
			// A denial cannot establish absence. Only a scoped UNKNOWN
			// authorizes another dispatch of the original command.
			code := result.Observation.Code
			if result.Observation.Status == 403 && orchestration.SafeDenialReason(code, "") == "" && !errors.Is(e, orchestration.ErrServiceCredential) &&
				rev.Revision == 1 && rev.HasProposals() && !hasReaderProofs(rev.Basis) {
				return pause(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule}))
			}
			return failure(e, result.Observation)
		}
		e = rev.reconcile(s, result.Body)
		gate.Operation, gate.Err = orchestration.ProposalReceipt, e
		gate.Result.Observation = result.Observation
		gate.Result.Observation.Code, _ = previewObject(result.Body)["status"].(string)
		proof := orchestration.DecideAttempt(gate)
		switch proof.Action() {
		case orchestration.Accept:
			rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
			return refused()
		case orchestration.Wait:
			return pause(proof)
		case orchestration.Retry:
			if time.Now().Before(rev.ResendAt) {
				return pause(proof)
			}
			if rev.MeaningOffers != nil {
				return absent()
			}
		default:
			if proof.Diagnosis() == ErrCapacity {
				return pause(proof)
			}
			return CSVRevision{}, proof.Diagnosis()
		}
	}
	if rev.RefreshedBy != "" && (action != orchestration.Lookup || missing) && action != orchestration.Stop {
		if rev.TargetOrigin == nil || rev.TargetOrigin.MeaningTargets == nil || rev.TargetOrigin.MeaningTargets.RequestID != rev.CommandKey {
			return CSVRevision{}, ErrConflict
		}
		if err = c.currentTargets(ctx, i, sum, s, *rev.TargetOrigin); err != nil {
			return failure(err, orchestration.OwnerObservation{})
		}
	}
	if rev.HasProposals() && !manifest.CodelistEnabled() {
		return CSVRevision{}, ErrCSVVocabulary
	}
	now := time.Now().UTC()
	if action == orchestration.Stop {
		return pause(dispatch)
	}
	if rev.unsentMeanings() && liveCSV(s.CSV) {
		if n, old := rev.expiringProof(d, items, now); old != nil {
			err = c.renewDeliveryProof(ctx, i, sum, d, items[n], &rev, *old)
			if err == nil {
				return persist()
			}
			if ctx.Err() != nil {
				return CSVRevision{}, ctx.Err()
			}
			// A negative verdict is a completed assessment, not an outage.
			if errors.Is(err, errTargetIncompatible) {
				if rev.RefreshedBy != "" {
					return stopTarget(err)
				}
				err = ErrProfile
			}
			if decision := mandateDecision(err); decision.Action() == orchestration.Wait {
				return pause(decision)
			}
			if rev.RefreshedBy != "" && !errors.Is(err, orchestration.ErrUnauthorized) && !errors.Is(err, ErrScope) {
				return stopTarget(err)
			}
			return failure(err, orchestration.OwnerObservation{})
		}
	}
	if (action != orchestration.Lookup || missing) && ctx.Value(targetWorkerKey{}) != nil && shortDelegation(ctx) {
		return CSVRevision{}, errShortDelegation
	}
	// A crash can also occur after the local admission ledger has recorded
	// a response. Reopen that slot first. A recorded pre-effect rejection
	// remains a refusal across restarts.
	if action != orchestration.Lookup {
		// Reaching a new dispatch via ReadReceipt requires an authenticated
		// UNKNOWN for this command and request hash. The prior effect is ruled out.
		rev.EarlierUnknown = rev.State == CSVUncertain && action != orchestration.ReadReceipt
		rev.Dispatches++
	}
	if action != orchestration.Lookup {
		rev.answered()
	}
	rev.DispatchOpen = true
	rev.State, rev.Delivery = CSVUncertain, DeliveryUncertain
	rev.Reasons = nil
	// If the process disappears after this commit, wait out the attempt lease.
	rev.Due = now.Add(csvDispatchLease)
	if _, err = persist(); err != nil {
		return CSVRevision{}, err
	}
	err = lookupErr
	if action != orchestration.Lookup || missing {
		result, err = c.csvAttempt(ctx, i, sum, s.Epoch, csvReview, orchestration.RowPropose, args, rev.Dispatches, s.CSV.Pin)
	}
	rev.Due = time.Time{}
	if errors.Is(err, ErrCSVFileChanged) {
		return CSVRevision{}, err
	}
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{
		Operation: orchestration.Propose, Clock: time.Now, PriorUnknown: rev.EarlierUnknown,
		Reopening: head.DispatchOpen, Result: result, Err: passing(result, err),
	})
	rev.DispatchOpen = decision.State() == orchestration.Running
	if rev.unexplained(s, decision) {
		if !CSVCorrectable(decision.Observation().Code) {
			rev.Unexplained++
		}
		slog.Warn("CSV_PROPOSAL_WAITING", "cause", "UNEXPLAINED_REFUSAL", "status", decision.Observation().Status, "refusals", rev.Unexplained)
		rev.ServiceWait = true
		return pause(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule}))
	}
	switch decision.Action() {
	case orchestration.ReadReceipt:
		// The next pass reconciles this saved command and hash.
		return persist()
	case orchestration.Correct:
		code := decision.Code()
		if rev.HasProposals() && result.Problem != nil && result.Problem.Code == "CODELIST_ABSTAIN" {
			known, e := rev.boundProposals(s.CSV)
			if e != nil {
				return rev, e
			}
			refusal, e := abstention(result.Body, known, s.CSV.Pin.CodelistV2(), s.CSV.Pin.CodelistV3())
			if e != nil {
				return rev, e
			}
			if s.CSV.Pin.public() && !rev.matchesPublic(refusal.Summary) {
				return rev, ErrProfile
			}
			rev.CodelistSummaries = []CodelistSummary{refusal.Summary}
			rev.UnrecognizedColumns = c.readRefusedColumns(ctx, i, sum, s, rev, known)
			rev.refuse(ErrCSVVocabulary.Error())
			if err := rev.refusalContinuation(s.CSV.Pin, result.Body); err != nil {
				return CSVRevision{}, err
			}
			return persist()
		}
		reason := decision.Diagnosis().Error()
		if decision.Diagnosis() == orchestration.ErrCSVShape && CSVCorrectable(code) {
			reason = code
		}
		rev.refuse(reason)
		if err := rev.refusalContinuation(s.CSV.Pin, result.Body); err != nil {
			return CSVRevision{}, err
		}
		rev.keyReturned(reason, result.Body, d.ConfirmedKey, s.CSV)
		return refused()
	case orchestration.Wait:
		if decision.Uncertain() && head.DispatchOpen && result.AttemptState != "" && liveCSV(s.CSV) {
			// The slot is of an earlier step and its lease is over. The answer
			// may be at the owner, whatever this ledger still says.
			found, e := c.csvCall(ctx, i, sum, s.Epoch, csvRead, orchestration.RowReconcile, query, s.CSV.Pin)
			if e != nil {
				// The receipt service can impose its own Retry-After.
				// Keep the uncertain slot until the next permitted lookup.
				rev.DispatchOpen = true
				rev.Due = decision.Due()
				return failure(e, found.Observation)
			}
			e = rev.reconcile(s, found.Body)
			if e == nil {
				rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
				return refused()
			}
			if rev.RefreshedBy != "" {
				if result.AttemptState == "SUCCEEDED" {
					// Never release a successful slot on a contradictory read.
					rev.DispatchOpen = true
				} else if errors.Is(e, ErrUnavailable) && previewObject(found.Body)["status"] == "UNKNOWN" && !time.Now().Before(rev.ResendAt) {
					return absent()
				}
			}
		}
		if decision.CSVWait() == orchestration.CSVAdmission && decision.Uncertain() {
			// A running or inaccessible slot still belongs to this dispatch.
			rev.DispatchOpen = true
			return pause(decision)
		}
		if decision.Uncertain() && rev.Looks == 0 {
			rev.unanswered(time.Now().UTC(), decision)
			rev.checkDeadline(s)
			return persist()
		}
		if !decision.Uncertain() {
			rev.answered()
			rev.State, rev.Delivery = CSVPrepared, DeliveryPrepared
			if decision.AdmissionWait() {
				// The window refused this reservation before admission. Reuse
				// its number and idempotency key after the saved wait.
				rev.Dispatches--
			}
			if decision.Diagnosis() == orchestration.ErrCSVConfiguration {
				rev.Reasons = []string{orchestration.ErrCSVConfiguration.Error()}
			}
		}
		return pause(decision)
	case orchestration.Stop:
		if decision.Diagnosis() == orchestration.ErrAllRowsQuarantined {
			if err := rev.quarantine(s.CSV, decision.Observation().Code, result.Body); err != nil {
				return CSVRevision{}, err
			}
			return persist()
		}
		if diagnosis := decision.Diagnosis(); diagnosis != nil {
			err = diagnosis
		}
		if err == nil {
			err = &BatchMandateError{decision}
		}
		// A permanent rejection cannot authorize a different command. Keep
		// prior uncertainty even when the most recent request never left MCP.
		rev.stop(TableErrorCode(err))
		if !decision.Uncertain() {
			rev.Delivery = DeliveryPrepared
		}
		if _, e := persist(); e != nil {
			return CSVRevision{}, e
		}
		return rev, err
	case orchestration.Accept:
		// Owner evidence still has to match this proposal.
	default:
		return CSVRevision{}, ErrConflict
	}
	reply, err := rowCommandReply(result.Body, RowProgress{ModelID: s.CSV.ModelID, PracticeRef: s.CSV.Pin.PracticeRef, OwnerVersion: rev.OwnerVersion})
	if err != nil {
		return CSVRevision{}, err
	}
	if err = rev.accept(s, reply); err != nil {
		return CSVRevision{}, err
	}
	rev.ConsecutiveFailures = 0
	rev.TargetWaitSince, rev.TargetIncident = time.Time{}, false
	rev.VocabularyIncident = time.Time{}
	return persist()
}
