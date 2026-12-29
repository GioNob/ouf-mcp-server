package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type CSVTermRecovery struct {
	Actor, Reason, DecisionRef, Intent string
	PriorAttempts, Limit               int
	Started, Deadline                  time.Time
}

// Every stopped collection can resume. It starts again from the catalogue and
// reads the owner's outcome before any new effect. A permanent cause stops it
// again without sending anything.
// A human confirmation is tied to one stopped checkpoint. It cannot
// replace the proposal key, an admission, or a previous recovery session.
func (j CSVTerms) RecoveryKey() string {
	if j.Stage != "HELD" || !CanonicalUUID(j.Command.CommandKey) {
		return ""
	}
	return batchReviewKey(j.Command.CommandKey, Digest([]any{"CSV_TERMS_RESUME", j.Intent, j.Serial, j.Attempts}))
}

func (c Coordinator) resumeCSVTerms(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, cmd CSVCommand) (CSVRevision, error) {
	j := *d.Terms
	store, ok := c.Store.(CSVTermsStore)
	if !ok || i.ActorType != "HUMAN" || i.PrincipalID == "" || i.Delegation == "" || cmd.CommandKey != j.RecoveryKey() || cmd.ExpectedRevision != d.Revision {
		return CSVRevision{}, ErrScope
	}
	key, intent := cmd.CommandKey, cmd.intentHash(d.Start.CSV.Pin, true)
	cmd.CommandKey = j.Command.CommandKey
	// The confirmation repeats the plan already resolved for a local key.
	resolved := j.Command
	resolved.Action = "PROPOSE"
	if hash := cmd.intentHash(d.Start.CSV.Pin, true); hash != j.Intent && hash != resolved.intentHash(d.Start.CSV.Pin, true) {
		return CSVRevision{}, ErrKeyReuse
	}
	if err := VerifyTableMandate(ctx, d.Start); err != nil {
		return CSVRevision{}, err
	}
	now := time.Now().UTC()
	end := minTime(now.Add(batchBudget), time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs))
	j.Recoveries = append(slices.Clone(j.Recoveries), CSVTermRecovery{Intent: intent, Actor: i.PrincipalID, Reason: j.Reason, DecisionRef: key, PriorAttempts: j.Attempts, Limit: MaxRetryAttempts, Started: now, Deadline: end})
	j.transitionTerms(reconcileTerms)
	j.Serial++
	return j.progress(d), store.SaveCSVTerms(ctx, IdentityScope(i), sum, d, j)
}

type CSVTermsStore interface {
	SaveCSVTerms(context.Context, Scope, string, TableDraft, CSVTerms) error
}

func (j CSVTerms) progress(d TableDraft) CSVRevision {
	state := "CSV_TERMS"
	if j.Stage == "HELD" {
		state = "HELD"
	}
	r := CSVRevision{Recoveries: j.Recoveries, State: state, Terms: &j, Started: j.Started, Attempts: j.Attempts, ConsecutiveFailures: j.ConsecutiveFailures, ServiceWait: j.ServiceWait, Due: j.Due, Revision: d.Revision, OwnerVersion: d.Start.CSV.PracticeVersion, BasisHash: "sha256:" + Digest([]any{j.Command.CommandKey, j.BatchID, j.Stage})}
	r.fromTableDraft = true
	r.TableReviewID = d.ReviewID
	if scan := j.Recheck; j.Stage == "CONTEXT" && scan != nil && !scan.ChallengeEnd.IsZero() {
		// Only expose a verified live challenge, and keep the original clock.
		r.Terms = scan
		r.BasisHash = "sha256:" + Digest([]any{j.Command.CommandKey, scan.BatchID, scan.Stage})
	}
	if j.Reason != "" {
		r.Reasons = []string{j.Reason}
	}
	return r
}

func (j CSVTerms) budget(d TableDraft) orchestration.Decision {
	r := j.progress(d)
	limit := MaxRetryAttempts
	if j.ServiceWait {
		limit = 0
	}
	return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Budget, Number: r.sessionAttempts(), Limit: limit, Deadline: r.Deadline(d.Start), Timeout: 3 * time.Second})
}

// Slots are cumulative for one frozen command. Use a distinct local
// namespace only when a confirmed renewal is needed to cross the cap.
// Later renewals cannot change the identity of an existing admission.
func (j CSVTerms) reviewSlot(w *BatchWorker) error {
	number, session, ok := orchestration.CSVReviewSlot(j.Slot, len(j.Recoveries))
	if !ok {
		return ErrConflict
	}
	if session > 0 {
		w.csvReviewRecovery = j.Recoveries[session-1].DecisionRef
		if !CanonicalUUID(w.csvReviewRecovery) {
			return ErrConflict
		}
	}
	w.csvReviewAttempt = number
	return nil
}

func (c Coordinator) csvTermsFailure(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, j CSVTerms, err error) (CSVRevision, error) {
	store, ok := c.Store.(CSVTermsStore)
	if !ok {
		return CSVRevision{}, ErrScope
	}
	var stale *staleCSVPin
	pending := errors.Is(err, errCSVPredecessorPending)
	if pending || errors.As(err, &stale) || errors.Is(err, ErrTableAssessBindingStale) || errors.Is(err, ErrTableAssessmentExpired) || errors.Is(err, errTermsChanged) {
		if !pending && j.Active() {
			j.transitionTerms(reconcileTerms)
		}
		if stale != nil {
			err = propagationDelay(err)
		} else {
			err = &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})}
		}
	}
	decision := mandateDecision(err)
	// An immediate same-key retry must also cross a durable checkpoint.
	if decision.Action() == orchestration.Retry {
		decision = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: decision.Due()})
	}
	if decision.Action() == orchestration.Wait {
		j.transitionTerms(pauseTerms)
		r := j.progress(d)
		now := time.Now()
		looking := decision.CSVWait() == orchestration.CSVFailure && j.Effect.Sent && decision.Observation().Status < 400
		if !looking || !now.Before(j.Effect.ResendAt) {
			r.pause(now, decision)
		}
		if looking && r.State != "HELD" {
			r.Due = j.Effect.receiptDue(now, r.Due, decision)
		}
		r.checkDeadline(d.Start)
		j.Attempts, j.ConsecutiveFailures, j.ServiceWait, j.Due = r.Attempts, r.ConsecutiveFailures, r.ServiceWait, r.Due
		if r.State == "HELD" {
			j.transitionTerms(stopTerms)
			j.Reason = r.Reasons[0]
		}
	} else if j.LinkWork() || errors.Is(err, ErrConflict) || errors.Is(err, ErrEpochChanged) || errors.Is(err, ErrProfile) || errors.Is(err, orchestration.ErrAttemptBudget) {
		j.transitionTerms(stopTerms)
		j.Reason = TableErrorCode(err)
		if errors.Is(err, orchestration.ErrAttemptBudget) {
			j.Reason = orchestration.AttemptBudgetCode
		}
	} else {
		return CSVRevision{}, err
	}
	j.Serial++
	return j.progress(d), store.SaveCSVTerms(ctx, IdentityScope(i), sum, d, j)
}

func (c Coordinator) csvTermsStep(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, j CSVTerms, prev *CSVRevision) (CSVRevision, error) {
	store, ok := c.Store.(CSVTermsStore)
	if !ok {
		return CSVRevision{}, ErrScope
	}
	items = j.withLinked(items)
	if prev != nil {
		j.ReviewScope = prev.TableScope()
	}
	j.filterCatalog(items, j.ReviewScope)
	s := d.Start
	checkpoint := ctx
	persist := func() (CSVRevision, error) {
		j.Serial++
		return j.progress(d), store.SaveCSVTerms(checkpoint, IdentityScope(i), sum, d, j)
	}
	if j.Stage == "HELD" && j.Reason == orchestration.DiscoveryFrameWait && j.StoppedAt == "DISCOVERY" && j.Mirror != nil {
		// Keep the receipt and the same finite budget. Only the next
		// owner observation can establish that a new request is safe.
		j.Stage, j.StoppedAt, j.Reason = j.StoppedAt, "", ""
		return c.csvTermsFailure(checkpoint, i, sum, d, j, attemptFailure(maintenanceDecision(orchestration.OwnerObservation{At: time.Now(), Due: j.Due}), nil))
	}
	if j.Stage == "HELD" && j.Reason == unnamedCode {
		// A previous version stopped here on a fault that nobody had named.
		j.transitionTerms(reconcileTerms)
		j.ServiceWait, j.ConsecutiveFailures, j.Due = true, 0, time.Time{}
		return persist()
	}
	effect := j.transitionTerms(resumeTerms)
	watch := effect == returnProgress && j.WatchesCatalog(d.Revision) && slices.Contains(i.Scopes, "ouf.semantic.search")
	if effect == returnProgress && !watch {
		return j.progress(d), nil
	}
	fail := func(err error) (CSVRevision, error) {
		return c.csvTermsFailure(checkpoint, i, sum, d, j, err)
	}
	end := j.progress(d).Deadline(s)
	gate := j.budget(d)
	if gate.Action() == orchestration.Stop {
		j.transitionTerms(stopTerms)
		j.Reason = gate.Code()
		return persist()
	}
	if effect == finishCatalog {
		j.endLinkSearch()
		return persist()
	}
	if f := j.Frontier; f != nil && j.LinkWork() && j.Stage != "PIN" {
		if j.Index < 0 || j.Index >= len(items) {
			return fail(ErrProfile)
		}
		if !j.Command.Reading.requestsLink(items[j.Index]) && !f.DirectOnly {
			j.endLinkSearch()
			return persist()
		}
	}
	if orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: j.Due}).Action() == orchestration.Wait {
		return j.progress(d), nil
	}
	j.Due = time.Time{}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	if err := VerifyTableMandate(ctx, s); err != nil {
		return fail(err)
	}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
	if watch {
		pin, err := c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
		if err != nil {
			return fail(err)
		}
		base := s
		if j.Pin != nil {
			base = j.pinned(d).Start
		}
		previous := base.CSV.Pin
		if previous.SearchVersion() == pin.SearchVersion() {
			if j.ConsecutiveFailures == 0 {
				return j.progress(d), nil
			}
			j.ConsecutiveFailures = 0
			return persist()
		}
		if !base.CSVSuccessor(pin) {
			older := base
			binding := *base.CSV
			binding.Pin = pin
			older.CSV = &binding
			if older.CSVSuccessor(previous) {
				return fail(errTermsChanged)
			}
			return fail(ErrEpochChanged)
		}
		j.CatalogDiscovery = true
		j.transitionTerms(reconcileTerms)
		return persist()
	}
	frontier := j.Frontier
	started := time.Now()
	var err error
	switch effect {
	case readPin:
		var pin CSVPin
		pin, err = c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
		if err != nil {
			break
		}
		base := s
		if j.Pin != nil {
			b := *s.CSV
			b.Pin = *j.Pin
			base.CSV = &b
		}
		unchanged := sameCSVPin(pin, base.CSV.Pin)
		if !unchanged && !base.CSVSuccessor(pin) {
			older := base
			binding := *base.CSV
			binding.Pin = pin
			older.CSV = &binding
			if older.CSVSuccessor(base.CSV.Pin) {
				return fail(errTermsChanged)
			}
			return fail(ErrEpochChanged)
		}
		if j.RequireSuccessor && pin.Catalog == base.CSV.Pin.Catalog && pin.Generation == base.CSV.Pin.Generation || j.AwaitPin && j.Pin != nil && unchanged {
			return fail(errTermsChanged)
		}
		// The class worker may already have installed a successor while
		// the terms journal was in CHANGE. Its version still needs to
		// be matched to the local proposal before a new one is prepared.
		checkHead := j.Renew || !sameCSVPin(pin, s.CSV.Pin) || prev != nil && prev.OwnerVersion < s.CSV.PracticeVersion
		if j.Submitted == 0 && !checkHead && len(j.Missing) > 0 && !j.needsAssessment(items) {
			j.bindCatalog(base.CSV.Pin, pin)
			j.transitionTerms(pinCurrent)
			break
		}
		version := s.CSV.PracticeVersion
		if prev != nil {
			version = max(version, prev.OwnerVersion)
		}
		if checkHead {
			version, err = c.termsPracticeVersion(ctx, i, sum, d, pin, prev)
		}
		if err == nil {
			if version < j.OwnerVersion {
				return fail(errTermsChanged)
			}
			if j.Pending != "" {
				// Finish the old operation under its original immutable key. The
				// observed pin is installed only after the receipt is resolved.
				j.OwnerVersion = version
				j.transitionTerms(pinCurrent)
				break
			}
			j.bindCatalog(base.CSV.Pin, pin)
			j.OwnerVersion = version
			j.CatalogChanged = pin.SearchVersion() != s.CSV.Pin.SearchVersion()
			if j.CatalogChanged && slices.Contains(i.Scopes, "ouf.semantic.search") {
				j.CatalogDiscovery = j.CatalogDiscovery || slices.ContainsFunc(items, func(item TableReviewItem) bool {
					return csvCatalogSearchable(d, j.Command.Reading, item)
				})
			}
			// Persist a new logical operation before the first call. A retry in
			// ASSESS reuses this number, including after an admission replay.
			j.AssessmentRevision = max(d.Revision, j.AssessmentRevision) + 1
			j.transitionTerms(pinAssess)
		}
	case assessChoice:
		w.termsPinned = true
		err = j.reassess(ctx, w, i, sum, d, items)
	case walkCatalog, findMirrorLink:
		if j.Pin == nil || j.Index < 0 || j.Index >= len(items) {
			return fail(ErrProfile)
		}
		d = j.pinned(d)
		search := func(args csvObject) ([]csvCatalogTerm, error) {
			if !CanonicalUUID(j.Command.CommandKey) {
				return nil, ErrProfile
			}
			key := batchReviewKey(j.Command.CommandKey, Digest([]any{"CSV_CATALOG_SEARCH", s.ID, d.Revision, j.Serial, j.Stage, args}))
			return w.csvSearchCatalog(ctx, i, sum, d, args, key)
		}
		if effect == findMirrorLink {
			if slices.Contains(i.Scopes, "ouf.semantic.search") && j.needsRelationLabel() {
				err = j.lookupRelationLabel(search)
			} else {
				err = j.discoverCatalogRelation(ctx, w, i, sum, d)
			}
		} else {
			err = j.catalogSearchStep(d, items[j.Index], search)
		}
	case querySemantic, reconcileTerm:
		if j.Pin == nil {
			return fail(ErrProfile)
		}
		b := *s.CSV
		b.Pin = *j.Pin
		d.Start.CSV = &b
		d.CatalogHash = b.catalog()
		if j.Stage == "ADOPT" && j.RenewProof {
			w.termsPinned = true
			err = j.renewProof(ctx, w, i, sum, d, items)
		} else {
			before := j
			err = j.semantic(ctx, w, i, sum, d, items)
			if err == nil && !before.Effect.Sent && j.Effect.Sent && !j.Confirmed {
				return fail(&BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})})
			}
			if err == nil && before.Effect.Sent && !j.Effect.Sent && j.Slot > before.Slot {
				// The collection still shows the pre-command state. Start
				// the next observation at page one under the same slot.
				now := time.Now()
				if now.Before(before.Effect.ResendAt) {
					j = before
					j.discardPage()
					j.Due = j.Effect.receiptDue(now, j.Effect.ResendAt, orchestration.Decision{})
					if !j.Due.Before(end) {
						return fail(orchestration.ErrAttemptBudget)
					}
				} else {
					j.Effect.Looks, j.Effect.ResendAt = 0, time.Time{}
				}
				return persist()
			}
			if err == nil && !j.Effect.Sent {
				j.Effect.Looks, j.Effect.ResendAt = 0, time.Time{}
			}
		}
	default:
		return CSVRevision{}, ErrConflict
	}
	if err != nil {
		return fail(err)
	}
	if frontier != nil && (effect == walkCatalog || effect == findMirrorLink || effect == assessChoice) {
		j.worked(frontier, time.Since(started))
	}
	if effect != readPin && !j.Effect.Sent {
		j.ConsecutiveFailures = 0
	}
	return persist()
}

// The ordinary ReadOwner rejection drops the Retry-After floor on Stop.
// Only a typed version conflict can recover that floor.
type staleCSVPin struct {
	error
	due time.Time
}

func (e *staleCSVPin) Unwrap() error { return e.error }

func propagationDelay(err error) error {
	var stale *staleCSVPin
	if errors.As(err, &stale) {
		return &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: stale.due})}
	}
	return err
}

var errCSVPredecessorPending = errors.New("CSV_PREDECESSOR_NOT_VISIBLE")

// Commit the owner's STALE observation against the old revision first.
// After a crash the same pin read can continue from that checkpoint.
func (c Coordinator) termsPracticeVersion(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, p CSVPin, prev *CSVRevision) (int64, error) {
	s := d.Start
	result, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, p, s.CSV.ReviewMeanings())
	if err != nil {
		return 0, csvVersionError(result.Observation, err)
	}
	var owner struct {
		State, BasisHash, SourceID, OnboardingVersionID, ProfileHash string
		Version, LockVersion                                         int64
		Revision                                                     *int64
		Next                                                         json.RawMessage
	}
	if !csvDraftContinuation(result.Body, p) || json.Unmarshal(result.Body, &owner) != nil || owner.Revision == nil || owner.Version < 1 || owner.LockVersion < 1 || owner.ProfileHash != p.ProfileHash ||
		owner.SourceID != p.SourceID || owner.OnboardingVersionID != p.PracticeRef || !rowOwnerNext(owner.Next) {
		return 0, ErrConflict
	}
	// A refused pre-dispatch command has not consumed its owner revision.
	expected := int64(0)
	if prev != nil {
		expected = prev.NextRevision() - 1
	}
	// An empty practice snapshot cannot disprove a recorded correction.
	// Keep READY and reread the pin and practice. Only the exact predecessor
	// below can authorize the proposal. No Semantic proof has changed.
	if prev != nil && prev.State == "CHANGES_REQUESTED" && expected > 0 &&
		*owner.Revision == 0 && owner.BasisHash == "" && (owner.State == "DRAFT" || owner.State == "PINNED") &&
		owner.LockVersion == owner.Version && owner.Version <= prev.OwnerVersion && sameCSVPin(p, s.CSV.Pin) {
		return 0, errCSVPredecessorPending
	}
	if prev != nil && *owner.Revision >= 0 && *owner.Revision < expected && owner.Version <= prev.OwnerVersion {
		return 0, errTermsChanged
	}
	if *owner.Revision != expected || prev != nil && prev.State != CSVRefused && owner.BasisHash != prev.BasisHash {
		return 0, ErrConflict
	}
	if prev != nil && prev.State == CSVRefused {
		request := prev.Correction
		if request != nil && (request.Revision != expected || request.BasisHash != owner.BasisHash) {
			return 0, ErrConflict
		}
		active := request != nil && request.State == "CHANGES_REQUESTED" && request.OwnerVersion == owner.Version
		if active != (owner.State == "CHANGES_REQUESTED") {
			return 0, errTermsChanged
		}
	}
	same := sameCSVPin(p, s.CSV.Pin)
	if owner.Version != owner.LockVersion || owner.Version < s.CSV.PracticeVersion || !same && owner.Version == s.CSV.PracticeVersion || prev != nil && owner.Version < prev.OwnerVersion {
		return 0, errTermsChanged
	}
	if owner.State != "STALE" {
		draft := csvDraftState(owner.State, expected)
		current := prev != nil && owner.Version == prev.OwnerVersion && CSVEditable(owner.State) && (owner.State == prev.State || prev.State == CSVRefused)
		// The owner checks a card again without closing it. A correction
		// asked on that card starts from the pin of its last check.
		rechecked := current && s.CSV.ReviewMeanings() && owner.State == "CHANGES_REQUESTED"
		if !same && !rechecked || !draft && !current {
			return 0, errTermsChanged
		}
		if prev == nil || prev.State != CSVRefused {
			return owner.Version, nil
		}
	}
	if prev == nil {
		return owner.Version, nil
	}
	// Only an owner observation may advance the lock version. If another
	// writer won, the next PIN must use a fresh local snapshot as well.
	save := func(next CSVRevision) (int64, error) {
		next.Serial++
		err := c.Store.(CSVStore).SaveCSV(ctx, IdentityScope(i), sum, d, prev, next)
		if errors.Is(err, ErrConflict) {
			return 0, errTermsChanged
		}
		return next.OwnerVersion, err
	}
	if prev.State == CSVRefused {
		if prev.Delivery != DeliveryRefused || prev.DispatchOpen {
			return 0, ErrConflict
		}
		if owner.Version != prev.OwnerVersion {
			next := *prev
			next.OwnerVersion = owner.Version
			return save(next)
		}
		return owner.Version, nil
	}

	if prev.State == "STALE" {
		return owner.Version, nil
	}
	next := *prev
	if owner.Version == prev.OwnerVersion {
		return 0, errTermsChanged
	}
	if !CSVEditable(prev.State) || next.review(p, result.Body) != nil || next.State != "STALE" || next.OwnerVersion <= prev.OwnerVersion || next.Revision != prev.Revision || next.BasisHash != prev.BasisHash {
		return 0, ErrConflict
	}
	next.Due = time.Time{}
	return save(next)
}

func (j *CSVTerms) reassess(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) error {
	if j.Pin == nil {
		return ErrProfile
	}
	d = j.pinned(d)
	for j.Index < len(items) && !j.NeedsTerm(items[j.Index]) {
		j.Index++
	}
	if j.Index == len(items) {
		if more, err := j.renewFits(ctx, w, i, sum, d, items); more || err != nil {
			return err
		}
		next := *j
		if err := next.finishAssessment(d, items); err != nil {
			return err
		}
		// New drafts need a fresh pin. READY reads its own before the proposal.
		if next.Stage == "CONTEXT" {
			c := Coordinator{Service: w.Service, Manifest: w.Manifest}
			if err := c.checkCSV(ctx, i, d.Start, sum); err != nil {
				return err
			}
		}
		*j = next
		return nil
	}
	if j.Frontier != nil {
		return j.catalogAssessStep(d, items, func(trial CSVTerms, trialItems []TableReviewItem) (TableCandidate, bool, error) {
			return trial.assess(ctx, w, i, sum, d, trialItems, j.Index)
		})
	}
	item := items[j.Index]
	bad := item.Disposition.Preferred != nil && (item.Disposition.Preferred.TermRef == j.Unverifiable ||
		slices.ContainsFunc(item.Disposition.Preferred.Terms, func(term CSVTerm) bool { return term.SemanticID == j.Unverifiable }))
	if j.CatalogDiscovery && (bad || item.Disposition.Preferred == nil && csvCatalogSearchable(d, j.Command.Reading, item)) {
		j.beginCatalogSearch(d, item, items...)
		if !j.Command.Reading.requestsLink(item) {
			j.Frontier.DirectOnly = true
			j.Frontier.Seed = len(j.Frontier.Queries)
		}
		return nil
	}
	if !j.Command.Reading.requestsLink(item) && item.Disposition.Preferred == nil {
		j.transitionTerms(noFit)
		return nil
	}
	if options := d.linkedOptions(j.Command.Reading, items[j.Index]); len(options) > 0 {
		return j.tryLinked(d, items, options, func(trial []TableReviewItem) (TableCandidate, bool, error) {
			return j.assess(ctx, w, i, sum, d, trial, j.Index)
		})
	}
	fresh, fit, err := j.assess(ctx, w, i, sum, d, items, j.Index)
	if err != nil {
		return err
	}
	if !fit {
		if j.CatalogDiscovery && j.Command.Reading.requestsLink(item) {
			j.beginCatalogSearch(d, item, items...)
			return nil
		}
		j.transitionTerms(noFit)
		return nil
	}
	j.Refreshed[j.Index] = fresh
	j.acceptProperty(items, j.Index, fresh)
	return nil
}

// assessmentOf asks again for the proof of one destination, on the exact path
// given and on the publication that the current catalog holds.
func (j CSVTerms) assessmentOf(old TableCandidate, d TableDraft, ordinal int, path []string) (TableWorkOption, TableAssessInput, error) {
	var pub PublishedMatch
	if json.Unmarshal(old.Published, &pub) != nil {
		return TableWorkOption{}, TableAssessInput{}, ErrProfile
	}
	for _, t := range slices.Concat(j.PreviousApprovals, j.Missing) {
		if t.SemanticID == old.TermRef && t.Approved {
			pub = PublishedMatch{SemanticID: t.SemanticID, RevisionID: t.RevisionID, SemanticVersion: t.Version}
		}
	}
	b := d.Start.CSV
	pub.PublicationSetID = b.Pin.Catalog.PublicationSetID
	in := old.AssessmentInput(d.AnalysisID, j.AssessmentRevision, ordinal)
	in.Target.Path = path
	source := TableWorkOption{TermRef: old.TermRef, RequestID: old.Origin.RequestID, CandidateID: old.Origin.CandidateID}
	if b.accepts(pub) {
		source = TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}
		in.Candidate = TableCandidateRef{TermRef: pub.RevisionID}
	}
	return source, in, nil
}

func (j CSVTerms) pinned(d TableDraft) TableDraft {
	b := *d.Start.CSV
	b.Pin = *j.Pin
	d.Start.CSV = &b
	d.CatalogHash = b.catalog()
	return d
}

// renewProof replaces the expired receipt of the next term to adopt. The
// proofs of the other columns and the collected terms stay as they are.
func (j *CSVTerms) renewProof(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) error {
	if j.Index >= len(j.Missing) || j.Missing[j.Index].Ordinal >= len(items) {
		return ErrConflict
	}
	n := j.Missing[j.Index].Ordinal
	fresh, fit, err := j.assess(ctx, w, i, sum, d, items, n)
	if err != nil {
		return err
	}
	missing := slices.Clone(j.Missing)
	for k := j.Index; fit && k < len(missing); k++ {
		t := &missing[k]
		if t.Ordinal != n {
			continue
		}
		p := slices.IndexFunc(fresh.Terms, func(v CSVTerm) bool {
			return v.SemanticID == t.SemanticID && v.ArtifactType == t.ArtifactType && string(v.Published) == "null"
		})
		if fit = p >= 0; fit {
			t.AssessRef, t.BindingHash = fresh.Terms[p].AssessRef, fresh.Terms[p].BindingHash
		}
	}
	if !fit {
		// The evidence itself changed. Check every choice again.
		j.transitionTerms(reconcileTerms)
		return nil
	}
	if j.Refreshed == nil {
		j.Refreshed = map[int]TableCandidate{}
	}
	j.Refreshed[n], j.Missing, j.RenewProof = fresh, missing, false
	return nil
}

func (j *CSVTerms) assess(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, n int) (TableCandidate, bool, error) {
	var zero TableCandidate
	b := *d.Start.CSV
	item := items[n]
	old := item.Disposition.Preferred
	if old == nil {
		return zero, false, ErrProfile
	}
	path, err := j.path(item, nil)
	if err != nil {
		return zero, false, err
	}
	source, in, err := j.assessmentOf(*old, d, item.Ordinal, path)
	if err != nil {
		return zero, false, err
	}
	if source.Publication == nil && j.Submitted > 0 {
		return zero, false, ErrConflict
	}
	col := TableWorkItem{Ordinal: item.Ordinal, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}, CSVTextOnly: j.Command.Reading.TextOnly(item)}
	fresh, err := w.AssessTableTarget(ctx, i, sum, d, col, source, in)
	if errors.As(err, new(definitionDiffers)) {
		return zero, false, nil
	}
	if err != nil {
		return zero, false, err
	}
	_, err = j.path(item, &fresh)
	return fresh, err == nil && fresh.Verdict == "FIT" && (j.Submitted == 0 || b.completeTerms(fresh)), nil
}
