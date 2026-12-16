package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type CSVTermsStore interface {
	SaveCSVTerms(context.Context, Scope, string, TableDraft, CSVTerms) error
}

func (j CSVTerms) progress(d TableDraft) CSVRevision {
	state := "CSV_TERMS"
	if j.Stage == "HELD" {
		state = "HELD"
	}
	r := CSVRevision{State: state, Terms: &j, Started: j.Started, Attempts: j.Attempts, Due: j.Due, Revision: d.Revision, OwnerVersion: d.Start.CSV.PracticeVersion, BasisHash: "sha256:" + Digest([]any{j.Command.CommandKey, j.BatchID, j.Stage})}
	if j.Reason != "" {
		r.Reasons = []string{j.Reason}
	}
	return r
}

func (c Coordinator) csvTermsFailure(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, j CSVTerms, err error) (CSVRevision, error) {
	store, ok := c.Store.(CSVTermsStore)
	if !ok {
		return CSVRevision{}, ErrScope
	}
	decision := mandateDecision(err)
	if decision.Action() == orchestration.Wait {
		j.transitionTerms(pauseTerms)
		r := j.progress(d)
		r.pause(time.Now(), decision)
		r.checkDeadline(d.Start)
		j.Attempts, j.Due = r.Attempts, r.Due
		if r.State == "HELD" {
			j.transitionTerms(stopTerms)
			j.Reason = r.Reasons[0]
		}
	} else {
		j.transitionTerms(stopTerms)
		j.Reason = TableErrorCode(err)
	}
	j.Serial++
	return j.progress(d), store.SaveCSVTerms(ctx, IdentityScope(i), sum, d, j)
}

func (c Coordinator) csvTermsStep(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, j CSVTerms, prev *CSVRevision) (CSVRevision, error) {
	store, ok := c.Store.(CSVTermsStore)
	if !ok {
		return CSVRevision{}, ErrScope
	}
	s := d.Start
	persist := func() (CSVRevision, error) {
		j.Serial++
		return j.progress(d), store.SaveCSVTerms(ctx, IdentityScope(i), sum, d, j)
	}
	effect := j.transitionTerms(resumeTerms)
	if effect == returnProgress || orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Resume, SavedDue: j.Due}).Action() == orchestration.Wait {
		return j.progress(d), nil
	}
	j.Due = time.Time{}
	fail := func(err error) (CSVRevision, error) { return c.csvTermsFailure(ctx, i, sum, d, j, err) }
	end := j.progress(d).Deadline(s)
	gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Budget, Number: j.Attempts, Limit: MaxRetryAttempts, Deadline: end, Timeout: 3 * time.Second})
	if gate.Action() == orchestration.Stop {
		j.transitionTerms(stopTerms)
		j.Reason = gate.Code()
		return persist()
	}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	if err := VerifyTableMandate(ctx, s); err != nil {
		return fail(err)
	}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
	var err error
	switch effect {
	case readPin:
		var pin CSVPin
		pin, err = c.csvPin(ctx, i, s.Profile, s.Epoch, sum)
		if err != nil {
			if j.AwaitPin || j.RequireSuccessor || j.CheckPin {
				err = propagationDelay(err)
			}
			break
		}
		base := s
		if j.Pin != nil {
			b := *s.CSV
			b.Pin = *j.Pin
			base.CSV = &b
		}
		unchanged := sameCSVPin(pin, base.CSV.Pin)
		if !unchanged && !base.CSVSuccessor(pin) || j.RequireSuccessor && (unchanged || pin.Catalog == base.CSV.Pin.Catalog && pin.Generation == base.CSV.Pin.Generation) {
			return fail(ErrEpochChanged)
		}
		if j.AwaitPin && j.Pin != nil && sameCSVPin(pin, *j.Pin) {
			return fail(&BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})})
		}
		// The class worker may already have installed a successor while
		// the terms journal was in CHANGE. Its version still needs to
		// be matched to the local proposal before a new one is prepared.
		checkHead := !sameCSVPin(pin, s.CSV.Pin) || prev != nil && prev.OwnerVersion < s.CSV.PracticeVersion
		if j.Submitted == 0 && !checkHead && len(j.Missing) > 0 && !j.needsAssessment(items) {
			j.Pin = &pin
			j.transitionTerms(pinCurrent)
			break
		}
		version := s.CSV.PracticeVersion
		if checkHead {
			version, err = c.termsPracticeVersion(ctx, i, sum, d, pin, prev)
		}
		if err == nil {
			if version < j.OwnerVersion {
				return fail(ErrEpochChanged)
			}
			j.Pin, j.OwnerVersion = &pin, version
			// Persist a new logical operation before the first call. A retry in
			// ASSESS reuses this number, including after an admission replay.
			j.AssessmentRevision = max(d.Revision, j.AssessmentRevision) + 1
			j.transitionTerms(pinAssess)
		}
	case assessChoice:
		err = j.reassess(ctx, w, i, sum, d, items)
	case querySemantic, reconcileTerm:
		if j.Pin == nil {
			return fail(ErrProfile)
		}
		b := *s.CSV
		b.Pin = *j.Pin
		d.Start.CSV = &b
		d.CatalogHash = b.catalog()
		err = j.semantic(ctx, w, i, sum, d, items)
	default:
		return CSVRevision{}, ErrConflict
	}
	if err != nil {
		if errors.Is(err, ErrTableAssessmentExpired) && j.transitionTerms(expiredProof) == saveTerms {
			return persist()
		}
		if errors.Is(err, ErrTableAssessBindingStale) && j.transitionTerms(successor) == saveTerms {
			return persist()
		}
		return fail(err)
	}
	return persist()
}

// The ordinary ReadOwner rejection drops the Retry-After floor on Stop.
// Keep it available only to callers with independent publication evidence.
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

// Commit the owner's STALE observation against the old revision first.
// After a crash the same pin read can continue from that checkpoint.
func (c Coordinator) termsPracticeVersion(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, p CSVPin, prev *CSVRevision) (int64, error) {
	s := d.Start
	result, err := c.csvCall(ctx, i, sum, s.Epoch, csvRead, 0, csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}, p)
	if err != nil {
		return 0, err
	}
	var owner struct {
		State, BasisHash, SourceID, OnboardingVersionID, ProfileHash string
		Version, LockVersion                                         int64
		Revision                                                     *int64
		Next                                                         json.RawMessage
	}
	if json.Unmarshal(result.Body, &owner) != nil || owner.State != "STALE" || owner.Revision == nil ||
		owner.Version < s.CSV.PracticeVersion || owner.Version == s.CSV.PracticeVersion && !sameCSVPin(p, s.CSV.Pin) || owner.Version != owner.LockVersion || owner.ProfileHash != p.ProfileHash ||
		owner.SourceID != p.SourceID || owner.OnboardingVersionID != p.PracticeRef || !rowOwnerNext(owner.Next) {
		return 0, ErrConflict
	}
	// A refused pre-dispatch command has not consumed its owner revision.
	expected := int64(0)
	if prev != nil {
		expected = prev.NextRevision() - 1
	}
	if *owner.Revision != expected || prev != nil && owner.Version < prev.OwnerVersion {
		return 0, ErrConflict
	}
	if prev == nil || prev.State == CSVRefused {
		return owner.Version, nil
	}
	if owner.BasisHash != prev.BasisHash {
		return 0, ErrConflict
	}
	if prev.State == "STALE" {
		return owner.Version, nil
	}
	next := *prev
	if !CSVEditable(prev.State) || next.review(p, result.Body) != nil || next.State != "STALE" || next.OwnerVersion <= prev.OwnerVersion || next.Revision != prev.Revision || next.BasisHash != prev.BasisHash {
		return 0, ErrConflict
	}
	next.Serial++
	next.Due = time.Time{}
	if err = c.Store.(CSVStore).SaveCSV(ctx, IdentityScope(i), sum, d, prev, next); err != nil {
		return 0, err
	}
	return next.OwnerVersion, nil
}

func (j *CSVTerms) reassess(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) error {
	if j.Pin == nil {
		return ErrProfile
	}
	b := *d.Start.CSV
	b.Pin = *j.Pin
	d.Start.CSV = &b
	d.CatalogHash = b.catalog()
	for j.Index < len(items) && items[j.Index].Disposition.Kind == "EXCLUDE" {
		j.Index++
	}
	if j.Index == len(items) {
		return j.finishAssessment(d, items)
	}
	item := items[j.Index]
	old := item.Disposition.Preferred
	if old == nil {
		return ErrProfile
	}
	var pub PublishedMatch
	if json.Unmarshal(old.Published, &pub) != nil {
		return ErrProfile
	}
	for _, t := range slices.Concat(j.PreviousApprovals, j.Missing) {
		if t.SemanticID == old.TermRef && t.Approved {
			pub = PublishedMatch{SemanticID: t.SemanticID, RevisionID: t.RevisionID, SemanticVersion: t.Version}
		}
	}
	pub.PublicationSetID = b.Pin.Catalog.PublicationSetID
	in := old.AssessmentInput(d.AnalysisID, j.AssessmentRevision, item.Ordinal)
	path, err := j.path(item, nil)
	if err != nil {
		return err
	}
	in.Target.Path = path
	source := TableWorkOption{TermRef: old.TermRef, RequestID: old.Origin.RequestID, CandidateID: old.Origin.CandidateID}
	if b.accepts(pub) {
		source = TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}
		in.Candidate = TableCandidateRef{TermRef: pub.RevisionID}
	} else if j.Submitted > 0 {
		return ErrConflict
	}
	col := TableWorkItem{Ordinal: item.Ordinal, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}
	fresh, err := w.AssessTableTarget(ctx, i, sum, d, col, source, in)
	if err != nil {
		return err
	}
	if _, err = j.path(item, &fresh); err != nil || fresh.Verdict != "FIT" || j.Submitted > 0 && !b.completeTerms(fresh) {
		j.transitionTerms(noFit)
		return nil
	}
	j.Refreshed[j.Index] = fresh
	j.transitionTerms(fitChoice)
	return nil
}
