package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A delegated worker may follow an existing card and answer an explicit
// owner request. A chat read cannot start a second proposal.
type targetWorkerKey struct{}
type targetObservationKey struct{}

// CSVTargetWait is a read-only projection, never a saved owner state.
const CSVTargetWait = "CSV_TARGET_WAIT"
const CSVTargetStopped = "CSV_TARGET_STOPPED"

func (r CSVRevision) followCard() bool {
	if r.MeaningOffers == nil || r.Closed() {
		return false
	}
	switch r.State {
	case "VERIFYING", "IN_REVIEW", "PASS":
		return true
	case "CHANGES_REQUESTED":
		return r.MeaningTargets != nil && !r.TargetHeld
	case CSVPrepared, CSVUncertain:
		return r.RefreshedBy != ""
	}
	return false
}

func (c Coordinator) followTargets(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, r CSVRevision) (time.Time, error) {
	if wake := d.TargetWake; wake != nil && wake.StopReason != "" && wake.Serial == r.Serial && wake.Revision == r.Revision {
		return time.Time{}, nil
	}
	if !r.followCard() || !liveCSV(d.Start.CSV) || !d.Start.CSV.ReviewMeanings() || d.AdoptionPending || d.Reason != "" || d.Terms != nil {
		return time.Time{}, nil
	}
	if time.Now().Before(r.Due) {
		return r.Due, nil
	}
	if r.MeaningTargets == nil {
		observed, err := c.CSVStep(context.WithValue(ctx, targetWorkerKey{}, CSVTargetWake{PracticeRef: d.Start.CSV.Pin.PracticeRef, RequestID: r.wakeRequest(), Serial: r.Serial, Revision: r.Revision}), i, d.Start, nil)
		if err != nil || !observed.followCard() {
			return time.Time{}, err
		}
		due := observed.Due
		if observed.State == "IN_REVIEW" || observed.State == "PASS" {
			due = maxTime(due, time.Now().Add(5*time.Second))
		}
		return maxTime(time.Now(), due), nil
	}
	store := c.Store.(CSVStore)
	original := r
	save := func(next CSVRevision) (time.Time, error) {
		next.Serial++
		if err := store.SaveCSV(ctx, IdentityScope(i), sum, d, &original, next); err != nil {
			return time.Time{}, err
		}
		r, original = next, next
		if next.TargetHeld || next.MeaningTargets == nil {
			return time.Time{}, nil
		}
		return maxTime(time.Now(), next.Due), nil
	}
	fail := func(err error) (time.Time, error) {
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		// A saved wake may lose its short delegation between the two
		// mandate reads. Keep explicit owner refusals on the rights path.
		if ctx.Value(targetWorkerKey{}) != nil {
			var denied *orchestration.AuthorizationDeniedError
			if code, _ := wakeDenial(err); code != "" && !(errors.As(err, &denied) && denied.Owner && orchestration.OwnerDenial(denied.ReasonCode)) {
				return time.Time{}, err
			}
		}
		next := r
		cause := err
		if errors.Is(err, errTargetIncompatible) || errors.Is(err, errTargetCatalog) {
			cause = ErrProfile
		}
		decision := ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{}, cause, time.Now())
		if decision.Action() == orchestration.Wait {
			now := time.Now().UTC()
			next.pause(now, decision)
			return save(next)
		}
		next.TargetWaitSince, next.TargetIncident, next.Due = time.Time{}, false, time.Time{}
		var denied *orchestration.AuthorizationDeniedError
		if errors.As(err, &denied) && denied.Owner && orchestration.OwnerDenial(denied.ReasonCode) {
			next.TargetHeld, next.Reasons = true, []string{denied.ReasonCode}
		} else if next.TargetStop != "" {
			next.TargetHeld = true
		} else {
			next.TargetStop = "VERIFICATION_FAILED"
			switch {
			case errors.Is(err, errTargetIncompatible):
				next.TargetStop = "INCOMPATIBLE"
			case errors.Is(err, errTargetCatalog):
				next.TargetStop = "CATALOG_CHANGED"
			case errors.Is(err, orchestration.ErrUnauthorized), errors.Is(err, ErrScope):
				next.TargetHeld = true
			}
		}
		return save(next)
	}
	if err := c.csvAuthority(ctx, i, d.Start); err != nil {
		return fail(err)
	}
	if r.TargetStop != "" {
		return c.deliverTargetStop(ctx, i, sum, d, r, save, fail)
	}
	if err := c.currentTargets(ctx, i, sum, d.Start, r); err != nil {
		return fail(err)
	}
	pin, err := c.columnPin(ctx, i, sum, d.Start)
	if err != nil {
		return fail(err)
	}
	t := r.MeaningTargets
	if pin.Catalog.PublicationSetID != t.PublicationSetID {
		return fail(errTargetCatalog)
	}
	if d.RowClass.ClassRef != r.MeaningOffers.RowClassRef || len(items) != len(r.MeaningOffers.Columns) {
		return fail(ErrEpochChanged)
	}
	if !sameCSVPin(pin, d.Start.CSV.Pin) {
		// Check one proof per durable turn before switching the draft atomically.
		refresh, ok := c.Store.(csvCatalogStore)
		if !ok || !d.Start.CSVSuccessor(pin) || len(r.TargetFits) != 0 {
			return fail(ErrEpochChanged)
		}
		b := *d.Start.CSV
		b.Pin, b.PracticeVersion = pin, r.OwnerVersion
		next := r
		more, err := c.advanceReuse(ctx, i, sum, d, items, &next, b)
		if err != nil {
			r.TargetReuse = next.TargetReuse
			return fail(err)
		}
		if more {
			next.ConsecutiveFailures, next.Due = 0, time.Time{}
			next.TargetWaitSince, next.TargetIncident = time.Time{}, false
			return save(next)
		}
		d.CatalogCheck = &CSVCatalogCheck{TargetRequest: t.RequestID, TargetSerial: r.Serial, Ordinal: -1, Started: time.Now().UTC(), Rejected: d.RowClass.Pipeline.refusals()}
		d.RowClass = TableRowClass{ClassRef: d.RowClass.ClassRef}
		d.CatalogHash, d.Due = b.catalog(), time.Now().UTC()
		return d.Due.Add(time.Second), refresh.SaveCSVCatalogCheck(ctx, IdentityScope(i), sum, d, &b)
	}
	if n := len(r.TargetFits); n < len(t.Columns) {
		col := t.Columns[n]
		if col.Ordinal >= len(items) || items[col.Ordinal].Ordinal != col.Ordinal {
			return fail(ErrProfile)
		}
		fit, err := c.targetFit(ctx, i, sum, d, items[col.Ordinal], *r.Reading, col)
		if err != nil {
			return fail(err)
		}
		next := r
		next.TargetFits = append(slices.Clone(r.TargetFits), fit)
		next.ConsecutiveFailures, next.Due = 0, time.Time{}
		next.TargetWaitSince, next.TargetIncident = time.Time{}, false
		return save(next)
	}
	items = slices.Clone(items)
	if err := r.installTargets(&d, items); err != nil {
		return fail(err)
	}
	next, err := BuildCSV(d, items, *r.Reading, &r)
	if err != nil {
		return fail(err)
	}
	if !r.answersTargets(next) {
		return fail(ErrConflict)
	}
	next.Started = time.Now().UTC()
	next.Reading = r.Reading
	origin := r
	origin.TargetOrigin, origin.TargetFits, origin.TargetReuse = nil, nil, nil
	next.TargetOrigin = &origin
	next.KeyAsked, next.TermHistory, next.CatalogBudgets = r.KeyAsked, r.TermHistory, r.CatalogBudgets
	next.CommandKey, next.State, next.Delivery, next.Intent = t.RequestID, CSVPrepared, DeliveryPrepared, Digest(t)
	args := next.proposal(d.Start)
	if raw, e := json.Marshal(args); args == nil || e != nil || len(raw) > 2<<20 {
		return fail(ErrInvalid)
	}
	next.RequestHash, err = mutationHash("PROPOSE", args)
	if err != nil {
		return fail(err)
	}
	if err = c.currentTargets(ctx, i, sum, d.Start, r); err != nil {
		return fail(err)
	}
	return time.Now(), store.SaveCSV(ctx, IdentityScope(i), sum, d, &r, next)
}

// Check the practice independently of the catalog, including after a restart.
func (c Coordinator) currentTargets(ctx context.Context, i orchestration.Identity, sum string, s BatchStart, r CSVRevision) error {
	page, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, s.CSV.Pin, true)
	if err != nil {
		return err
	}
	if err = r.review(s.CSV.Pin, page.Body); err != nil {
		return err
	}
	if r.State != "CHANGES_REQUESTED" || r.MeaningTargets == nil || r.Closed() {
		return ErrConflict
	}
	return nil
}

func (c Coordinator) targetFit(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, reading CSVReading, col meaningTarget) (csvCatalogFit, error) {
	var zero csvCatalogFit
	b := d.Start.CSV
	pub := PublishedMatch{SemanticID: col.SemanticID, RevisionID: col.RevisionID, SemanticVersion: col.SemanticVersion, PublicationSetID: b.Pin.Catalog.PublicationSetID}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	args := csvObject{"semanticId": pub.SemanticID, "revisionId": pub.RevisionID, "publicationSetId": pub.PublicationSetID}
	exact, err := w.executeTableReview(ctx, i, sum, &d.Start, "semantic.get", args, "", ErrUnavailable, false)
	if err != nil {
		return zero, err
	}
	if !b.published(exact.Body, pub, "PROPERTY") {
		return zero, ErrProfile
	}
	w.csvTermDetail = true
	detail, err := w.executeTableReview(ctx, i, sum, &d.Start, "semantic.get", args, "", ErrUnavailable, false)
	if err != nil {
		return zero, err
	}
	var term csvCatalogTerm
	if !ValidEvidenceJSON(detail.Body) || json.Unmarshal(detail.Body, &term) != nil || !samePublication(&pub, new(term.publication())) || !term.literal() || !term.Definition.termDetails.valid() || term.Status != "ACTIVE" || !term.reviewable() {
		return zero, ErrProfile
	}
	source := term.option()
	if term.Definition.Datatype != "" {
		source.RangeIRI = term.Definition.Datatype
	}
	target := tableTarget(item.Ordinal, d.RowClass.ClassRef, pub.SemanticID)
	target.Transform = b.csvTransform(item.Ordinal, source, reading.TextOnly(item) || term.Definition.VocabularyRef != "")
	in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: target}
	work := TableWorkItem{Ordinal: item.Ordinal, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}
	candidate, err := w.AssessTableTarget(ctx, i, sum, d, work, source, in)
	if err != nil {
		return zero, err
	}
	if candidate.Verdict == "INCOMPATIBLE" {
		return zero, errTargetIncompatible
	}
	if candidate.Verdict != "FIT" || !b.validTerms(candidate, &pub) || !b.completeTerms(candidate) || !slices.Equal(candidate.Path, target.Path) || term.Definition.VocabularyRef != "" && !candidate.requiresCodelist() {
		return zero, ErrProfile
	}
	var search csvColumnSearch
	m := term.meaning()
	search.addFit(candidate, m.Label, nil)
	if len(search.Fits) != 1 {
		return zero, ErrProfile
	}
	fit := search.Fits[0]
	fit.Description, fit.Generic = m.Definition, genericRowLabel(m.Label)
	return fit, nil
}

// Compile with the normal provisional selectors. Do not mark the old
// alternatives rejected, and never install a person's selection.
func (r CSVRevision) installTargets(d *TableDraft, items []TableReviewItem) error {
	if !r.targetsReady(*d) || d.RowClass.Pipeline.Pending() {
		return ErrConflict
	}
	p := newPipeline(*d, time.Now())
	if old := d.RowClass.Pipeline; old != nil {
		copy := *old
		copy.Columns = maps.Clone(old.Columns)
		if copy.Columns == nil {
			copy.Columns = map[int]*csvColumnSearch{}
		}
		p = &copy
	}
	p.Stage = 8
	for k, col := range r.MeaningTargets.Columns {
		n := col.Ordinal
		fit := r.TargetFits[k]
		pub := PublishedMatch{SemanticID: col.SemanticID, RevisionID: col.RevisionID, SemanticVersion: col.SemanticVersion, PublicationSetID: r.MeaningTargets.PublicationSetID}
		if n < 0 || n >= len(items) || items[n].Ordinal != n || fit.Candidate.TermRef != col.SemanticID || !time.Now().Before(fit.Candidate.ExpiresAt) || !d.Start.CSV.validTerms(fit.Candidate, &pub) || fit.Candidate.SubjectRef != d.RowClass.ClassRef || !slices.Equal(fit.Candidate.Path, []string{col.SemanticID}) || !d.Start.CSV.completeTerms(fit.Candidate) || fit.Candidate.Verdict != "FIT" || fit.Candidate.AssessmentBinding != tableAssessmentBinding(d.Start, p.Root, d.CatalogHash) {
			return ErrProfile
		}
		item := items[n]
		s := &csvColumnSearch{Stage: 8, Reached: 4, Intent: csvIntent(item)}
		if old := p.Columns[n]; old != nil {
			*s = *old
			s.Fits = slices.Clone(old.Fits)
		} else if v := item.Disposition; v.hasMeaning() && v.Preferred != nil {
			s.addFit(*v.Preferred, v.MeaningOptions[0].Label, nil)
		}
		s.Fits = slices.DeleteFunc(s.Fits, func(f csvCatalogFit) bool { return slices.Equal(f.Candidate.Path, fit.Candidate.Path) })
		for k := range s.Fits {
			s.Fits[k].Requested = false
		}
		fit.Requested = true
		s.Fits = slices.Insert(s.Fits, 0, fit)
		s.Refused, s.Cause = nil, ""
		p.Columns[n] = s
		items[n].Disposition = s.disposition(item)
	}
	d.RowClass.Pipeline = p
	return nil
}

// ValidTargetProposal is checked again by the durable store under the
// draft lock, including the proposal key used for reconciliation.
func (r CSVRevision) ValidTargetProposal(d TableDraft, next CSVRevision) bool {
	return r.targetsReady(d) && r.TargetStop == "" && r.answersTargets(next) && next.RefreshedBy == next.CommandKey && next.Intent == Digest(r.MeaningTargets) && next.TargetOrigin != nil && next.TargetOrigin.Serial == r.Serial && next.TargetOrigin.BasisHash == r.BasisHash && Digest(next.TargetOrigin.MeaningTargets) == Digest(r.MeaningTargets)
}

func (r CSVRevision) answersTargets(next CSVRevision) bool {
	if r.MeaningTargets == nil || next.RefreshedBy != r.MeaningTargets.RequestID || next.MeaningOffers == nil || next.MeaningOffers.PublicationSetID != r.MeaningTargets.PublicationSetID || next.MeaningReview == nil || next.MeaningReview.Settled {
		return false
	}
	if manifest.ExternalDiscoveryEnabled() {
		if !next.MeaningReview.Valid() || next.MeaningReview.Total != len(next.MeaningOffers.Columns) {
			return false
		}
	} else if next.MeaningReview.Confirmed != 0 {
		return false
	}
	for _, col := range r.MeaningTargets.Columns {
		if col.Ordinal < 0 || col.Ordinal >= len(next.MeaningOffers.Columns) || !slices.ContainsFunc(next.MeaningOffers.Columns[col.Ordinal].Options, func(option meaningOption) bool {
			leaf := previewObject(option.Leaf)
			return propertyTarget(leaf)["propertyIri"] == col.SemanticID && leaf["dataAccessLabel"] == "RESTRICTED"
		}) {
			return false
		}
	}
	return true
}

var errTargetIncompatible = errors.New("INCOMPATIBLE")
var errTargetCatalog = errors.New("CATALOG_CHANGED")

// A stop owns the same request as the positive proposal. SaveCSV compares
// the serial under the draft lock before we can spend a transport attempt.
// Every pass, including after a lost response, starts with a practice read.
func (c Coordinator) deliverTargetStop(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, r CSVRevision, save func(CSVRevision) (time.Time, error), fail func(error) (time.Time, error)) (time.Time, error) {
	s := d.Start
	pin := s.CSV.Pin
	t := r.MeaningTargets
	if !orchestration.ValidTargetStop(r.TargetStop) {
		return time.Time{}, ErrConflict
	}
	page, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, pin, true)
	if err != nil {
		return fail(err)
	}
	var state struct {
		State, ChallengeID string
		Version, Revision  int64
		MeaningTargets     json.RawMessage
	}
	if !ValidEvidenceJSON(page.Body) || json.Unmarshal(page.Body, &state) != nil {
		return fail(ErrProfile)
	}
	if state.State == "IN_REVIEW" && r.TargetDispatches > 0 && state.Version > r.OwnerVersion && state.Revision == t.OriginRevision && state.MeaningTargets == nil {
		// A successful POST alone never supplies a public link. Adopt the
		// replacement only through the usual scoped receipt and basis checks.
		next := r
		next.TargetRequest, next.TargetReplacementVersion = t.RequestID, r.OwnerVersion+1
		next.MeaningTargets = nil
		next.TargetFits, next.TargetReuse = nil, nil
		if err = next.review(pin, page.Body); err != nil {
			return fail(err)
		}
		expired := next.ChallengeRenewable && r.TargetReplacement != "" && state.ChallengeID == r.TargetReplacement && state.Version == next.TargetReplacementVersion
		if next.Revision != r.Revision || next.BasisHash != r.BasisHash || r.Receipt == "" || next.Receipt != r.Receipt || next.ReviewURL == "" && !expired {
			return fail(ErrConflict)
		}
		if err = c.csvAuthority(ctx, i, s); err != nil {
			return fail(err)
		}
		next.Due, next.TargetWaitSince, next.TargetIncident, next.ConsecutiveFailures = time.Time{}, time.Time{}, false, 0
		return save(next)
	}
	current := r
	if err = current.review(pin, page.Body); err != nil {
		return fail(err)
	}
	if current.State != "CHANGES_REQUESTED" || current.OwnerVersion != r.OwnerVersion || r.TargetReplacement != "" || current.Closed() {
		return fail(ErrConflict)
	}
	if err = c.csvAuthority(ctx, i, s); err != nil {
		return fail(err)
	}
	args := csvObject{"practiceRef": pin.PracticeRef, "analysisId": s.CSV.ModelID, "batchId": s.ID, "expectedVersion": r.OwnerVersion,
		"commandKey": t.RequestID, "originRevision": t.OriginRevision, "originBasisHash": t.OriginBasisHash, "targetStop": r.TargetStop}
	next := r
	next.TargetDispatches++
	next.Due = time.Now().UTC().Add(csvDispatchLease)
	if _, err = save(next); err != nil {
		return time.Time{}, err
	}
	next.Serial++
	result, err := c.csvRequest(ctx, i, sum, s.Epoch, csvReview, orchestration.RowPropose, args, next.TargetDispatches, false, false, pin)
	if err != nil || result.Problem != nil || result.Replay || result.Observation.Status != 200 {
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, Result: result, Err: passing(result, err)})
		if decision.Action() == orchestration.Wait {
			return fail(&BatchMandateError{decision})
		}
		if errors.Is(decision.Diagnosis(), orchestration.ErrUnauthorized) {
			return fail(decision.Diagnosis())
		}
		if decision.Action() == orchestration.ReadReceipt {
			return next.Due, nil
		}
		return fail(ErrConflict)
	}
	var receipt struct{ State, Owner, TargetStop, RequestID, ReplacementChallengeID string }
	_, ok := closedFields(result.Body, "state", "requestId", "owner", "targetStop", "replacementChallengeId")
	if !ok || !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &receipt) != nil || receipt.State != "TARGET_STOPPED" || receipt.Owner != "HUMAN_THS" || receipt.RequestID != t.RequestID || receipt.TargetStop != r.TargetStop || !CanonicalUUID(receipt.ReplacementChallengeID) {
		// The effect may already be committed. Reconcile from the practice.
		return next.Due, nil
	}
	next.TargetReplacement, next.Due = receipt.ReplacementChallengeID, time.Time{}
	return save(next)
}
