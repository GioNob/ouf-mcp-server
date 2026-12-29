package analysis

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A delegated worker may follow an existing card and answer an explicit
// owner request. A chat read cannot start a second proposal.
type targetWorkerKey struct{}
type targetObservationKey struct{}

func (r CSVRevision) followCard() bool {
	if r.MeaningOffers == nil || r.Closed() {
		return false
	}
	switch r.State {
	case "VERIFYING", "IN_REVIEW", "PASS":
		return true
	case "CHANGES_REQUESTED":
		return r.MeaningTargets != nil && r.TargetStop == ""
	case CSVPrepared, CSVUncertain:
		return r.RefreshedBy != ""
	}
	return false
}

func (c Coordinator) followTargets(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, r CSVRevision) (time.Time, error) {
	if !r.followCard() || !liveCSV(d.Start.CSV) || !d.Start.CSV.ReviewMeanings() || d.AdoptionPending || d.Reason != "" || d.Terms != nil {
		return time.Time{}, nil
	}
	if time.Now().Before(r.Due) {
		return r.Due, nil
	}
	if r.MeaningTargets == nil {
		observed, err := c.CSVStep(context.WithValue(ctx, targetWorkerKey{}, true), i, d.Start, nil)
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
	save := func(next CSVRevision) (time.Time, error) {
		next.Serial++
		if err := store.SaveCSV(ctx, IdentityScope(i), sum, d, &r, next); err != nil {
			return time.Time{}, err
		}
		if next.TargetStop != "" {
			return time.Time{}, nil
		}
		return maxTime(time.Now(), next.Due), nil
	}
	fail := func(err error) (time.Time, error) {
		if ctx.Err() != nil {
			return time.Time{}, ctx.Err()
		}
		next := r
		decision := ownerDecision(orchestration.ReadOwner, orchestration.OwnerObservation{}, err, time.Now())
		if decision.Action() == orchestration.Wait {
			now := time.Now().UTC()
			next.pause(now, decision)
			return save(next)
		}
		next.TargetStop = TableErrorCode(err)
		if next.TargetStop == "" {
			next.TargetStop = ErrConflict.Error()
		}
		return save(next)
	}
	if err := c.csvAuthority(ctx, i, d.Start); err != nil {
		return fail(err)
	}
	if err := c.currentTargets(ctx, i, sum, d.Start, r); err != nil {
		return fail(err)
	}
	pin, err := c.csvPin(ctx, i, d.Start.Profile, d.Start.Epoch, sum, d.Start)
	if err != nil {
		return fail(err)
	}
	t := r.MeaningTargets
	if pin.Catalog.PublicationSetID != t.PublicationSetID || d.RowClass.ClassRef != r.MeaningOffers.RowClassRef || len(items) != len(r.MeaningOffers.Columns) {
		return fail(ErrEpochChanged)
	}
	if !sameCSVPin(pin, d.Start.CSV.Pin) {
		// A change of set invalidates *all* old proofs. Only the existing
		// catalog worker can renew them. Never relabel a previous FIT.
		refresh, ok := c.Store.(csvCatalogStore)
		if !ok || !d.Start.CSVSuccessor(pin) || len(r.TargetFits) != 0 {
			return fail(ErrEpochChanged)
		}
		b := *d.Start.CSV
		b.Pin, b.PracticeVersion = pin, r.OwnerVersion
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
	origin.TargetOrigin, origin.TargetFits = nil, nil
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
	if r.MeaningTargets == nil || next.RefreshedBy != r.MeaningTargets.RequestID || next.MeaningOffers == nil || next.MeaningOffers.PublicationSetID != r.MeaningTargets.PublicationSetID || next.MeaningReview == nil || next.MeaningReview.Confirmed != 0 || next.MeaningReview.Settled {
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
