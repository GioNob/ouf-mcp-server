package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A prepared proposal already has an owner command key. Keep the proofs on
// that checkpoint, not in a second proposal or a new human selection.
type csvProofRenewal struct {
	Ordinal               int
	Previous, Ref, Detail string
}

func (r CSVRevision) unsentMeanings() bool {
	return r.State == CSVPrepared && r.Delivery == DeliveryPrepared && !r.DispatchOpen && !r.EarlierUnknown &&
		r.MeaningOffers != nil && r.Reading != nil
}

// As in CSVTerms.proven, a FIT checked in this pass remains evidence for
// this pin. Requiring simultaneous TTLs would starve a wide table. No ADOPT
// consumes these receipts. The practice, publication and mandate are fenced
// again before sending.
func (r CSVRevision) expiringProof(d TableDraft, items []TableReviewItem, now time.Time) (int, *TableCandidate) {
	needed := func(n int, c *TableCandidate) bool {
		return c != nil && c.Verdict == "FIT" && !now.Add(csvDispatchLease).Before(c.ExpiresAt) &&
			!slices.ContainsFunc(r.RenewedProofs, func(p csvProofRenewal) bool { return p.Ordinal == n && p.Previous == c.AssessRef })
	}
	for n, item := range items {
		if r.Reading.Fields[item.Name].Target != nil {
			continue
		}
		selected := item.Disposition.Preferred
		if needed(n, selected) {
			return n, selected
		}
		// The requested choice can be an alternative on the card.
		if p := d.RowClass.Pipeline; p != nil && p.Columns[n] != nil {
			for _, fit := range p.Columns[n].Fits {
				c := &fit.Candidate
				if selected != nil && sameDestination(*selected, *c) || !needed(n, c) {
					continue
				}
				for _, opt := range r.MeaningOffers.Columns[n].Options {
					if fit.Requested || slices.ContainsFunc(opt.Evidence, func(raw json.RawMessage) bool {
						return previewObject(raw)["ref"] == c.AssessRef
					}) {
						return n, c
					}
				}
			}
		}
	}
	return -1, nil
}

func (c Coordinator) renewDeliveryProof(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, r *CSVRevision, old TableCandidate) error {
	b := d.Start.CSV
	if !b.completeTerms(old) || old.AssessmentBinding != tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash) {
		return ErrProfile
	}
	// Typed readers bind the revision at OPEN. Until expiry, Semantic
	// would return the very same receipt under the renewal key.
	if old.Transform.typedCSV() && time.Now().Before(old.ExpiresAt) {
		return &BatchMandateError{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: old.ExpiresAt})}
	}
	// A new logical assessment, stable across retries of the same column.
	j := CSVTerms{AssessmentRevision: max(r.DraftRevision, r.AssessmentRevision) + 1}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	fresh, err := j.renewFit(ctx, w, i, sum, d, item, old)
	if err != nil {
		return err
	}
	if fresh.Verdict == "INCOMPATIBLE" {
		return errTargetIncompatible
	}
	if fresh.Verdict != "FIT" || !fresh.sameReader(old) || !sameDestination(fresh, old) || !b.completeTerms(fresh) {
		return ErrProfile
	}
	for n, term := range old.Terms {
		before, _ := b.livePublication(term.Published, term.SemanticID)
		after, _ := b.livePublication(fresh.Terms[n].Published, term.SemanticID)
		if !samePublication(before, after) {
			return errCSVPublicationGone
		}
	}
	if err = r.replaceProof(csvProofRenewal{item.Ordinal, old.AssessRef, fresh.AssessRef, fresh.receiptHash()}); err != nil {
		return err
	}
	r.RequestHash, err = mutationHash("PROPOSE", r.proposal(d.Start))
	return err
}

// Rebuild exactly the evidence that planLeaf emits and the hashes covering
// it. A locked column keeps its labels, order, path and all other evidence.
// CanAdvance repeats this transformation under the draft lock.
func (r *CSVRevision) replaceProof(p csvProofRenewal) error {
	if p.Ordinal < 0 || p.Ordinal >= len(r.MeaningOffers.Columns) || !CanonicalUUID(p.Previous) || !CanonicalUUID(p.Ref) || p.Ref == p.Previous || !ValidBatchHash(strings.TrimPrefix(p.Detail, "sha256:")) {
		return ErrProfile
	}
	id := fmt.Sprintf("assessment-%d", p.Ordinal)
	replace := func(e csvObject) bool {
		if e["id"] != id || e["ref"] != p.Previous || e["kind"] != "DECLARED" {
			return false
		}
		e["ref"], e["detail"] = p.Ref, p.Detail
		return true
	}
	basis := previewObject(r.Basis)
	evidence, err := indexedMeaningObjects(basis["evidence"])
	if err != nil {
		return err
	}
	if replace(evidence[id]) {
		r.Basis, err = json.Marshal(basis)
		if err != nil {
			return err
		}
		r.BasisHash, err = rowHash(basis)
		if err != nil {
			return err
		}
	}
	offers := *r.MeaningOffers
	offers.Columns = slices.Clone(offers.Columns)
	col := &offers.Columns[p.Ordinal]
	col.Options = slices.Clone(col.Options)
	replaced := false
	for k := range col.Options {
		opt := &col.Options[k]
		for n, raw := range opt.Evidence {
			e := previewObject(raw)
			if replace(e) {
				replaced = true
				opt.Evidence = slices.Clone(opt.Evidence)
				opt.Evidence[n], err = json.Marshal(e)
				if err != nil {
					return err
				}
				opt.OptionID, err = opt.hash()
				if err != nil {
					return err
				}
			}
		}
	}
	if !replaced {
		return ErrProfile
	}
	r.MeaningOffers = &offers
	r.MeaningOffersHash, err = meaningHash(&offers)
	r.RenewedProofs = append(slices.Clone(r.RenewedProofs), p)
	r.AssessmentRevision = max(r.DraftRevision, r.AssessmentRevision) + 1
	r.Due, r.ConsecutiveFailures = time.Time{}, 0
	return err
}

// Return the owner's original card to the existing stop worker. The local
// row still belongs to requestId, including the transport slots already used.
func (r CSVRevision) stoppedTarget(reason string) CSVRevision {
	next := *r.TargetOrigin
	next.CommandKey, next.Intent, next.RequestHash = r.CommandKey, r.Intent, r.RequestHash
	next.Serial, next.TargetStop, next.Due = r.Serial+1, reason, time.Time{}
	next.Attempts, next.Started, next.Dispatches = r.Attempts, r.Started, r.Dispatches
	return next
}

func targetProofStop(err error) string {
	switch {
	case errors.Is(err, errTargetIncompatible):
		return "INCOMPATIBLE"
	case errors.Is(err, ErrTableAssessBindingStale), errors.Is(err, errCSVPublicationGone):
		return "CATALOG_CHANGED"
	}
	return "VERIFICATION_FAILED"
}
