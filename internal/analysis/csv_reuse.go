package analysis

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type previousProof struct {
	Ref  string `json:"assessRef"`
	Hash string `json:"bindingHash"`
}
type proofBasis struct {
	PublicationSetID, CatalogHash, RevisionID            string
	ProfileHash, TransformHash, PathHash, VocabularyHash string
}
type proofReuse struct {
	PreviousProof       previousProof
	Origin, Destination proofBasis
	Reusable            bool
	Reason              string
}

func (u proofReuse) matches(old TableCandidate, pub PublishedMatch, from, to RowCatalog) bool {
	a, b := u.Origin, u.Destination
	if !u.Reusable || u.Reason != "UNCHANGED" || u.PreviousProof != (previousProof{old.AssessRef, old.BindingHash}) ||
		a.PublicationSetID != from.PublicationSetID || b.PublicationSetID != to.PublicationSetID ||
		a.CatalogHash != from.Hash || b.CatalogHash != to.Hash || a.RevisionID != pub.RevisionID {
		return false
	}
	a.PublicationSetID, a.CatalogHash = b.PublicationSetID, b.CatalogHash
	if a != b {
		return false
	}
	for _, h := range []string{a.ProfileHash, a.TransformHash, a.PathHash, a.VocabularyHash} {
		if !ValidBatchHash(strings.TrimPrefix(h, "sha256:")) {
			return false
		}
	}
	return true
}

// Cursor counts proofs, including refusals. Keep the transport admission for
// the current proof so a restart reconciles the very same assessment.
type targetReuseProgress struct {
	Pin          string
	Cursor, Slot int
	Admissions   csvAdmissions
	Fits         map[string]TableCandidate
}

func (r CSVRevision) reuseAdvanced(next CSVRevision) bool {
	p := next.TargetReuse
	if p == nil || next.TargetStop != "" || r.TargetStop != "" {
		return false
	}
	if r.TargetReuse == nil || r.TargetReuse.Pin != p.Pin {
		return p.Cursor == 1
	}
	return p.Cursor == r.TargetReuse.Cursor+1
}

// The last proposal can have added alternatives to the fenced pipeline
// without writing a HUMAN choice to the table item.
func reuseChoices(row TableRowClass, item TableReviewItem) TableDisposition {
	if p := row.Pipeline; p != nil && item.Disposition.Kind != "EXCLUDE" {
		if search := p.Columns[item.Ordinal]; search != nil && len(search.Fits) > 0 {
			copy := *search
			// As in meaningChoices, a receipt renewed by the terms journal
			// supersedes the earlier one only for the identical path.
			if fresh := item.Disposition.Preferred; fresh != nil && item.Disposition.hasMeaning() {
				copy.Fits = slices.Clone(search.Fits)
				for k, f := range copy.Fits {
					if f.Candidate.TermRef == fresh.TermRef && slices.Equal(f.Candidate.Path, fresh.Path) {
						copy.Fits[k].Candidate = *fresh
					}
				}
			}
			return copy.disposition(item)
		}
	}
	return item.Disposition
}

func reuseSelector(item TableReviewItem, c TableCandidate) string {
	return Digest([]any{item.Ordinal, c.AssessRef, c.BindingHash})
}

func (c Coordinator) advanceReuse(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, r *CSVRevision, b CSVBinding) (bool, error) {
	p := targetReuseProgress{Pin: Digest(b.Pin), Fits: map[string]TableCandidate{}}
	if saved := r.TargetReuse; saved != nil && saved.Pin == p.Pin {
		p = *saved
		p.Fits = maps.Clone(saved.Fits)
	}
	n := 0
	for _, item := range items {
		v := reuseChoices(d.RowClass, item)
		if v.Kind == "EXCLUDE" || v.Preferred == nil {
			continue
		}
		for _, old := range append([]TableCandidate{*v.Preferred}, v.Alternatives...) {
			if old.Verdict != "FIT" || !CanonicalUUID(old.AssessRef) || !ValidBatchHash(old.BindingHash) {
				continue
			}
			n++
			if n <= p.Cursor {
				continue
			}
			r.TargetReuse = &p
			fresh, supported, err := c.reuseProof(ctx, i, sum, d, item, old, b, &p)
			if err != nil || !supported {
				return false, err
			}
			if fresh.Verdict == "FIT" {
				p.Fits[reuseSelector(item, old)] = fresh
			}
			p.Cursor++
			p.Slot, p.Admissions = 0, csvAdmissions{}
			return true, nil
		}
	}
	return false, nil
}

func (c Coordinator) reuseProof(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, old TableCandidate, b CSVBinding, p *targetReuseProgress) (TableCandidate, bool, error) {
	var zero TableCandidate
	before := d.Start.CSV
	pub, ok := before.livePublication(old.Published, old.TermRef)
	if !ok || pub == nil || !time.Now().Before(old.ExpiresAt) || !before.completeTerms(old) || old.SubjectRef != d.RowClass.ClassRef || old.AssessmentBinding != tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash) {
		return zero, true, nil
	}
	pub.PublicationSetID = b.Pin.Catalog.PublicationSetID
	in := old.AssessmentInput(d.AnalysisID, d.Revision, item.Ordinal)
	in.Candidate = TableCandidateRef{TermRef: pub.RevisionID}
	raw, tc, err := b.assessment(in, TableWorkOption{TermRef: old.TermRef, Publication: pub}, item.InvalidCount)
	if err != nil {
		return zero, true, nil
	}
	args := previewObject(raw)
	args["previousProof"] = previousProof{old.AssessRef, old.BindingHash}
	key := csvCommandKey([]any{TableAssess, args, previewObject(tc), d.Revision})
	start := d.Start
	start.CSV = &b
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	ctx = orchestration.WithColumnAssessment(ctx, &p.Slot)
	ctx = context.WithValue(ctx, columnAdmissionsKey{}, &p.Admissions)
	result, err := w.callTableReview(ctx, i, sum, &start, TableAssess, args, key, tc)
	if err != nil {
		if result.Decision.Action() == orchestration.Wait {
			return zero, true, &BatchMandateError{result.Decision}
		}
		switch result.Observation.Status {
		case 400, 422:
			return zero, false, nil
		case 404, 409:
			return zero, true, nil
		}
		return zero, true, err
	}
	if len(result.Body) > 65536 || !ValidEvidenceJSON(result.Body) {
		return zero, true, nil
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(result.Body, &fields) != nil {
		return zero, true, nil
	}
	rawReuse, ok := fields["reuse"]
	if !ok {
		return zero, false, nil
	}
	proof, closed := closedFields(rawReuse, "previousProof", "origin", "destination", "reusable", "reason")
	if !closed {
		return zero, true, nil
	}
	if _, ok := closedFields(proof["previousProof"], "assessRef", "bindingHash"); !ok {
		return zero, true, nil
	}
	for _, side := range []string{"origin", "destination"} {
		if _, ok := closedFields(proof[side], "publicationSetId", "catalogHash", "revisionId", "profileHash", "transformHash", "pathHash", "vocabularyHash"); !ok {
			return zero, true, nil
		}
	}
	var u proofReuse
	if json.Unmarshal(rawReuse, &u) != nil || !u.matches(old, *pub, before.Pin.Catalog, b.Pin.Catalog) {
		return zero, true, nil
	}
	delete(fields, "reuse")
	raw, _ = json.Marshal(fields)
	fresh := TableCandidate{TermRef: old.TermRef, SubjectRef: old.SubjectRef, Path: old.Path, Transform: old.Transform, Origin: in.Candidate, AssessmentBinding: tableAssessmentBinding(start, old.SubjectRef, b.catalog())}
	if !fresh.decodeAssessment(raw, &b, item.Ordinal, item.Name, pub, time.Now()) || fresh.Verdict != "FIT" || !b.completeTerms(fresh) || fresh.ExpiresAt.After(old.ExpiresAt) || fresh.AssessRef == old.AssessRef && before.Pin.Catalog != b.Pin.Catalog {
		return zero, true, nil
	}
	return fresh, true, nil
}

// Recheck the locked source and expiration at the pin switch. Carry only
// provisional choices and replace every reference with Semantic's new receipt.
func (r CSVRevision) ReusedDisposition(d TableDraft, item TableReviewItem, b CSVBinding, now time.Time) (TableDisposition, bool) {
	var out TableDisposition
	p := r.TargetReuse
	v := reuseChoices(d.RowClass, item)
	if p == nil || p.Pin != Digest(b.Pin) || v.Preferred == nil || (v.Kind != "CANDIDATE" && v.Kind != "PUBLISHED") {
		return out, false
	}
	start := d.Start
	start.CSV = &b
	for _, old := range append([]TableCandidate{*v.Preferred}, v.Alternatives...) {
		fresh, ok := p.Fits[reuseSelector(item, old)]
		if !ok || fresh.SubjectRef != old.SubjectRef || fresh.TermRef != old.TermRef || !slices.Equal(fresh.Path, old.Path) || fresh.Verdict != "FIT" || !now.Before(fresh.ExpiresAt) || fresh.ExpiresAt.After(old.ExpiresAt) || fresh.AssessmentBinding != tableAssessmentBinding(start, d.RowClass.ClassRef, b.catalog()) || !b.completeTerms(fresh) {
			continue
		}
		if out.Preferred == nil {
			out.Kind, out.ReasonCode, out.Preferred = "CANDIDATE", v.ReasonCode, &fresh
		} else {
			out.Alternatives = append(out.Alternatives, fresh)
		}
		for _, m := range v.MeaningOptions {
			if m.AssessRef == old.AssessRef {
				m.AssessRef = fresh.AssessRef
				out.MeaningOptions = append(out.MeaningOptions, m)
			}
		}
	}
	if out.Preferred == nil || len(out.MeaningOptions) != 1+len(out.Alternatives) {
		return TableDisposition{}, false
	}
	if len(out.MeaningOptions) == 1 {
		out.Publication, _ = b.livePublication(out.Preferred.Published, out.Preferred.TermRef)
		out = csvChoice(*out.Preferred, out.Publication, nil, out.MeaningOptions[0].CSVMeaningText, csvMeaningProvisional, provisionalReason)
	} else {
		out.ReasonCode = CSVMeaningRequired
	}
	return out, true
}
