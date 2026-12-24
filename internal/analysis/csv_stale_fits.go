package analysis

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// renewedFit is the new proof of one meaning that the search had found for a
// column. No candidate means that Semantic no longer confirms it.
type renewedFit struct {
	Ordinal   int
	Path      string
	Candidate *TableCandidate `json:",omitempty"`
}

// The card also offers the other meanings of a column, each with its own
// proof, and the person may have chosen one of them. A proposal refused for
// an outdated proof would be refused again for theirs, so they are examined
// too, one step each, after the preferred ones and before the journal closes.
func (j *CSVTerms) renewFits(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) (bool, error) {
	p := d.RowClass.Pipeline
	if !j.RenewAll || p == nil || !d.Start.CSV.ReviewMeanings() {
		return false, nil
	}
	for n, item := range items {
		search := p.Columns[n]
		if search == nil {
			continue
		}
		for _, fit := range search.Fits {
			c := fit.Candidate
			next := renewedFit{Ordinal: n, Path: meaningPathKey(c.TermRef, c.Path)}
			if slices.ContainsFunc(j.Renewed, func(r renewedFit) bool { return r.Ordinal == n && r.Path == next.Path }) {
				continue
			}
			fresh, ok := j.Refreshed[n]
			if !ok || meaningPathKey(fresh.TermRef, fresh.Path) != next.Path {
				var err error
				if fresh, err = j.renewFit(ctx, w, i, sum, d, item, c); err != nil {
					return false, err
				}
			}
			// The same admission as the search that found it.
			check := csvColumnSearch{}
			if fresh.sameReader(c) && sameDestination(fresh, c) {
				check.addFit(fresh, fit.Label, fit.Path)
			}
			if len(check.Fits) == 1 {
				next.Candidate = &fresh
			}
			j.Renewed = append(j.Renewed, next)
			return true, nil
		}
	}
	return false, nil
}

// renewFit returns no verdict when the definition moved or the candidate is no
// longer available. Every other failure keeps the column for the next attempt.
func (j *CSVTerms) renewFit(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, c TableCandidate) (TableCandidate, error) {
	source, in, err := j.assessmentOf(c, d, item.Ordinal, c.Path)
	if err != nil {
		return TableCandidate{}, err
	}
	col := TableWorkItem{Ordinal: item.Ordinal, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}
	fresh, err := w.AssessTableTarget(ctx, i, sum, d, col, source, in)
	if errors.As(err, new(definitionDiffers)) || errors.As(err, new(candidateExpired)) {
		return TableCandidate{}, nil
	}
	return fresh, err
}

// A renewed proof must describe the very same path, class by class.
func sameDestination(a, b TableCandidate) bool {
	return a.TermRef == b.TermRef && a.SubjectRef == b.SubjectRef && slices.Equal(a.Path, b.Path) &&
		slices.EqualFunc(a.Terms, b.Terms, func(x, y CSVTerm) bool { return x.SemanticID == y.SemanticID && x.Role == y.Role })
}

// installFits puts the new proofs in the search of the draft. A meaning that
// is no longer confirmed leaves the card, which then says it is not complete.
func (j CSVTerms) installFits(d *TableDraft) {
	if len(j.Renewed) == 0 || d.RowClass.Pipeline == nil {
		return
	}
	p := *d.RowClass.Pipeline
	p.Columns = maps.Clone(p.Columns)
	for _, r := range j.Renewed {
		old := p.Columns[r.Ordinal]
		if old == nil {
			continue
		}
		s := *old
		s.Fits = slices.Clone(old.Fits)
		k := slices.IndexFunc(s.Fits, func(f csvCatalogFit) bool {
			return meaningPathKey(f.Candidate.TermRef, f.Candidate.Path) == r.Path
		})
		switch {
		case k < 0:
			continue
		case r.Candidate == nil:
			s.Fits, s.Truncated = slices.Delete(s.Fits, k, k+1), true
		default:
			s.Fits[k].Candidate = *r.Candidate
		}
		p.Columns[r.Ordinal] = &s
	}
	d.RowClass.Pipeline = &p
}
