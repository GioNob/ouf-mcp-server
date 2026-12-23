package analysis

import (
	"context"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Keep rejections with the search checkpoint, including when a national
// lookup hands control to the mandate worker. Never use review comments
// as search terms.
type meaningReopen struct {
	Version  int64
	Rejected map[int][]string
}

func (d TableDraft) meaningCorrection() bool {
	return d.Start.CSV.ReviewMeanings() && d.CSVState == "CHANGES_REQUESTED"
}

func (p *CSVPipeline) reopenMeanings(items []TableReviewItem, prev *CSVRevision) ([]TableReviewItem, bool, error) {
	if prev == nil || prev.State != "CHANGES_REQUESTED" || !prev.validOffers() || prev.MeaningOffers == nil || len(prev.MeaningOffers.Columns) != len(items) {
		return nil, false, ErrConflict
	}
	scope := prev.TableScope()
	if scope == nil || scope.grain {
		return items, true, nil
	}
	if p.Review == nil || p.Review.Version != prev.OwnerVersion {
		if p.Review != nil && p.Review.Version > prev.OwnerVersion {
			return nil, false, ErrConflict
		}
		review := &meaningReopen{Version: prev.OwnerVersion, Rejected: map[int][]string{}}
		for n, item := range items {
			if !scope.allows(n) {
				continue
			}
			rejected := slices.Clone(item.Search.RejectedMeanings)
			if p.Review != nil {
				rejected = append(rejected, p.Review.Rejected[n]...)
			}
			if old := p.Columns[n]; old != nil {
				for _, fit := range old.Fits {
					c := fit.Candidate
					if !rejectedMeaning(rejected, c.TermRef, c.Path) {
						rejected = append(rejected, meaningPathKey(c.TermRef, c.Path))
					}
				}
				if old.Frontier != nil {
					p.Journal.saveLinkBudget(old.Frontier)
				}
			}
			review.Rejected[n] = rejected
			p.Columns[n] = &csvColumnSearch{Stage: 5, Reached: 4, Intent: csvIntent(item)}
		}
		if len(review.Rejected) == 0 {
			return nil, false, ErrConflict
		}
		p.Stage, p.Review = 5, review
	}
	if !p.Pending() {
		return items, true, nil
	}
	items = slices.Clone(items)
	for n := range items {
		rejected, ok := p.Review.Rejected[n]
		if !ok {
			continue
		}
		items[n].Search.RejectedMeanings = slices.Concat(items[n].Search.RejectedMeanings, rejected)
		if v := items[n].Disposition; v.hasMeaning() || v.Kind == "EXCLUDE" {
			items[n].Disposition = TableDisposition{Kind: "OPEN"}
		}
	}
	return items, false, nil
}

func (p *CSVPipeline) refusals() map[int][]string {
	if p == nil || p.Review == nil {
		return nil
	}
	return p.Review.Rejected
}

// The collective search may prune already resolved columns. Only hand
// it the requested frontiers, retaining the shared catalog and budgets.
func (p *CSVPipeline) scopedStep(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, until time.Time) ([]int, error) {
	if !d.meaningCorrection() || p.Review == nil {
		return p.step(ctx, w, i, sum, d, items, until)
	}
	all := p.Columns
	p.Columns = map[int]*csvColumnSearch{}
	for n := range p.Review.Rejected {
		if col := all[n]; col != nil {
			p.Columns[n] = col
		}
	}
	changed, err := p.step(ctx, w, i, sum, d, items, until)
	for n := range p.Review.Rejected {
		delete(all, n)
	}
	for n, col := range p.Columns {
		all[n] = col
	}
	p.Columns = all
	return changed, err
}

// The draft revision and the owner version bind the one pending correction.
// No path, reading, or feedback text has to cross the chat boundary.
func meaningContinuation() CSVReading {
	return CSVReading{Grain: csvCitedGrain, Reason: "Riprendi la proposta con le colonne aggiornate.", Key: []string{"csvPlan"}}
}
