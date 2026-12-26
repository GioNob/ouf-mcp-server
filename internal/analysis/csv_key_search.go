package analysis

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
)

// keyIntent is what every key is for, whatever its title says.
const keyIntent = "identificativo"

// ErrCSVKeySearch reports that the plan waits for one more search of its key.
// The command left nothing else behind: the agent reads the draft, then
// proposes the same plan again.
var ErrCSVKeySearch = errors.New(CSVMeaningLookup)

// Only the plan tells which columns are the key, so a key without proposals is
// found out when the plan arrives. Its columns go through these states:
//
//	no proposal for the key -> searching (KeyFor = title) -> searched
//
// KeyFor stays, also through other words of the agent, so the search happens
// once for each column. A new catalog starts without it. The attempts of the
// agent are in the work of the column and in Asked, which never change here.

func columnTitle(item TableReviewItem) string {
	title := item.Name
	if item.Search.Intent != "" {
		title = item.Search.Intent
	}
	return tablePrefix(strings.TrimSpace(title), 256)
}

// keyed tells whether the last search of the column was the one for the key.
// Later words of the agent replace it.
func (s *csvColumnSearch) keyed(item TableReviewItem) bool {
	return s != nil && s.KeyFor != "" && s.KeyFor == columnTitle(item)
}

// keyIntents asks for the key by what it is for, in the question to Semantic
// only. The saved title and words of the column stay as they are.
func (p *CSVPipeline) keyIntents(items []TableReviewItem) []TableReviewItem {
	out := slices.Clone(items)
	for n := range out {
		if p.Columns[n].keyed(out[n]) {
			out[n].Search.Intent = keyIntent
		}
	}
	return out
}

// foundForKey selects a proposal that only the search of the key has found.
func (f csvCatalogFit) foundForKey() bool {
	return f.Search != nil && f.Search.Words == keyIntent
}

// adoptKeyWords is for an agent that asks for the words already used by the
// search of the key. The answer is known: it becomes that of the column.
func (s *csvColumnSearch) adoptKeyWords() {
	if !slices.ContainsFunc(s.Fits, csvCatalogFit.foundForKey) {
		return
	}
	var fits []csvCatalogFit
	for _, fit := range s.Fits {
		if fit.foundForKey() {
			search := *fit.Search
			search.Words = ""
			fit.Search = &search
			fits = append(fits, fit)
		}
	}
	s.Fits = fits
}

// openKeySearch prepares the search of every key column that has no proposal
// to offer. It returns nil when there is nothing left to try.
func (d TableDraft) openKeySearch(items []TableReviewItem, plan meaningPlan, now time.Time) *CSVPipeline {
	old := d.RowClass.Pipeline
	if d.Start.CSV.ColumnMeaningRule != columnRule || d.Terms != nil || d.RowClass.MeaningRetry != nil || old == nil || plan.offers == nil {
		return nil
	}
	p := *old
	p.Columns = maps.Clone(old.Columns)
	open := false
	for n, col := range plan.offers.Columns {
		s := old.Columns[n]
		if _, ok := plan.selected[n]; ok || col.Use != "KEY" || s == nil || s.Stage != 8 || s.KeyFor != "" {
			continue
		}
		title := columnTitle(items[n])
		if strings.EqualFold(NormalizeBatchIntent(title), keyIntent) {
			continue
		}
		next := *s
		next.KeyFor, next.Stage, next.Batch = title, 4, nil
		p.Columns[n] = &next
		open = true
	}
	if !open {
		return nil
	}
	p.Stage, p.Wave = 4, 0
	p.Retry = CSVMeaningRetry{Started: now, Due: now, Deadline: time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs).UTC()}
	return &p
}

// searchKey starts that search before the first card. From then on the person
// decides, and the columns sent back are already searched more widely.
func (c Coordinator) searchKey(ctx context.Context, scope Scope, sum string, d TableDraft, items []TableReviewItem, plan meaningPlan, prev *CSVRevision) error {
	save, ok := c.Store.(csvMeaningStore)
	if !ok || prev != nil {
		return nil
	}
	p := d.openKeySearch(items, plan, time.Now().UTC())
	if p == nil {
		return nil
	}
	d.RowClass.Pipeline, d.Items = p, nil
	if err := save.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
		return err
	}
	return ErrCSVKeySearch
}
