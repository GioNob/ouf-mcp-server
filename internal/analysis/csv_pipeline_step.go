package analysis

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func (r *CSVMeaningRetry) pause(decision orchestration.Decision) {
	r.Attempts++
	next := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: orchestration.Result{Decision: decision}, Backoff: batchBackoff(r.Attempts), Number: r.Attempts, Limit: MaxRetryAttempts, Deadline: r.Deadline})
	r.Due = next.Due()
	if next.Action() == orchestration.Stop {
		r.Stop = next.Code()
	}
}

// Run from TABLE_DRAFT with the current reader's authority. Each external
// operation is followed by a revision-fenced checkpoint. Never wait in a TX.
func (c Coordinator) AdvanceCSVSearch(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (bool, error) {
	if !liveCSV(d.Start.CSV) || d.Phase != "DRAFT" || d.Reason != "" || d.RowClass.ClassRef == "" || d.Terms != nil || d.CSVState != "" || d.AdoptionPending || d.RowClass.MeaningRetry != nil {
		return false, nil
	}
	store, ok := c.Store.(CSVStore)
	save, canSave := c.Store.(csvMeaningStore)
	if !ok || !canSave || c.Service == nil {
		return false, nil
	}
	head, items, prev, err := store.CSVSnapshot(ctx, IdentityScope(i), d.AnalysisID, sum)
	if err != nil {
		return false, err
	}
	if prev != nil || head.Revision != d.Revision || head.CatalogHash != d.CatalogHash {
		return false, ErrConflict
	}
	now := time.Now().UTC()
	p := d.RowClass.Pipeline
	resuming := p.Pending()
	if p == nil || p.Root != d.RowClass.ClassRef || p.Version != d.Start.CSV.Pin.SearchVersion() {
		p = newPipeline(d, now)
		d.RowClass.Pipeline = p
	}
	if p.Retry.Stop != "" || now.Before(p.Retry.Due) {
		return false, nil
	}
	// The page and the work queue have independent bounds. Use the
	// revision-fenced snapshot to finish lookups outside the visible page.
	if batch := lookupBatch(items); len(batch) > 0 {
		d.Items = batch
		updated, err := c.CheckCSVMeanings(ctx, i, sum, d)
		return updated.Revision != d.Revision, err
	}
	dirty := false
	for n, item := range items {
		if item.Ordinal != n {
			return false, ErrProfile
		}
		v := item.Disposition
		if v.Kind == "EXCLUDE" || v.Kind == "NATIVE_KEY" || v.ReasonCode == CSVMeaningChosen || v.Kind == "CODELIST" || !item.Search.PublishedSearch {
			continue
		}
		intent := csvIntent(item)
		if intent == "" {
			continue
		}
		if old := p.Columns[n]; old != nil && old.Intent == intent {
			continue
		}
		s := &csvColumnSearch{Intent: intent, Reached: 4}
		p.Columns[n] = s
		s.Stage = csvNextStage(4, s.direct(d, item))
		if s.Stage == 8 && len(s.Fits) == 0 {
			delete(p.Columns, n)
			continue
		}
		dirty = true
	}
	if len(p.Columns) == 0 {
		if !resuming {
			return false, nil
		}
		// Finishing an out-of-page lookup may leave no eligible search.
		p.Stage = 8
		return true, save.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, nil)
	}
	if dirty {
		p.Stage = 4
	} else if !p.Pending() {
		return false, nil
	}
	if !now.Before(p.Retry.Deadline) {
		p.Retry.Stop = orchestration.AttemptBudgetCode
	}
	p.Retry.Due = now
	ctx = orchestration.WithCSVSearchRetry(ctx)
	var changed []int
	if !dirty && p.Retry.Stop == "" {
		w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
		if err = VerifyTableMandate(ctx, d.Start); err == nil {
			err = c.csvLocalAuthority(ctx, i, d.Start)
		}
		if err == nil {
			changed, err = p.step(ctx, w, i, sum, d, items)
		}
		if errors.Is(err, ErrTableAssessBindingStale) {
			// A concurrent publication invalidates every assessment. Reuse
			// the existing fenced catalog refresh before offering any FIT.
			pin, e := c.csvPin(ctx, i, d.Start.Profile, d.Start.Epoch, sum)
			if e != nil {
				err = e
			} else if d.Start.CSVSuccessor(pin) && !sameCSVPin(pin, d.Start.CSV.Pin) {
				version, e := c.csvPracticeVersion(ctx, i, sum, d.Start, pin)
				if e == nil {
					refresh, ok := c.Store.(csvCatalogStore)
					if !ok {
						return false, ErrScope
					}
					b := *d.Start.CSV
					b.Pin, b.PracticeVersion = pin, version
					d.RowClass = TableRowClass{ClassRef: p.Root}
					d.CatalogHash, d.Due = b.catalog(), now
					d.CatalogCheck = &CSVCatalogCheck{Ordinal: p.Journal.Index, Started: p.Retry.Started, Attempts: p.Retry.Attempts}
					return true, refresh.SaveCSVCatalogCheck(ctx, IdentityScope(i), sum, d, &b)
				}
				err = e
			} else if sameCSVPin(pin, d.Start.CSV.Pin) {
				err = ErrUnavailable
			} else {
				err = ErrEpochChanged
			}
		}
		if err != nil {
			decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Err: err})
			if errors.Is(err, orchestration.ErrAttemptBudget) {
				p.Retry.Stop = orchestration.AttemptBudgetCode
			} else if (errors.Is(err, ErrUnavailable) || errors.Is(err, authorization.ErrPolicyUnavailable)) && decision.Action() == orchestration.Stop {
				p.Retry.pause(orchestration.Decision{})
			} else if decision.Action() != orchestration.Wait && decision.Action() != orchestration.Retry {
				p.Retry.Stop = TableErrorCode(err)
			} else {
				p.Retry.pause(decision)
			}
		}
	}
	d.Items = nil
	for _, n := range changed {
		d.Items = append(d.Items, TableItem{Ordinal: n, Disposition: items[n].Disposition})
	}
	return true, save.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, changed)
}

func (p *CSVPipeline) step(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) ([]int, error) {
	j := &p.Journal
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		return w.csvSearchCatalog(ctx, i, sum, d, a, "")
	}
	// Stage five has a barrier between collecting headings and following
	// their links. Save each seed with its own charged frontier.
	seedOnly := false
	if p.Stage <= 5 {
		for _, s := range p.Columns {
			if s.Stage == 5 && s.Frontier == nil && (j.Frontier == nil || j.Frontier.Seed == 0) {
				seedOnly = true
				break
			}
		}
	}
	for n, item := range items {
		s := p.Columns[n]
		if item.Disposition.Kind == "EXCLUDE" || item.Disposition.ReasonCode == CSVMeaningChosen {
			delete(p.Columns, n)
			continue
		}
		if s == nil || s.Stage == 8 || seedOnly && s.Frontier != nil {
			continue
		}
		if s.Stage == 6 {
			if p.Stage < 6 {
				continue
			}
			if item.Search.RequestID == "" && !slices.ContainsFunc(item.Search.Sources, func(o TableWorkOption) bool { return o.RequestID != "" }) {
				p.Dispatch = append(p.Dispatch, n)
				continue
			}
			s.Reached = 6
			s.Stage = csvNextStage(6, s.direct(d, item))
			if item.Disposition.Preferred != nil && item.Disposition.Preferred.Codelist != nil {
				delete(p.Columns, n)
				continue
			}
			if s.Stage == 8 {
				continue
			}
		}
		if s.Stage == 7 && p.Stage < 7 {
			continue
		}
		p.Stage = s.Stage
		if j.Frontier == nil {
			if s.Stage == 5 && s.Frontier == nil {
				p.startColumn(d, item)
			} else {
				j.Index = n
				j.Frontier, s.Frontier = s.Frontier, nil
				if j.Frontier == nil {
					return nil, ErrConflict
				}
				j.Frontier.Relations = p.Relations
				j.Stage = "ASSESS"
				if s.Stage == 7 {
					p.national(items)
				}
			}
		}
		f := j.Frontier
		if f.Ordinal != n {
			return nil, ErrConflict
		}
		s.Reached = s.Stage
		if f.Turns >= csvLinkTurns || f.Spent >= csvLinkWindow || f.Outcome != "" {
			s.Stage, s.Truncated = 8, true
			j.discardFrontier()
			return nil, nil
		}
		start := time.Now()
		var err error
		switch {
		case s.Stage == 5 && (f.Seed == 0 || f.Head < len(f.Queue)):
			err = p.local(item, search)
		case f.Checked < len(f.Options):
			err = p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				return w.AssessTableTarget(ctx, i, sum, d, TableWorkItem{Ordinal: n, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}, o, in)
			}, d.AnalysisID)
		case s.Stage == 7 && len(f.Gaps) > 0 && (j.Mirror == nil || j.Mirror.Gap < len(f.Gaps)):
			if !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
				return nil, ErrScope
			}
			j.Stage = "DISCOVERY"
			if j.needsRelationLabel() {
				err = j.lookupRelationLabel(search)
			} else {
				j.Due = time.Time{}
				err = j.discoverCatalogRelation(ctx, w, i, sum, d)
				p.Retry.Due = maxTime(p.Retry.Due, j.Due)
			}
		default:
			s.Truncated = s.Truncated || f.Truncated
			s.Stage = csvNextStage(s.Stage, len(s.Fits) > 0)
			j.saveLinkBudget(f)
			if s.Stage == 6 {
				f.Options = nil
				f.Checked = 0
				f.Relations = nil
				s.Frontier = f
			}
			j.Frontier, j.Mirror = nil, nil
			continue
		}
		if err == nil {
			j.worked(f, time.Since(start))
			if seedOnly {
				s.Frontier, j.Frontier = f, nil
				f.Relations = nil
			}
			if f.Relations != nil {
				p.Relations = f.Relations
			}
		}
		return nil, err
	}
	if p.Stage < 6 {
		for _, s := range p.Columns {
			if s.Stage == 6 {
				p.Stage = 6
				return nil, nil
			}
		}
	}
	if len(p.Dispatch) > 0 {
		p.Stage = 6
		return nil, nil
	}
	for _, s := range p.Columns {
		if s.Stage == 7 {
			p.Stage = 7
			return nil, nil
		}
	}
	var changed []int
	for n, item := range items {
		s := p.Columns[n]
		if s == nil || item.Disposition.Kind == "EXCLUDE" || item.Disposition.ReasonCode == CSVMeaningChosen {
			continue
		}
		items[n].Disposition = s.disposition(item)
		changed = append(changed, n)
		if s.Reached != 6 {
			s.Frontier = nil
		}
	}
	p.Stage = 8
	return changed, nil
}
