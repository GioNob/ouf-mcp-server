package analysis

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func (r *CSVMeaningRetry) pause(decision orchestration.Decision) {
	delay := firstLook
	if decision.CSVWait() == orchestration.CSVFailure {
		r.Attempts++
		r.ServiceWait = r.ServiceWait || serviceFault(decision)
		delay = batchBackoff(r.Attempts)
	}
	limit, deadline := MaxRetryAttempts, r.Deadline
	if r.ServiceWait && decision.Code() != orchestration.DiscoveryFrameWait {
		limit, deadline = 0, time.Time{}
	}
	next := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: orchestration.Result{Decision: decision}, Backoff: delay, Number: r.Attempts, Limit: limit, Deadline: deadline})
	r.Due = next.Due()
	if next.Action() == orchestration.Stop {
		r.Stop = next.Code()
	}
}

// Waiting tells whether a service of ours, and not the catalog, holds the search.
func (r CSVMeaningRetry) Waiting() bool {
	return r.Stop == orchestration.DiscoveryFrameWait || r.Stop == unnamedCode || r.Stop == "" && r.ServiceWait && r.Attempts > 0
}

// ownCheckPause separates two attempts after a check of our own has failed.
const ownCheckPause = 15 * time.Minute

// OwnCheck reports a stop on an answer that this service could not accept.
// Neither the file nor the person can correct it, a later release can: the
// practice stays stopped, and a read after the pause tries again.
func (r CSVMeaningRetry) OwnCheck() bool {
	return r.Stop == ErrProfile.Error()
}

// Stopped excludes a stop on an unnamed fault: the next read opens it again.
func (r CSVMeaningRetry) Stopped() bool {
	return r.Stop != "" && r.Stop != unnamedCode && r.Stop != orchestration.DiscoveryFrameWait
}

// serviceFault tells our own unavailable service from an answer of an owner.
func serviceFault(d orchestration.Decision) bool {
	return d.Action() == orchestration.Wait && d.Code() == orchestration.StoreUnavailable
}

// reopen starts again what a previous version stopped on a fault that nobody
// had named, and gives a new day to a search that a service of ours held up.
// Every other cause stays closed.
func (r *CSVMeaningRetry) reopen(now time.Time, s BatchStart) {
	if r.Stop == orchestration.DiscoveryFrameWait {
		r.Stop = ""
		if gate := attemptBudget(func() time.Time { return now }, r.Attempts, r.Deadline); gate.Action() == orchestration.Stop {
			r.Stop = gate.Code()
		}
		return
	}
	end := time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)
	if r.OwnCheck() && !now.Before(r.Due.Add(ownCheckPause)) && now.Before(end) || r.Stop == unnamedCode || r.Stop == "" && r.ServiceWait && !now.Before(r.Deadline) && now.Before(end) {
		*r = CSVMeaningRetry{Started: now, Deadline: minTime(now.Add(batchBudget), end), ServiceWait: true}
	}
}

// source.analysis.read allows 3s. Leave a second for the final fence and
// page projection. Each admitted call still uses the owner's own limits.
const (
	csvAdvanceWindow = 2 * time.Second
	csvAdvanceGrace  = 750 * time.Millisecond
	csvAdvanceCalls  = 24
)

// Run from TABLE_DRAFT with the current reader's authority. Each external
// operation is followed by a revision-fenced checkpoint. Never wait in a TX.
func (c Coordinator) AdvanceCSVSearch(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (bool, error) {
	if !liveCSV(d.Start.CSV) || d.Phase != "DRAFT" || d.Reason != "" || d.RowClass.ClassRef == "" || d.AdoptionPending || d.RowClass.MeaningRetry != nil {
		return false, nil
	}
	// The key of a new plan is searched wherever that plan is allowed.
	key := d.RowClass.Pipeline.searchingKey()
	if d.Terms != nil && (!key || d.Terms.Active()) || d.CSVState != "" && !d.meaningCorrection() && (!key || !CSVEditable(d.CSVState)) {
		return false, nil
	}
	store, ok := c.Store.(CSVStore)
	save, canSave := c.Store.(csvMeaningStore)
	if !ok || !canSave || c.Service == nil {
		return false, nil
	}
	until := time.Now().Add(csvAdvanceWindow)
	// The window closes admissions. A call already admitted may use the
	// margin left by the tool before the final save.
	cut := until.Add(csvAdvanceGrace)
	if end, ok := ctx.Deadline(); ok {
		cut = minTime(cut, end.Add(-250*time.Millisecond))
		until = minTime(until, cut)
	}
	head, items, prev, err := store.CSVSnapshot(ctx, IdentityScope(i), d.AnalysisID, sum)
	if err != nil {
		return false, err
	}
	if (prev != nil) != (d.CSVState != "") || head.Revision != d.Revision || head.CatalogHash != d.CatalogHash {
		return false, ErrConflict
	}
	now := time.Now().UTC()
	p := d.RowClass.Pipeline
	resuming := p.Pending()
	if p == nil || p.Root != d.RowClass.ClassRef || p.Version != d.Start.CSV.Pin.SearchVersion() {
		p = newPipeline(d, now)
		d.RowClass.Pipeline = p
	}
	p.Retry.reopen(now, d.Start)
	if p.Retry.Stop != "" || now.Before(p.Retry.Due) {
		return false, nil
	}
	if key {
		if !p.searchingKey() {
			return false, ErrConflict
		}
		return c.advanceColumns(ctx, i, sum, d, p.reopenKey(items), save, until, cut)
	}
	if d.meaningCorrection() {
		if prev != nil && prev.MeaningTargets != nil {
			return false, nil
		}
		var done bool
		items, done, err = p.reopenMeanings(items, prev)
		if done || err != nil {
			return false, err
		}
	} else if d.Start.CSV.ColumnMeaningRule == columnRule {
		// A person refused the offers of the first search. The wider catalog
		// search below looks further, only on the columns sent back.
		return c.advanceColumns(ctx, i, sum, d, items, save, until, cut)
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
		if d.meaningCorrection() {
			continue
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
	if p.Retry.Stop == "" {
		until = minTime(until, p.Retry.Deadline)
		cut = minTime(cut, p.Retry.Deadline)
		callCtx, cancel := context.WithDeadline(ctx, cut)
		defer cancel()
		w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
		if err = VerifyTableMandate(ctx, d.Start); err == nil {
			err = c.csvLocalAuthority(ctx, i, d.Start)
		}
		calls := 0
		for ; err == nil && calls < csvAdvanceCalls && time.Now().Before(until); calls++ {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			changed, err = p.scopedStep(callCtx, w, i, sum, d, items, until)
			if err != nil || !p.Pending() || len(p.Dispatch) > 0 || time.Now().Before(p.Retry.Due) || calls+1 == csvAdvanceCalls || !time.Now().Before(until) {
				break
			}
			// A concurrent edit, lease, changed mandate or generation stops the
			// burst at the next save. No transaction spans two owner calls.
			if e := save.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, nil); e != nil {
				return false, e
			}
			d.Revision++
		}
		if calls > 0 {
			// Backoff grows only across reads that complete nothing.
			p.Retry.Attempts = 0
		}
		if err != nil && calls > 0 && callCtx.Err() != nil && ctx.Err() == nil && time.Now().Before(p.Retry.Deadline) {
			// Our own window interrupted the last call after others had
			// succeeded. The owner did not fail, so repeat it on the next read.
			err = nil
		}
		if errors.Is(err, ErrTableAssessBindingStale) {
			// A concurrent publication invalidates every assessment. Reuse
			// the existing fenced catalog refresh before offering any FIT.
			if d.meaningCorrection() {
				// The owner speaks first. When it closed the card, its own
				// observation renews the whole proposal instead. While that
				// read waits, this search waits with it.
				rev, e := c.CSVStep(ctx, i, d.Start, nil)
				if e != nil {
					return false, e
				}
				if rev.Due.After(time.Now()) || rev.State != prev.State || rev.Revision != prev.Revision || rev.OwnerVersion != prev.OwnerVersion {
					return true, nil
				}
			}
			pin, e := c.csvPin(ctx, i, d.Start.Profile, d.Start.Epoch, sum, d.Start)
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
					d.CatalogCheck = &CSVCatalogCheck{Ordinal: p.Journal.Index, Started: p.Retry.Started, Attempts: p.Retry.Attempts, Rejected: p.refusals()}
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
			decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Err: passing(orchestration.Result{}, err)})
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

// Drain free transitions, including cached pages, up to one owner call.
// The coordinator checkpoints that result before the next admission.
func (p *CSVPipeline) step(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, limit ...time.Time) ([]int, error) {
	j := &p.Journal
	called := false
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		called = true
		return w.csvSearchCatalog(ctx, i, sum, d, a, "")
	}
	p.Dispatch = nil
	// Old checkpoints may have parked the current column in the journal.
	if f := j.Frontier; f != nil {
		s := p.Columns[f.Ordinal]
		if s == nil {
			return nil, ErrConflict
		}
		s.Frontier, j.Frontier = f, nil
		if p.Walk == nil && s.Stage == 5 && f.Checked == 0 {
			// Before the category walk, Head counted paths. Rebuild from
			// charged pages and the saved seeds, retaining the original budget.
			f.Head, f.Probe = 0, 0
			f.Queue, f.Probes, f.Gaps = nil, nil, nil
			f.Options = slices.DeleteFunc(f.Options, func(o csvCatalogOption) bool {
				return slices.ContainsFunc(o.Path, func(h csvCatalogHop) bool { return h.Class == owlThing })
			})
		}
		if s.Stage == 7 {
			f.PlanChecked = true
		}
	}
	for n, item := range items {
		if item.Disposition.Kind == "EXCLUDE" || item.Disposition.ReasonCode == CSVMeaningChosen {
			delete(p.Columns, n)
		}
	}
	for {
		if len(limit) > 0 && !time.Now().Before(limit[0]) {
			return nil, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := p.nextColumn(items)
		stage := p.Stage
		if stage == 8 {
			break
		}
		if stage == 6 {
			for n, item := range items {
				s := p.Columns[n]
				if s == nil || s.Stage != 6 {
					continue
				}
				if item.Search.RequestID == "" && !slices.ContainsFunc(item.Search.Sources, func(o TableWorkOption) bool { return o.RequestID != "" }) {
					p.Dispatch = append(p.Dispatch, n)
					continue
				}
				s.Reached = 6
				fit := s.direct(d, item)
				if c := item.Disposition.Preferred; c != nil && c.Codelist != nil && !c.requiresCodelist() {
					delete(p.Columns, n)
					continue
				}
				s.Stage = csvNextStage(6, fit)
				s.Level = 1
				if p.Walk == nil || s.Frontier != nil && len(s.Frontier.Queue) > 1 {
					s.Level = 0
				}
			}
			if len(p.Dispatch) > 0 {
				return nil, nil
			}
			continue
		}
		if stage != 5 && stage != 7 {
			return nil, ErrConflict
		}
		if n < 0 {
			return nil, ErrConflict
		}
		s, item := p.Columns[n], items[n]
		s.Reached = stage
		if s.Frontier == nil {
			if stage != 5 {
				return nil, ErrConflict
			}
			p.startColumn(d, item)
			s.Frontier = j.Frontier
		}
		f := s.Frontier
		j.Index, j.Frontier = n, f
		if f.Ordinal != n || f.Root != p.Root {
			return nil, ErrConflict
		}
		if f.Turns >= csvLinkTurns || f.Spent >= csvLinkWindow || f.Outcome != "" {
			s.Stage, s.Truncated, s.Frontier = 8, true, nil
			j.discardFrontier()
			continue
		}
		start := time.Now()
		var err error
		if stage == 7 && !f.PlanChecked {
			j.Stage = "ASSESS"
			p.national(items)
			f.PlanChecked = true
		}
		switch {
		case stage == 5 && p.needsCategory(f, s.Level):
			err = p.local(item, search, items...)
			f.Queue = nil
		case stage == 5 && s.Level == 0 && f.Checked == len(f.Options) && d.Start.CSV.ReviewMeanings() && !s.RowChecked:
			err = p.rowProbe(d.Start.CSV, item, search)
		case f.Checked < len(f.Options):
			if f.Checked == 0 {
				j.orderCatalogOptions()
			}
			err = p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				called = true
				return w.AssessTableTarget(ctx, i, sum, d, TableWorkItem{Ordinal: n, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}, o, in)
			}, d)
		case stage == 7 && len(f.Gaps) > 0 && !manifest.CSVLocalLinksEnabled() && (j.Mirror == nil || j.Mirror.Gap < len(f.Gaps)):
			if !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
				return nil, ErrScope
			}
			j.Stage = "DISCOVERY"
			if j.needsRelationLabel() {
				err = j.lookupRelationLabel(search)
			} else {
				j.Due = time.Time{}
				f.Relations = p.Relations
				err = j.discoverCatalogRelation(ctx, w, i, sum, d, func() { called = true })
				p.Relations, f.Relations = f.Relations, nil
				p.Retry.Due = maxTime(p.Retry.Due, j.Due)
			}
		default:
			p.finishLevel(s)
		}
		if called && err == nil {
			j.worked(f, time.Since(start))
		}
		j.Frontier = nil
		if called || err != nil || time.Now().Before(p.Retry.Due) {
			return nil, err
		}
	}
	var changed []int
	for n, item := range items {
		s := p.Columns[n]
		if s == nil {
			continue
		}
		items[n].Disposition = s.disposition(item)
		changed = append(changed, n)
		if s.Reached != 6 {
			s.Frontier = nil
		}
	}
	return changed, nil
}

// Choose a stage and breadth-first level before breaking ties by ordinal.
// This order also binds an in-flight national request to its saved column.
func (p *CSVPipeline) nextColumn(items []TableReviewItem) int {
	stage, level := 8, 0
	for _, s := range p.Columns {
		if s.Stage < stage || s.Stage == stage && s.Level < level {
			stage, level = s.Stage, s.Level
		}
	}
	p.Stage = stage
	// All headings must contribute their links before opening the root.
	n := -1
	for k := range items {
		s := p.Columns[k]
		if s == nil || s.Stage != stage || s.Level != level {
			continue
		}
		if n < 0 {
			n = k
		}
		if stage == 5 && (s.Frontier == nil || s.Frontier.Seed == 0) {
			n = k
			break
		}
	}

	return n
}

func (p *CSVPipeline) needsCategory(f *csvCatalogFrontier, level int) bool {
	if f.Seed == 0 {
		return true
	}
	if p.Walk == nil {
		// A pre-upgrade column with checked options already finished collection.
		return f.Checked == 0
	}
	return f.Head < len(p.Walk.Queue) && len(p.Walk.Queue[f.Head].Hops) == level
}

func (p *CSVPipeline) finishLevel(s *csvColumnSearch) {
	f, j, stage := s.Frontier, &p.Journal, s.Stage
	s.Truncated = s.Truncated || f.Truncated
	if stage == 5 && s.RowChecked {
		for _, opt := range f.Options {
			if len(opt.Path) == 0 {
				f.RowTried = append(f.RowTried, opt.Property.TermRef)
			}
		}
	}
	f.Options, f.Gaps, f.Checked, f.PlanChecked = nil, nil, 0, false
	j.Mirror = nil
	s.Level++
	more := p.Walk != nil && f.Head < len(p.Walk.Queue)
	if stage == 7 {
		more = s.Level > 1 && p.Walk != nil && s.Level <= j.CatalogDepth && slices.ContainsFunc(p.Walk.Queue[:p.Walk.Expanded], func(q csvCatalogPath) bool { return len(q.Hops) == s.Level-1 })
	}
	// A row fallback must not stop the search for more specific links.
	if more && stage == 5 && s.RowChecked && !slices.ContainsFunc(s.Fits, func(fit csvCatalogFit) bool { return len(fit.Candidate.Path) > 1 }) {
		return
	}
	if found := s.hasSpecificFit(); !more || found {
		s.Stage = csvNextStage(stage, found)
		j.saveLinkBudget(f)
	}
}
