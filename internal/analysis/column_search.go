package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

var errSplitColumns = errors.New("SEM_BATCH_SIZE_LIMIT")

// An answer that breaks its contract stays the same however often it is asked.
// The columns are asked in smaller groups, so only the one that causes it is
// left without proposals and the file goes on.
var errUnreadableColumns = errors.New(orchestration.ColumnAnswerInvalid)

// One synchronous advance of one frozen draft. The adapter still gets
// a fresh single-use exchange per request, including after a split.
type columnSearchWindow struct {
	remaining int
	proof     *string
	expires   time.Time
}

var errColumnWindow = errors.New("no room for pin and search")

// Only retain evidence after checking the returned pin against this draft.
func (window *columnSearchWindow) remember(ctx context.Context) error {
	exchange := ctx.Value(csvProfileKey{}).(*csvProfileExchange)
	window.proof = exchange.proof.Load()
	if window.proof == nil {
		// A legacy gateway supplies only the verified pin.
		window.expires = time.Now().Add(30 * time.Second)
		return nil
	}
	var err error
	window.expires, err = csvProfileExpiry(*window.proof)
	return err
}

func (w BatchWorker) searchColumns(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, q columnRequest, limits BatchLimits, window *columnSearchWindow) ([]columnResult, error) {
	raw, err := json.Marshal(q)
	if err != nil || len(q.Intents) < 1 || len(q.Intents) > columnWidth {
		return nil, ErrProfile
	}
	if len(raw) > limits.RequestBytes {
		return nil, errSplitColumns
	}
	const capability = "ouf.semantic.search.batch"
	saved, err := w.Service.SavedObservation(ctx, i, capability, "READ", raw)
	if err == nil && saved.Code == orchestration.ColumnAnswerInvalid {
		return nil, errUnreadableColumns
	}
	gate := ownerDecision(orchestration.Resume, saved, err, w.now())
	if gate.Action() != orchestration.Proceed {
		return nil, attemptFailure(gate, err)
	}
	if window.remaining < 1 {
		return nil, errColumnWindow
	}
	if q.Rows == 0 && d.Start.CSV != nil && d.Start.CSV.Pin.public() {
		s := d.Start
		ctx = WithCSVProfile(ctx, s.CSV.Pin, s.ID)
		if time.Now().Before(window.expires) {
			ctx.Value(csvProfileKey{}).(*csvProfileExchange).proof.Store(window.proof)
		} else {
			if window.remaining < 2 {
				return nil, errColumnWindow
			}
			window.remaining--
			c := Coordinator{Manifest: w.Manifest, Service: w.Service}
			pin, err := c.columnPin(ctx, i, sum, s)
			if err != nil {
				return nil, err
			}
			if !sameCSVPin(pin, s.CSV.Pin) {
				if s.CSVSuccessor(pin) {
					return nil, ErrTableAssessBindingStale
				}
				return nil, ErrEpochChanged
			}
			if err := window.remember(ctx); err != nil {
				return nil, err
			}
		}
	}
	window.remaining--
	r, err := w.call(ctx, i, sum, BatchWork{Epoch: d.Start.Epoch, Stage: BatchPublished}, BatchTool, raw, "", limits.RequestBytes, limits.ResponseBytes, int64(len(q.Intents)*columnHits))
	obs := r.Observation
	switch {
	case obs.Status == 413 || obs.Status == 422 && (obs.Code == "SEM_BATCH_RESULT_TOO_LARGE" || obs.Code == "SEM_BATCH_REQUEST_TOO_LARGE") || errors.Is(err, orchestration.ErrResultLimit) || int64(len(r.Body)) > limits.ResponseBytes:
		return nil, errSplitColumns
	case obs.Code == orchestration.ColumnAnswerInvalid:
		return nil, errUnreadableColumns
	case !orchestration.DiscoveryMaintenance(obs.Status, obs.Code) && (obs.Status == 409 || catalogConflict(obs)):
		return nil, ErrTableAssessBindingStale
	case (obs.Status == 400 || obs.Status == 422) && (obs.Code == "SEM_BATCH_REQUEST_FAILED" || obs.Code == "OWNER_REQUEST_FAILED"):
		// Isolate a rejected request without inferring size or incompatibility.
		return nil, errUnreadableColumns
	case err != nil || r.Problem != nil || obs.Status >= 400:
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ColumnSearch, Result: r, Err: passing(r, err)})
		return nil, attemptFailure(decision, err)
	case len(r.Body) == 0:
		return nil, io.ErrUnexpectedEOF
	}
	rows, err := q.decode(r.Body, limits.ResponseBytes)
	if errors.Is(err, ErrProfile) {
		return nil, errUnreadableColumns
	}
	return rows, err
}

func (p *CSVPipeline) prepareColumns(q columnRequest, items []TableReviewItem, revision int64) bool {
	dirty := false
	for n, item := range items {
		if p.Plan != nil && !slices.Contains(p.Plan.Columns, n) {
			continue // The other columns have already been searched.
		}
		v := item.Disposition
		if !item.Search.PublishedSearch || v.Kind == "EXCLUDE" || v.Kind == "NATIVE_KEY" || v.Kind == "CODELIST" || v.ReasonCode == CSVMeaningChosen {
			delete(p.Columns, n)
			continue
		}
		in := q.Intents[n]
		old := p.Columns[n]
		if old != nil && old.Batch != nil && old.Batch.ID == in.ID {
			if v.ReasonCode == CSVLocalMiss && !p.Pending() && old.KeyFor != "" {
				if !old.keyed(item) {
					old.adoptKeyWords()
				}
				dirty = true
			}
			continue
		}
		s := &csvColumnSearch{Intent: in.Title, Stage: 4, Reached: 4, Batch: &columnProgress{ID: in.ID, Revision: revision}}
		if q.IncludeTermDetails && item.Search.RequestID != "" {
			for _, c := range item.Search.Assessments {
				if c.Origin.RequestID != item.Search.RequestID || c.Verdict != "FIT" || len(c.Path) != 1 || item.Search.excludesCSVTerm(c.TermRef) || rejectedMeaning(item.Search.RejectedMeanings, c.TermRef, c.Path) {
					continue
				}
				m := sourceMeaning(c, nil, item.Search.Sources)
				s.addFit(c, m.Label, nil)
			}
		}
		if old != nil {
			s.Asked, s.Refused, s.KeyFor = old.Asked, old.Refused, old.KeyFor
			if old.keyed(item) {
				// Another plan may still use what the title had found.
				s.Fits, s.Truncated = old.Fits, old.Truncated
			} else if old.Intent != in.Title && item.Search.Reformulations > 0 {
				s.keepGeneric(old, item)
			}
		}
		p.Columns[n] = s
		dirty = true
	}
	if dirty {
		p.Stage = 4
	}
	return dirty
}

// Finish the current batch before admitting the next. A smaller split or
// an interrupted verification remains bound to its original ordinals.
func (p *CSVPipeline) nextColumns(items []TableReviewItem, width int) (search, check []int) {
	var again []int
	wave := width
	for n := range items {
		s := p.Columns[n]
		if s == nil || s.Stage == 8 {
			continue
		}
		if s.Batch.Result != nil {
			if s.Batch.Slot == 0 {
				check = append(check, n)
			} else {
				again = append(again, n)
			}
			continue
		}
		if s.Batch.Split > 0 {
			width = min(width, s.Batch.Split)
		}
		if len(search) < width {
			search = append(search, n)
		}
	}
	// A column refused earlier may still hold its admission. Let the others
	// proceed first, or one of them could keep a narrow round idle.
	check = append(check, again...)
	return search, check[:min(len(check), wave)]
}

func (p *CSVPipeline) receiveColumns(ordinals []int, results []columnResult, err error) error {
	unreadable := errors.Is(err, errUnreadableColumns)
	if (unreadable || errors.Is(err, errSplitColumns)) && len(ordinals) > 1 {
		for _, n := range ordinals {
			p.Columns[n].Batch.Split = len(ordinals) / 2
		}
		return nil
	}
	if (unreadable || errors.Is(err, errSplitColumns)) && len(ordinals) == 1 {
		s := p.Columns[ordinals[0]]
		s.Batch.Result = &columnResult{ID: s.Batch.ID, State: "INCOMPLETE"}
		s.Stage, s.Truncated, s.Cause = 8, true, "Significato non leggibile"
		if !unreadable {
			s.Cause = "Risposta troppo grande"
		}
		return nil
	}
	if err != nil {
		return err
	}
	p.Journal.CatalogReads++
	for k, n := range ordinals {
		s := p.Columns[n]
		if !results[k].Complete && len(ordinals) > 1 {
			// The batch shares one traversal, so a column may still finish alone.
			s.Batch.Split = 1
			continue
		}
		// The same question has the same bounded answer. Keep its proposals
		// and report the limit instead of waiting for a different one.
		s.Batch.Result = &results[k]
		s.Truncated = s.Truncated || !results[k].Complete || results[k].More
		if len(results[k].Hits) == 0 {
			s.Stage = 8
			s.Cause = "Nessuna corrispondenza trovata"
			if s.Truncated {
				s.Cause = "Ricerca incompleta"
			}
		}
	}
	return nil
}

// One durable clock for the active batch. Do not turn a prolonged outage
// into an intervention. Mandate expiry and permanent refusals still fence it.
// The delay grows only across rounds that receive nothing. A mixed round
// honors the owner's own delay and admits no more than the owner served.
// Rereading an admission still held by our own ledger is not a new failure.
func (p *CSVPipeline) columnFailures(now time.Time, errs []error, ordinals ...int) bool {
	// A later wave can serve unrelated columns first. Only the matching
	// result clears a pending assessment. -1 denotes a batch-wide call.
	var due time.Time
	failed, refused, maintenance := false, false, false
	served := 0
	for k, err := range errs {
		id := -1
		if k < len(ordinals) {
			id = ordinals[k]
		} else if len(errs) > 1 {
			id = k
		}
		if err == nil {
			delete(p.ColumnWaits, id)
			served++
			continue
		}
		if errors.Is(err, ErrTableAssessBindingStale) {
			delete(p.ColumnWaits, id)
			failed, p.Journal.CatalogChanged = true, true
			continue
		}
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ColumnSearch, Err: passing(orchestration.Result{}, err)})
		if d.Action() != orchestration.Wait && d.Action() != orchestration.Retry && !errors.Is(err, ErrUnavailable) && !errors.Is(err, authorization.ErrPolicyUnavailable) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			delete(p.ColumnWaits, id)
			// A denial fences the work, but cannot erase a sibling's
			// Retry-After. A separate permanent fault stays permanent.
			if p.Retry.Stop == "" || RightsStop(p.Retry.Stop) {
				p.Retry.Stop = TableErrorCode(err)
			}
			continue
		}
		failed = true
		if d.CSVWait() == orchestration.CSVFailure && p.ColumnWaits[id].IsZero() {
			if p.ColumnWaits == nil {
				p.ColumnWaits = map[int]time.Time{}
			}
			p.ColumnWaits[id] = now
		}
		maintenance = maintenance || d.Code() == orchestration.DiscoveryFrameWait
		p.Retry.ServiceWait = p.Retry.ServiceWait || serviceFault(d)
		due = maxTime(due, d.Due())
		refused = refused || d.CSVWait() == orchestration.CSVFailure
	}
	p.Retry.WaitSince = time.Time{}
	for _, since := range p.ColumnWaits {
		if p.Retry.WaitSince.IsZero() || since.Before(p.Retry.WaitSince) {
			p.Retry.WaitSince = since
		}
	}
	if failed {
		delay := firstLook
		switch {
		case served > 0:
			p.Retry.Attempts = 0
			if refused {
				p.Wave = served
			}
		case refused || p.Journal.CatalogChanged:
			p.Retry.Attempts++
			delay = batchBackoff(p.Retry.Attempts)
		}
		p.Retry.Due = maxTime(due, now.Add(delay))
		if maintenance && (orchestration.AttemptEvent{Number: p.Retry.Attempts, Limit: MaxRetryAttempts, Deadline: p.Retry.Started.Add(batchBudget)}).Slow(now) {
			p.Retry.Due = maxTime(p.Retry.Due, now.Add(orchestration.SlowRetry))
		}
	}
	return failed || p.Retry.Stop != ""
}

func (c Coordinator) refreshColumns(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (bool, error) {
	p := d.RowClass.Pipeline
	pin, err := c.columnPin(ctx, i, sum, d.Start)
	if err != nil {
		return false, err
	}
	if sameCSVPin(pin, d.Start.CSV.Pin) {
		// The catalog did not change: the receipt expired, or its owner could
		// not confirm it. The same assessment would find the same receipt. A
		// refused search has none, and is simply asked again: every further
		// refusal lengthens the pause.
		for _, s := range p.Columns {
			if s.Stage != 8 && s.Batch != nil && s.Batch.Result != nil && s.Batch.Slot > 0 {
				s.Batch.Revision, s.Batch.Slot = d.Revision, 0
				s.Batch.Admissions = csvAdmissions{}
			}
		}
		p.Journal.CatalogChanged = false
		return false, nil
	}
	if p.Plan != nil && (d.CSVState != "" || d.Terms != nil) {
		return false, errKeyCatalog
	}
	if !d.Start.CSVSuccessor(pin) {
		return false, ErrEpochChanged
	}
	version, err := c.csvPracticeVersion(ctx, i, sum, d.Start, pin)
	if err != nil {
		return false, err
	}
	store, ok := c.Store.(csvCatalogStore)
	if !ok {
		return false, ErrScope
	}
	b := *d.Start.CSV
	b.Pin, b.PracticeVersion = pin, version
	d.RowClass = TableRowClass{ClassRef: p.Root}
	d.CatalogHash, d.Due = b.catalog(), time.Now().UTC()
	d.CatalogCheck = &CSVCatalogCheck{Ordinal: p.Journal.Index, Started: p.Retry.Started}
	return true, store.SaveCSVCatalogCheck(ctx, IdentityScope(i), sum, d, &b)
}

func (c Coordinator) advanceColumns(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem, save csvMeaningStore, until, cut time.Time) (bool, error) {
	p := d.RowClass.Pipeline
	cap, ok := Find(c.Manifest, BatchTool)
	if !ok || cap.PublicationState != "ACTIVE" {
		return false, ErrSemanticBinding
	}
	limits, err := PublishedLimits(cap)
	if err != nil {
		return false, err
	}
	q, err := d.Start.CSV.columnInputs(p.Root, p.keyIntents(items), limits.Languages)
	if err != nil {
		return false, err
	}
	dirty := p.prepareColumns(q, items, d.Revision)
	if !p.Pending() {
		return false, nil
	}
	p.Retry.Deadline = time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs).UTC()
	p.Retry.Due = time.Now().UTC()
	callCtx, cancel := context.WithDeadline(orchestration.WithColumnSearchRetry(ctx), minTime(cut, p.Retry.Deadline))
	defer cancel()
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, termsPinned: true}
	assess := func(ctx context.Context, item TableReviewItem, opt TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		col := TableWorkItem{Ordinal: item.Ordinal, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}
		return w.AssessTableTarget(ctx, i, sum, d, col, opt, in)
	}
	checkpoint := func(changed []int) error {
		if p.Plan != nil {
			p.Plan.Revision = d.Revision + 1
		}
		if err := save.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, changed); err != nil {
			return err
		}
		d.Revision++
		return nil
	}
	// Establish the exact revision and pin before a first dispatch. A crash
	// after dispatch reuses the saved revision in the assessment command key.
	if dirty {
		if err = checkpoint(nil); err != nil {
			return false, err
		}
	}
	window := columnSearchWindow{remaining: csvAdvanceCalls}
	if err = c.csvAuthority(callCtx, i, d.Start); err == nil && p.Journal.CatalogChanged {
		var saved bool
		pinCtx := WithCSVProfile(callCtx, d.Start.CSV.Pin, d.Start.ID)
		window.remaining--
		saved, err = c.refreshColumns(pinCtx, i, sum, d)
		if errors.Is(err, errKeyCatalog) {
			p.endKeySearch("Catalogo cambiato durante la ricerca")
			return true, checkpoint(nil)
		}
		if saved {
			return true, err
		}
		if err == nil && q.Rows == 0 && d.Start.CSV.Pin.public() {
			err = window.remember(pinCtx)
		}
		if err == nil {
			err = checkpoint(nil)
			if err != nil {
				return false, err
			}
		}
	}
	if err != nil {
		p.columnFailures(time.Now().UTC(), []error{err})
		p.leaveKeySearch()
		return true, checkpoint(nil)
	}
	for window.remaining > 0 && time.Now().Before(until) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		search, check := p.nextColumns(items, min(columnWidth, limits.MaxIntents))
		var rows []int
		if len(search)+len(check) == 0 && d.Start.CSV.ReviewMeanings() {
			width := min(columnWidth, window.remaining)
			if p.Wave > 0 {
				width = min(width, p.Wave)
			}
			rows = p.rowWave(items, width)
		}
		var errs []error
		var ordinals []int
		switch {
		case len(check) > 0:
			check = check[:min(len(check), window.remaining)]
			if p.Wave > 0 {
				check = check[:min(len(check), p.Wave)]
			}
			window.remaining -= len(check)
			p.Journal.Index = check[0]
			ordinals = check
			errs = p.assessColumns(callCtx, d, items, check, assess)
		case len(search) > 0:
			p.Journal.Index = search[0]
			batch := q
			batch.Intents = nil
			for _, n := range search {
				batch.Intents = append(batch.Intents, q.Intents[n])
			}
			rows, e := w.searchColumns(callCtx, i, sum, d, batch, limits, &window)
			if errors.Is(e, errColumnWindow) {
				return dirty, nil
			}
			errs = []error{p.receiveColumns(search, rows, e)}
		case len(rows) > 0:
			window.remaining -= len(rows)
			ordinals = rows
			errs = p.checkRows(d, items, rows, func(args csvObject) ([]csvCatalogTerm, error) {
				return w.csvSearchCatalog(callCtx, i, sum, d, args, "")
			}, func(item TableReviewItem, o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				return assess(callCtx, item, o, in)
			})
		default:
			if p.liveStep(callCtx, w, i, sum, d, items) {
				window.remaining--
				if err = checkpoint(nil); err != nil {
					return false, err
				}
				if time.Now().Before(p.Retry.Due) {
					return true, nil
				}
				dirty = true
				continue
			}
			p.Stage = 8
			p.Retry.WaitSince, p.ColumnWaits = time.Time{}, nil
			d.Items = nil
			var changed []int
			for n, item := range items {
				if p.Plan != nil && !slices.Contains(p.Plan.Columns, n) {
					continue
				}
				if s := p.Columns[n]; s != nil && (item.Disposition.ReasonCode == CSVLocalMiss || s.keyed(item)) {
					v := s.disposition(item)
					if len(s.Fits) == 0 {
						v = s.missing()
					}
					d.Items = append(d.Items, TableItem{Ordinal: n, Disposition: v})
					changed = append(changed, n)
				}
			}
			return true, checkpoint(changed)
		}
		if p.columnFailures(time.Now().UTC(), errs, ordinals...) {
			p.leaveKeySearch()
			return true, checkpoint(nil)
		}
		p.Retry.Attempts = 0
		if err = checkpoint(nil); err != nil {
			return false, err
		}
		dirty = true
	}
	return dirty, nil
}
