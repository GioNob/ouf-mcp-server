package analysis

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// keyIntent is what every key is for, whatever its title says.
const keyIntent = "identificativo"

// ErrCSVKeySearch reports that the plan waits for one more search of its key.
// It is saved with the search: the agent reads the draft until OUF resumes it.
var ErrCSVKeySearch = errors.New(CSVMeaningLookup)

// Only the plan tells which columns are the key, so a key without proposals is
// found out when the plan arrives. Its columns go through these states:
//
//	no proposal for the key -> searching (KeyFor = title) -> searched
//
// KeyFor stays, also through other words of the agent and through "Chiedi
// modifiche", so the search happens once for each column. A new catalog starts
// without it. The attempts of the agent are in the work of the column and in
// Asked, which never change here.
//
// The plan that asked for the search is saved with it, and follows it:
//
//	searching, Plan set -the owner answers------> searched, Plan set
//	searching, Plan set -it can never answer----> searched, Plan set
//	searched, Plan set --the next read----------> Plan taken, once, and proposed
//	any change to the draft --------------------> Plan ignored
//
// This search is an addition to the first one. A refusal of the owner, or a
// catalog that a sent proposal cannot replace here, ends it and never the plan.

// csvKeyPlan is a command of the agent, already admitted, that OUF finishes by
// itself. Nothing in it is an answer of the person: the meanings that the
// search finds go to the review card like all the others.
type csvKeyPlan struct {
	Command  CSVCommand
	Received string // Digest of the command as the agent wrote it.
	Intent   string // The same, with its citations resolved.
	Columns  []int
	Revision int64 // Draft revision on which the plan can resume.
}

// searchingKey tells whether the open search is the one that a plan waits for.
func (p *CSVPipeline) searchingKey() bool { return p.Pending() && p.Plan != nil }

// endKeySearch closes the search without an answer.
func (p *CSVPipeline) endKeySearch(cause string) {
	for _, n := range p.Plan.Columns {
		if s := p.Columns[n]; s != nil && s.Stage != 8 {
			s.Stage, s.Cause = 8, cause
		}
	}
	p.Stage, p.Wave, p.Journal.CatalogChanged = 8, 0, false
	p.Retry.Stop, p.Retry.Due = "", time.Time{}
}

// errKeyCatalog reports a new catalog under a proposal that has its own way to
// move to it. The plan goes there, and its key is searched in the new catalog.
var errKeyCatalog = errors.New("CSV_KEY_CATALOG_CHANGED")

// leaveKeySearch gives the plan back when no later answer can come.
func (p *CSVPipeline) leaveKeySearch() {
	if p.Plan != nil && p.Retry.Stop != "" {
		p.endKeySearch("Ricerca non riuscita")
	}
}

// reopenKey prepares the columns of the key for their search. What the person
// refused in any review stays refused.
func (p *CSVPipeline) reopenKey(items []TableReviewItem) []TableReviewItem {
	items = slices.Clone(items)
	for _, n := range p.Plan.Columns {
		items[n].Search.RejectedMeanings = slices.Concat(items[n].Search.RejectedMeanings, p.refusals()[n])
		if items[n].Disposition.hasMeaning() {
			items[n].Disposition = TableDisposition{Kind: "OPEN"}
		}
	}
	return items
}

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
func (d TableDraft) openKeySearch(items []TableReviewItem, plan meaningPlan, prev *CSVRevision, now time.Time) *CSVPipeline {
	old := d.RowClass.Pipeline
	if d.Start.CSV.ColumnMeaningRule != columnRule || d.RowClass.MeaningRetry != nil || plan.offers == nil {
		return nil
	}
	if old == nil {
		// A new catalog has cleared the searches of a proposal already sent.
		old = newPipeline(d, now)
		old.Stage = 8
	}
	var scope *CSVReviewScope
	p := *old
	if prev != nil {
		scope = prev.TableScope()
		if p.Review != nil && scope.opensAll() {
			review := *p.Review // Its refusals hold also for this review.
			review.Version = prev.OwnerVersion
			p.Review = &review
		}
	}
	p.Columns = maps.Clone(old.Columns)
	p.Plan = &csvKeyPlan{}
	for n, col := range plan.offers.Columns {
		s := old.Columns[n]
		if s == nil && !items[n].Disposition.hasMeaning() {
			s = &csvColumnSearch{Stage: 8, Reached: 4, Intent: csvIntent(items[n])}
		}
		if _, ok := plan.selected[n]; ok || col.Use != "KEY" || s == nil || s.Stage != 8 || s.KeyFor != "" || !scope.Opens(n) {
			continue
		}
		if k := items[n].Disposition.Kind; !items[n].Search.PublishedSearch || k == "EXCLUDE" || k == "NATIVE_KEY" || k == "CODELIST" {
			continue // No search answers for these columns.
		}
		title := columnTitle(items[n])
		if strings.EqualFold(NormalizeBatchIntent(title), keyIntent) {
			continue
		}
		next := *s
		next.KeyFor, next.Stage, next.Batch = title, 4, nil
		p.Columns[n] = &next
		p.Plan.Columns = append(p.Plan.Columns, n)
	}
	if len(p.Plan.Columns) == 0 {
		return nil
	}
	p.Stage, p.Wave = 4, 0
	p.Retry = CSVMeaningRetry{Started: now, Due: now, Deadline: time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs).UTC()}
	return &p
}

// searchKey starts that search and keeps the plan with it. A question about
// the terms of an earlier plan stays in its journal until this one resumes.
func (c Coordinator) searchKey(ctx context.Context, scope Scope, sum string, d TableDraft, items []TableReviewItem, plan meaningPlan, prev *CSVRevision, wait csvKeyPlan) error {
	save, ok := c.Store.(csvMeaningStore)
	if !ok {
		return nil
	}
	p := d.openKeySearch(items, plan, prev, time.Now().UTC())
	if p == nil {
		return nil
	}
	wait.Columns, wait.Revision = p.Plan.Columns, d.Revision+1
	p.Plan = &wait
	d.RowClass.Pipeline, d.Items = p, nil
	if err := save.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
		return err
	}
	return ErrCSVKeySearch
}

// ResumeCSVPlan takes the plan whose key has been searched. It leaves the
// draft before it is proposed, so that a plan with a fault is told once and
// the next read shows the draft.
func (c Coordinator) ResumeCSVPlan(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (*CSVCommand, error) {
	p := d.RowClass.Pipeline
	save, ok := c.Store.(csvMeaningStore)
	if !ok || p == nil || p.Plan == nil || p.Pending() || p.Plan.Revision != d.Revision || d.Phase != "DRAFT" || d.Reason != "" || d.AdoptionPending ||
		d.Terms != nil && d.Terms.Active() || d.CSVState != "" && !CSVEditable(d.CSVState) {
		return nil, nil
	}
	next := *p
	next.Plan = nil
	d.RowClass.Pipeline, d.Items = &next, nil
	if err := save.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, nil); err != nil {
		return nil, err
	}
	cmd := p.Plan.Command
	cmd.ExpectedRevision, cmd.received = d.Revision+1, p.Plan.Intent
	return &cmd, nil
}
