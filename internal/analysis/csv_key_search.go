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
// The plan that asked for the search is saved with it. A draft keeps one plan
// at most, and CSVPlanRef is its identity: the command and the revision on
// which it can go on. Every transition is one transaction of the store:
//
//	no plan   -a key without proposals-------> searching
//	searching -answered, or never to be------> ready
//	searching -a list without a code---------> ready, with the new command
//	ready     -another command that searches-> searching, with that command
//	ready     -its journal is saved----------> no plan
//	ready     -an answer that stays the same-> no plan, and told once
//	ready     -a passing fault, or a stop----> ready: the next read tries again
//	any       -a change to the draft---------> ignored, until a new plan comes
//
// A reader names the plan that it has read. When another plan has taken its
// place the name does not match, and nothing is taken away. passingFault is
// the only judge of a fault: it keeps the plan, and the chat waits.
//
// The command keeps its key, so a plan proposed twice is one command.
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
	Columns  []int  // Empty for a plan that searches nothing.
	Revision int64  // Draft revision on which the plan can resume.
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

// ResumeCSVPlan gives the plan whose key has been searched. The draft keeps it
// until its journal is saved, so a process that stops loses nothing.
func (c Coordinator) ResumeCSVPlan(d TableDraft) *CSVCommand {
	p := d.RowClass.Pipeline
	if p == nil || p.Plan == nil || p.Pending() || p.Plan.Revision != d.Revision || d.Phase != "DRAFT" || d.Reason != "" || d.AdoptionPending ||
		d.Terms != nil && d.Terms.Active() || d.CSVState != "" && !CSVEditable(d.CSVState) {
		return nil
	}
	cmd := p.Plan.Command
	cmd.ExpectedRevision, cmd.received = d.Revision, p.Plan.Intent
	return &cmd
}

// TakeCSVPlan drops the searched plan when the journal of a new command, its
// own or a later one, takes its place. The store saves both together.
func (d *TableDraft) TakeCSVPlan(j CSVTerms) {
	if d.Terms == nil || d.Terms.Command.CommandKey != j.Command.CommandKey {
		d.DropCSVPlan()
	}
}

// DropCSVPlan forgets a searched plan. The columns stay searched.
func (d *TableDraft) DropCSVPlan() {
	if p := d.RowClass.Pipeline; p != nil && p.Plan != nil && !p.Pending() {
		next := *p
		next.Plan = nil
		d.RowClass.Pipeline = &next
	}
}

// CSVPlanRef names one waiting plan. A command can wait on more revisions, and
// a revision has one plan.
type CSVPlanRef struct {
	AnalysisID, CommandKey string
	Revision               int64
}

// waiting names the plan that a resumed command comes from.
func (cmd *CSVCommand) waiting() *CSVPlanRef {
	if cmd == nil || cmd.received == "" {
		return nil
	}
	return &CSVPlanRef{cmd.AnalysisID, cmd.CommandKey, cmd.ExpectedRevision}
}

// HasCSVPlan tells whether this very plan is still ready in the draft.
func (d TableDraft) HasCSVPlan(ref CSVPlanRef) bool {
	p := d.RowClass.Pipeline
	return p != nil && p.Plan != nil && !p.Pending() && ref == CSVPlanRef{d.AnalysisID, p.Plan.Command.CommandKey, p.Plan.Revision}
}

type csvPlanStore interface {
	DropCSVPlan(context.Context, Scope, string, CSVPlanRef) error
}

// passingFault tells whether the same command can have another answer later:
// our own database, the authority or another service did not answer, or the
// caller has gone. Anything else is an answer, and it stays the same.
func passingFault(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	fault, _ := orchestration.StoreFault(err)
	return fault || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrCSVKeySearch) ||
		orchestration.ExchangeTransient(0, err) || orchestration.DecisionFromError(err).Action() == orchestration.Wait
}

// settleCSVPlan closes a plan that was ready. Its journal has already taken
// it, or its answer is told once and then the draft is shown. When this save
// fails the next read gives the same answer again.
func (c Coordinator) settleCSVPlan(ctx context.Context, scope Scope, sum string, plan *CSVPlanRef, result CSVRevision, err error) {
	if plan == nil || passingFault(ctx, err) || err == nil && result.Terms != nil && result.Terms.Command.CommandKey == plan.CommandKey {
		return
	}
	if store, ok := c.Store.(csvPlanStore); ok {
		_ = store.DropCSVPlan(ctx, scope, sum, *plan)
	}
}
