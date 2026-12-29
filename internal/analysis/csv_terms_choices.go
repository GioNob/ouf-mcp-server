package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// AllowsTableChanges applies the field perimeter of the current review.
// The store calls it while holding the same draft lock as the command.
func (r CSVRevision) AllowsTableChanges(choice *TableClassChoice, changes []TableChange) bool {
	return r.TableScope().AllowsTableChanges(choice, changes)
}

func (scope *CSVReviewScope) AllowsTableChanges(choice *TableClassChoice, changes []TableChange) bool {
	if scope == nil {
		return true
	}
	if scope.ordinals == nil || choice != nil && !scope.grain {
		return false
	}
	for _, change := range changes {
		if change.Ordinal == nil {
			if !scope.grain || change.Action != "SELECT_ROW_CLASS" {
				return false
			}
			continue
		}
		// Reopening a group may change every member.
		if !scope.allows(*change.Ordinal) || change.Action == "REOPEN" || len(change.TargetOrdinals) > 0 {
			return false
		}
	}
	return true
}

// opensAll reports a review that sends back more than single columns.
func (scope *CSVReviewScope) opensAll() bool { return scope == nil || scope.grain }

// Opens tells whether the meaning of a column can be searched again.
func (scope *CSVReviewScope) Opens(n int) bool { return scope.opensAll() || scope.allows(n) }

// Compile the same perimeter once for all columns in a snapshot.
type CSVReviewScope struct {
	grain    bool
	ordinals map[int]bool
	columns  []string
}

func (s *CSVReviewScope) allows(n int) bool {
	return s == nil || s.ordinals[n]
}

func (s *CSVReviewScope) Column(n int) string {
	if s == nil || n < 0 || n >= len(s.columns) {
		return ""
	}
	return s.columns[n]
}

func (r CSVRevision) TableScope() *CSVReviewScope {
	if r.MeaningTargets != nil {
		// Owner requests do not authorize manual changes to the draft.
		return &CSVReviewScope{}
	}
	if r.State != "CHANGES_REQUESTED" {
		return nil
	}
	fields := map[string]bool{}
	other := false
	for _, feedback := range r.Feedback {
		if feedback.Section == "FIELD" {
			fields[feedback.Target] = true
		} else if feedback.Section == "SEMANTIC" && feedback.Target == "grain" {
			other = true
		}
	}
	if len(fields) == 0 {
		return nil
	}
	var basis struct{ Plan struct{ Leaves []RowLeaf } }
	if json.Unmarshal(r.Basis, &basis) != nil {
		return &CSVReviewScope{}
	}
	scope := &CSVReviewScope{grain: other, ordinals: map[int]bool{}}
	for n, leaf := range basis.Plan.Leaves {
		scope.columns = append(scope.columns, leaf.Field)
		if fields[leaf.Field] {
			scope.ordinals[n] = true
		}
	}
	return scope
}

// Keep the owner revision and its feedback while the table draft changes.
// The original plan can be reused after the indicated properties change.
func (d TableDraft) WithCSVReviewCorrection(items []TableReviewItem, previous CSVRevision) TableDraft {
	d.ReviewScope = previous.TableScope()
	if previous.State != "CHANGES_REQUESTED" {
		return d
	}
	var basis struct{ Plan struct{ Leaves []RowLeaf } }
	if json.Unmarshal(previous.Basis, &basis) != nil || len(basis.Plan.Leaves) != len(items) {
		return d
	}
	if d.Start.CSV.ReviewMeanings() && previous.Reading != nil && d.ReviewScope != nil && !d.ReviewScope.grain {
		if p := d.RowClass.Pipeline; p != nil && !p.Pending() && p.Review != nil && p.Review.Version == previous.OwnerVersion {
			plan := previous.Reading.withoutLocalKeys(d.ReviewScope)
			plan.Answer = csvReviewAnswer
			d.CSVPlan = &plan
			// Check what fits on the card, after filtering and byte limits.
			// A missing key has its own recovery (it cannot be left out).
			if preview, err := d.prepareMeanings(items, plan, &previous, true); err == nil {
				d.CSVReviewColumns = preview.emptyCorrections(items, &previous)
			}
		}
		return d
	}
	reuse := len(previous.Feedback) > 0
	for _, feedback := range previous.Feedback {
		if feedback.Section != "FIELD" {
			reuse = false
			continue
		}
		n := slices.IndexFunc(items, func(item TableReviewItem) bool { return item.Name == feedback.Target })
		if n < 0 {
			reuse = false
			continue
		}
		item := items[n]
		old := basis.Plan.Leaves[n]
		role := d.Start.CSV.role(item.Disposition, CSVField{})
		var term string
		if item.Disposition.Preferred != nil {
			term = item.Disposition.Preferred.TermRef
		} else if item.Disposition.Publication != nil {
			term = item.Disposition.Publication.SemanticID
		}
		// A local key can already have a catalog match. Reusing the
		// reading would keep the local key, regardless of that match.
		changedProperty := old.Target["role"] != "LOCAL_KEY" && role.hasProperty() && term != "" && term != old.Target["propertyIri"]
		changedExclusion := role == csvExcluded && old.Action == "INCLUDE" && old.Target["role"] != "LOCAL_KEY"
		if changedExclusion || changedProperty {
			continue
		}
		reuse = false
		if d.ReviewScope.allows(item.Ordinal) && item.Search.RemainingSearches(time.Now()) > 0 {
			d.CSVReviewColumns = append(d.CSVReviewColumns, CSVColumnRef{Ordinal: item.Ordinal, Name: item.Name})
		}
	}
	if reuse && previous.Reading != nil {
		plan := previous.Reading.detached(items)
		plan.Answer = "Ho aggiornato le scelte per le colonne indicate."
		if _, err := buildCSV(d, items, plan, &previous, true); err == nil {
			d.CSVPlan = &plan
		}
	}
	return d
}

// Resolve one outstanding correction from the complete authorized snapshot.
// A new draft revision can resolve one ordinal while others still need a
// decision. Do not copy the other columns into the public page.
func (d TableDraft) CSVCorrection(items []TableReviewItem, previous *CSVRevision) TableDraft {
	if previous != nil {
		d.ReviewScope = previous.TableScope()
	}
	j := *d.Terms
	j.ReviewScope = d.ReviewScope
	d.Terms = &j
	rejected := map[string]bool{}
	for _, t := range j.Missing {
		if t.Outcome == "REJECTED" || t.Outcome == "CHANGES_REQUESTED" {
			rejected[t.SemanticID] = true
		}
	}
	if j.Reason == "CSV_TERMS_EXPIRED" && j.Command.ExpectedRevision == d.Revision {
		if j.Index >= 0 && j.Index < len(items) {
			j.Search = &items[j.Index].Search
			d.Items = []TableItem{{Ordinal: j.Index, Name: items[j.Index].Name, Disposition: items[j.Index].Disposition}}
		}
		return d
	}
	if j.Reason == ErrCSVRowKey.Error() {
		if j.RowKey = d.rowKeyError(items, j.Command.Reading, previous); j.RowKey != nil {
			j.RowKey.ReviewScope = d.ReviewScope
			return d
		}
	}
	if j.Reason == "CSV_TERM_PROOF_REQUIRED" {
		// Offer a complete proposal only if the existing row class is proven
		// and the same plan passes the local preflight with that substitution.
		plan := j.Command.Reading
		plan.Groups = slices.Clone(plan.Groups)
		changed := false
		for n, g := range plan.Groups {
			if g.Action == "INCLUDE" && g.ClassIRI == j.Unproven && g.ClassIRI != d.RowClass.ClassRef {
				plan.Groups[n].ClassIRI = d.RowClass.ClassRef
				changed = true
			}
		}
		if changed {
			if _, err := buildCSV(d, items, plan, previous, true); err == nil {
				j.PlanOption = &plan
			}
		}
		return d
	}
	if j.Reason == "CSV_TERMS_REJECTED" && rejected[d.RowClass.ClassRef] {
		return d
	}
	now := time.Now()
	current := j.Command.ExpectedRevision == d.Revision
	column := func(item TableReviewItem) TableItem {
		return TableItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition, SearchedIntents: item.Search.CSVHistory(item.Name), RemainingAttempts: item.Search.RemainingSearches(now)}
	}
	if j.Reason == "NO_FIT_CANDIDATE" && !j.SearchExhausted() {
		// One decision covers every column without a property. A fresh
		// assessment can also refuse a property that the draft still shows.
		j.PlanOption = nil
		var missing []TableItem
		for _, item := range items {
			failed := current && item.Ordinal == j.Index
			if j.NeedsTerm(item) && (failed || d.Start.CSV.role(item.Disposition, CSVField{}) == csvNoProperty && len(d.linkedOptions(j.Command.Reading, item)) == 0) {
				if j.Search == nil {
					j.Index, j.Search = item.Ordinal, &item.Search
				}
				missing = append(missing, column(item))
				if j.PlanOption == nil && j.IsKey(item.Name) && item.Search.PublishedSearch {
					var key CSVKeyPropertyError
					key.localAlternative(d, items, item, j.Command.Reading.detached(items), previous)
					j.PlanOption = key.LocalPlan
				}
			}
		}
		if len(missing) > 0 {
			d.Items = missing
			return d
		}
		return d.resumePlan(items, previous)
	}
	for _, item := range items {
		if !j.NeedsTerm(item) {
			continue
		}
		if j.Reason == "CSV_TERMS_REJECTED" {
			affected := false
			for _, t := range j.Missing {
				if !rejected[t.SemanticID] || t.Role == "ROW_CLASS" || t.Ordinal != item.Ordinal && !slices.Contains(t.Ordinals, item.Ordinal) {
					continue
				}
				c := item.Disposition.Preferred
				if j.Command.ExpectedRevision == d.Revision || c == nil || rejected[c.TermRef] || slices.ContainsFunc(c.Terms, func(term CSVTerm) bool { return rejected[term.SemanticID] }) {
					affected = true
					break
				}
			}
			if !affected {
				continue
			}
		} else if item.Ordinal != j.Index || j.Command.ExpectedRevision != d.Revision {
			continue
		}
		j.Index = item.Ordinal
		j.Search = &item.Search
		d.Items = []TableItem{column(item)}
		if j.Reason == CSVLinkedChoice {
			d.Items[0].Disposition.Alternatives = j.Fits
		}
		return d
	}
	return d.resumePlan(items, previous)
}

// Nothing is left to correct. Offer the same plan on the new revision if it
// still holds, so that the decisions already taken are not composed again.
func (d TableDraft) resumePlan(items []TableReviewItem, previous *CSVRevision) TableDraft {
	if j := d.Terms; j.Command.ExpectedRevision != d.Revision && j.RowClass == d.RowClass.ClassRef {
		plan := j.Command.Reading.detached(items)
		if _, err := buildCSV(d, items, plan, previous, true); err == nil {
			d.CSVPlan = &plan
			return d
		}
	}
	d.Terms = nil
	return d
}

func (j CSVTerms) Reformulation(name string, now time.Time) string {
	for _, intent := range []string{"codice identificativo", "identificativo", "identifier"} {
		if j.Search == nil || j.Search.CanReformulate(intent, now) && !strings.EqualFold(intent, ColumnIntent(name)) {
			return intent
		}
	}
	return ""
}

// Use the very same saved evidence when offering a FIT and when applying
// the resulting command under the draft fence.
// The linked proofs are only a choice of term. The next plan proves it again
// if its receipt has expired meanwhile.
func (j CSVTerms) SelectFIT(state TableWorkState, ordinal int, ref string, now time.Time) (TableDisposition, bool) {
	linked := j.Reason == CSVLinkedChoice && ordinal == j.Index
	if linked {
		state.Assessments = j.Fits
	}
	d, ok := j.selectFIT(state, ref, now, linked)
	if ok && d.Preferred.requiresCodelist() {
		// A direct selection identifies the candidate. Confirm its meaning
		// through the same lookup as a freshly assessed column.
		d.Kind, d.ReasonCode, d.Reason, d.MeaningOptions = "CANDIDATE", CSVMeaningLookup, "", nil
	}
	return d, ok
}

func (j CSVTerms) selectFIT(state TableWorkState, ref string, now time.Time, termOnly bool) (TableDisposition, bool) {
	for n, c := range state.Assessments {
		if c.AssessRef != ref || c.Verdict != "FIT" || !termOnly && !now.Before(c.ExpiresAt) || !c.needsPropertyChoice() {
			continue
		}
		if j.refuses(c) || rejectedMeaning(state.RejectedMeanings, c.TermRef, c.Path) {
			return TableDisposition{}, false
		}
		var pub *PublishedMatch
		for _, s := range state.Sources {
			if s.Publication != nil && s.TermRef == c.TermRef && s.Publication.SemanticID == c.TermRef && s.Publication.RevisionID == c.Origin.TermRef {
				pub = s.Publication
				break
			}
		}
		if pub == nil && c.Origin.RequestID != "" {
			var p PublishedMatch
			if json.Unmarshal(c.Published, &p) == nil && p.SemanticID == c.TermRef {
				pub = &p
			}
		}
		m := sourceMeaning(c, pub, state.Sources)
		return csvChoice(c, pub, slices.Delete(slices.Clone(state.Assessments), n, n+1), m, CSVMeaningChosen, "La persona ha scelto questa definizione tra le alternative della colonna."), true
	}
	return TableDisposition{}, false
}
