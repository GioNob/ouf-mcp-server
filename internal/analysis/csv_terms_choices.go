package analysis

import (
	"slices"
	"strings"
	"time"
)

// Resolve one outstanding correction from the complete authorized snapshot.
// A new draft revision can resolve one ordinal while others still need a
// decision. Do not copy the other columns into the public page.
func (d TableDraft) CSVCorrection(items []TableReviewItem, previous *CSVRevision) TableDraft {
	j := *d.Terms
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
		return TableItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition, RemainingAttempts: item.Search.RemainingSearches(now)}
	}
	if j.Reason == "NO_FIT_CANDIDATE" {
		// One decision covers every column without a property. A fresh
		// assessment can also refuse a property that the draft still shows.
		var missing []TableItem
		for _, item := range items {
			if j.NeedsTerm(item) && (d.Start.CSV.role(item.Disposition, CSVField{}) == csvNoProperty || current && item.Ordinal == j.Index) {
				if j.Search == nil {
					j.Index, j.Search = item.Ordinal, &item.Search
				}
				missing = append(missing, column(item))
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
		return d
	}
	return d.resumePlan(items, previous)
}

// Nothing is left to correct. Offer the same plan on the new revision if it
// still holds, so that the decisions already taken are not composed again.
func (d TableDraft) resumePlan(items []TableReviewItem, previous *CSVRevision) TableDraft {
	if j := d.Terms; j.Command.ExpectedRevision != d.Revision && j.RowClass == d.RowClass.ClassRef {
		plan := j.Command.Reading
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
func (j CSVTerms) SelectFIT(state TableWorkState, ref string, now time.Time) (TableDisposition, bool) {
	for n, c := range state.Assessments {
		if c.AssessRef != ref || c.Verdict != "FIT" || !now.Before(c.ExpiresAt) || c.Group != nil || c.Codelist != nil {
			continue
		}
		for _, t := range slices.Concat(j.Missing, j.Refused) {
			if (t.Outcome == "REJECTED" || t.Outcome == "CHANGES_REQUESTED") && (t.SemanticID == c.TermRef || slices.ContainsFunc(c.Terms, func(v CSVTerm) bool { return v.SemanticID == t.SemanticID })) {
				return TableDisposition{}, false
			}
		}
		disp := TableDisposition{Kind: "CANDIDATE", Preferred: &c, Alternatives: slices.Delete(slices.Clone(state.Assessments), n, n+1)}
		for _, s := range state.Sources {
			if s.Publication != nil && s.RequestID == "" && s.Publication.RevisionID == c.Origin.TermRef {
				disp.Kind, disp.Publication = "PUBLISHED", s.Publication
				break
			}
		}
		return disp, true
	}
	return TableDisposition{}, false
}
