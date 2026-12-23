package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

type csvColumnRole uint8

const (
	csvNoProperty csvColumnRole = iota
	csvExcluded
	csvLocalKey
	csvPublished
	csvToApprove
)

// role is the only classification of a CSV column. A verified property that
// still needs THS approval is a property of the row, not a missing one.
func (b *CSVBinding) role(d TableDisposition, field CSVField) csvColumnRole {
	if d.NeedsMeaning() {
		return csvNoProperty
	}
	if field.Target != nil {
		return csvLocalKey
	}
	if d.Kind == "EXCLUDE" {
		return csvExcluded
	}
	if c := d.Preferred; c != nil && c.Codelist != nil && c.Codelist.Hypothesis() && c.Verdict == "FIT" {
		return csvToApprove
	}
	resolved, published := b.csvColumn(d)
	if published {
		return csvPublished
	}
	c := resolved.Preferred
	if liveCSV(b) && resolved.Kind != "OPEN" && resolved.Kind != "PROPOSE" && c != nil && c.Verdict == "FIT" && c.TermRef != "" && c.Group == nil && c.Codelist == nil {
		return csvToApprove
	}
	return csvNoProperty
}

func (r csvColumnRole) hasProperty() bool { return r == csvPublished || r == csvToApprove }

// ErrCSVKeyExcluded is a plan that identifies rows with a column left out.
var ErrCSVKeyExcluded = errors.New("CSV_KEY_EXCLUDED")

// ErrCSVPropertyRepeated identifies a property assigned to two columns.
var ErrCSVPropertyRepeated = errors.New("CSV_PROPERTY_REPEATED")

// CSVColumnRef names a column in a decision, never its values.
type CSVColumnRef struct {
	Ordinal         int
	Name            string
	SearchExhausted bool `json:",omitempty"`
	Grouped         bool `json:",omitempty"`
}

func propertyRef(item TableReviewItem) CSVColumnRef {
	return CSVColumnRef{
		Ordinal: item.Ordinal, Name: item.Name,
		SearchExhausted: item.Search.RemainingSearches(time.Now()) == 0,
		Grouped:         item.Disposition.Kind == "GROUP",
	}
}

type csvRepeatedProperty struct{ columns []CSVColumnRef }

func (*csvRepeatedProperty) Error() string { return ErrCSVPropertyRepeated.Error() }
func (*csvRepeatedProperty) Unwrap() error { return ErrCSVPropertyRepeated }

// Keep the row property first even when its column follows a linked one.
func rowNode(node string) bool { return node == "" || node == "record" }

func propertyPair(a, b CSVColumnRef, firstNode, secondNode string) []CSVColumnRef {
	if !rowNode(firstNode) && rowNode(secondNode) {
		return []CSVColumnRef{b, a}
	}
	return []CSVColumnRef{a, b}
}

func (r CSVReading) chosen(name string, v TableDisposition) string {
	if r.Fields[name].Target != nil || v.Kind == "EXCLUDE" || v.Kind == "OPEN" {
		return ""
	}
	if raw := r.Fields[name].NativeList; len(raw) > 0 && previewObject(raw)["kind"] == "LIST" {
		return csvListIdentifier
	}
	if c := v.Preferred; c != nil && c.Verdict == "FIT" {
		if c.Codelist != nil && c.Codelist.Property != nil {
			return c.Codelist.Property.SemanticID
		}
		return c.TermRef
	}
	if v.Publication != nil {
		return v.Publication.SemanticID
	}
	return ""
}

// PropertyUse reports the winner and the column requiring a new choice.
func (r CSVReading) PropertyUse(items []TableReviewItem, item TableReviewItem, term string) []CSVColumnRef {
	if term == "" || r.Fields[item.Name].Target != nil {
		return nil
	}
	for _, other := range items {
		if other.Ordinal != item.Ordinal && other.Disposition.ReasonCode != CSVMeaningRequired && other.Disposition.ReasonCode != CSVMeaningLookup && r.chosen(other.Name, other.Disposition) == term && !r.sameValue(item, other) {
			return propertyPair(propertyRef(other), propertyRef(item), r.Fields[other.Name].Node, r.Fields[item.Name].Node)
		}
	}
	return nil
}

// CSVProperties projects the current journal over the draft. A correction
// on a newer draft supersedes the journal's old choices.
func (d TableDraft) CSVProperties(items []TableReviewItem, prev *CSVRevision) (CSVReading, []TableReviewItem) {
	if j := d.Terms; j != nil {
		if j.Command.ExpectedRevision == d.Revision {
			items = j.withLinked(items)
		}
		return j.Command.Reading, items
	}
	if prev != nil && prev.Reading != nil {
		return *prev.Reading, items
	}
	return CSVReading{}, items
}

// PropertyConflict returns the column to retain followed by the one to reopen.
func (r CSVReading) PropertyConflict(items []TableReviewItem, n int, v TableDisposition) []CSVColumnRef {
	item := items[n]
	item.Disposition = v
	return r.PropertyUse(items, item, r.chosen(item.Name, v))
}

// Recompute time and search limits on read, including for older journals.
func (j CSVTerms) repeatedColumns(items []TableReviewItem) []CSVColumnRef {
	refs := slices.Clone(j.Repeated)
	for k, ref := range refs {
		if ref.Ordinal >= 0 && ref.Ordinal < len(items) {
			refs[k] = propertyRef(items[ref.Ordinal])
		}
	}
	return refs
}

// FilterCSVProperties removes occupied alternatives from the displayed page.
// The saved proofs remain intact for a subsequent change of plan.
func (d *TableDraft) FilterCSVProperties(items []TableReviewItem, prev *CSVRevision) {
	r, items := d.CSVProperties(items, prev)
	if prev != nil && prev.State == "CHANGES_REQUESTED" {
		d.ReviewScope = prev.TableScope()
	}
	if j := d.Terms; j != nil && j.Command.ExpectedRevision == d.Revision && j.Reason == ErrCSVPropertyRepeated.Error() {
		d.CSVRepeated = j.repeatedColumns(items)
	}
	for n := range d.Items {
		item := &d.Items[n]
		v := &item.Disposition
		if item.Ordinal < 0 || item.Ordinal >= len(items) {
			continue
		}
		self := items[item.Ordinal]
		blocked := func(term string) bool {
			pair := r.PropertyUse(items, self, term)
			return pair != nil && (pair[1].Ordinal == item.Ordinal || pair[1].Grouped || !d.ReviewScope.allows(pair[1].Ordinal))
		}
		v.Alternatives = slices.DeleteFunc(slices.Clone(v.Alternatives), func(c TableCandidate) bool {
			if g := c.Group; g != nil {
				for _, member := range g.Members {
					if !d.ReviewScope.allows(member.Ordinal) {
						return true
					}
				}
			}
			return blocked(c.TermRef)
		})
		if v.NeedsMeaning() {
			v.MeaningOptions = slices.DeleteFunc(slices.Clone(v.MeaningOptions), func(o CSVMeaningOption) bool { return blocked(o.TermRef) })
			if len(v.MeaningOptions) > 0 {
				if v.Preferred != nil && blocked(v.Preferred.TermRef) {
					v.Preferred, v.Publication = nil, nil
					item.EvidenceRefs = []string{}
				}
				continue
			}
		}
		pair := r.PropertyConflict(items, item.Ordinal, *v)
		if pair != nil && pair[0].Ordinal == item.Ordinal && (!d.ReviewScope.allows(pair[1].Ordinal) || pair[1].Grouped) && v.Kind != "GROUP" {
			pair[0], pair[1] = pair[1], pair[0]
		}
		if pair == nil || pair[1].Ordinal != item.Ordinal {
			continue
		}
		// When both choices were automatic, break equal-priority ties
		// by file order, independent of the page being displayed.
		sameRank := rowNode(r.Fields[item.Name].Node) == rowNode(r.Fields[pair[0].Name].Node)
		if sameRank && !pair[0].Grouped && d.ReviewScope.allows(pair[0].Ordinal) && !v.NeedsMeaning() && item.Ordinal < pair[0].Ordinal {
			continue
		}
		d.CSVRepeated = pair
		if v.Kind == "GROUP" {
			continue
		}
		*v = TableDisposition{Kind: "OPEN", ReasonCode: ErrCSVPropertyRepeated.Error()}
		item.EvidenceRefs = []string{}
	}
}

// Remember a refused candidate while looking for an unused alternative.
// If the row wins, retain its proof and ask about the linked column.
func (j *CSVTerms) occupied(r CSVReading, items []TableReviewItem, item TableReviewItem, term string) bool {
	pair := r.PropertyUse(items, item, term)
	if pair == nil || pair[1].Ordinal != item.Ordinal {
		return false
	}
	j.Repeated = pair
	return true
}

func (j *CSVTerms) acceptProperty(items []TableReviewItem, n int, c TableCandidate) {
	j.Repeated = j.Command.Reading.PropertyUse(items, items[n], c.TermRef)
	if j.Repeated == nil {
		j.transitionTerms(fitChoice)
		return
	}
	j.transitionTerms(noFit)
}

func (r CSVReading) repeatedProperty(items []TableReviewItem, leaves []csvObject) error {
	first := map[string]int{}
	for n, leaf := range leaves {
		target, _ := leaf["target"].(csvObject)
		if raw, ok := leaf["target"].(json.RawMessage); ok {
			target = previewObject(raw)
		}
		iri, _ := target["propertyIri"].(string)
		if leaf["action"] != "INCLUDE" || target["role"] == "LOCAL_KEY" {
			continue
		}
		if strings.TrimSpace(iri) == "" {
			return ErrInvalid
		}
		node, _ := target["node"].(string)
		old, seen := first[iri]
		if !seen {
			first[iri] = n
			continue
		}
		if r.sameValue(items[old], items[n]) {
			continue
		}
		previous, _ := leaves[old]["target"].(csvObject)
		prev, _ := previous["node"].(string)
		return &csvRepeatedProperty{propertyPair(propertyRef(items[old]), propertyRef(items[n]), prev, node)}
	}
	return nil
}
