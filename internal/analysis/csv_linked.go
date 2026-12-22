package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// CSVLinkedChoice asks the person which of several proven properties of the
// linked object holds the values of one column.
const CSVLinkedChoice = "CSV_LINKED_PROPERTY_CHOICE"

// linkedOptions returns the properties already found for a column that the plan
// attaches to a linked object. The search assessed them on the class of the
// row only, so their refusal says nothing about the class of that object. A
// property chosen on an older catalog is the only option and is proved again.
func (d TableDraft) linkedOptions(r CSVReading, item TableReviewItem) []TableCandidate {
	b, field := d.Start.CSV, r.Fields[item.Name]
	if !liveCSV(b) || item.Disposition.Kind == "EXCLUDE" || field.Target != nil || field.Node == "" || field.Node == "record" || field.Node == "dataset" {
		return nil
	}
	found := slices.Concat(item.Search.Assessments, item.Disposition.Alternatives)
	if c := item.Disposition.Preferred; c != nil && c.Verdict == "FIT" {
		if len(c.Path) < 2 || c.SubjectRef == d.RowClass.ClassRef && c.AssessmentBinding == tableAssessmentBinding(d.Start, c.SubjectRef, d.CatalogHash) {
			return nil
		}
		found = []TableCandidate{*c}
	}
	var options []TableCandidate
	for _, c := range found {
		if c.Group != nil || c.Codelist != nil || !ValidTableReference(c.TermRef) || slices.ContainsFunc(options, func(o TableCandidate) bool { return o.TermRef == c.TermRef }) {
			continue
		}
		var pub PublishedMatch
		if len(c.Published) == 0 || json.Unmarshal(c.Published, &pub) != nil {
			c.Published = json.RawMessage("null")
		}
		if ref := c.Origin.TermRef; ref != "" {
			for _, s := range item.Search.Sources {
				if s.Publication != nil && s.Publication.RevisionID == ref {
					pub = *s.Publication
					c.Published = publicationJSON(pub)
				}
			}
			if pub.RevisionID != ref {
				continue
			}
		} else if c.Origin.RequestID == "" {
			continue
		}
		c.SubjectRef = d.RowClass.ClassRef
		options = append(options, c)
	}
	return options
}

// provisional fills the columns still to be proved on a linked object, so that
// a dry run can check the shape of the plan before any question or card.
func (d TableDraft) provisional(r CSVReading, items []TableReviewItem) []TableReviewItem {
	out := items
	for n, item := range items {
		options := d.linkedOptions(r, item)
		if len(options) == 0 {
			continue
		}
		if n := slices.IndexFunc(options, func(c TableCandidate) bool { return !r.repeats(out, item, c.TermRef) }); n > 0 {
			options = options[n:]
		}
		if &out[0] == &items[0] {
			out = slices.Clone(items)
		}
		options[0].Verdict = "FIT"
		out[n].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &options[0]}
	}
	return out
}

// repeats reports a property that another column already gives to the same
// object. Only a plan with a local key refuses it.
func (r CSVReading) repeats(items []TableReviewItem, item TableReviewItem, term string) bool {
	node := r.Fields[item.Name].Node
	return r.hasLocalChoice() && slices.ContainsFunc(items, func(other TableReviewItem) bool {
		c := other.Disposition.Preferred
		return other.Ordinal != item.Ordinal && other.Disposition.Kind != "EXCLUDE" && c != nil && c.Verdict == "FIT" && c.TermRef == term && r.Fields[other.Name].Node == node
	})
}

// detached drops links and dependencies of columns excluded after planning.
// An object that loses its last column goes too, with those leading only to it.
func (r CSVReading) detached(items []TableReviewItem) CSVReading {
	left := map[string]bool{}
	fields := maps.Clone(r.Fields)
	for _, item := range items {
		f := fields[item.Name]
		if item.Disposition.Kind != "EXCLUDE" || f.Target != nil {
			continue
		}
		if f.Node != "" && f.Node != "record" {
			left[f.Node] = true
			delete(fields, item.Name)
		} else if len(f.DependsOn) > 0 || f.Reader == "IDENTITY" {
			f.DependsOn = nil
			if f.Reader == "IDENTITY" {
				f.Reader = ""
			}
			fields[item.Name] = f
		}
	}
	r.Fields = fields
	if len(left) == 0 {
		return r
	}
	return r.withoutUnusedNodes(left)
}

func (r CSVReading) withoutUnusedNodes(left map[string]bool) CSVReading {
	var nodes []json.RawMessage
	if json.Unmarshal(r.Nodes, &nodes) != nil {
		return r
	}
	for n := 0; n < len(nodes); n++ {
		var node struct{ ID, Parent string }
		if json.Unmarshal(nodes[n], &node) != nil || !left[node.ID] {
			continue
		}
		used := slices.ContainsFunc(nodes, func(raw json.RawMessage) bool {
			var other struct{ Parent string }
			return json.Unmarshal(raw, &other) == nil && other.Parent == node.ID
		})
		for _, f := range r.Fields {
			used = used || f.Node == node.ID
		}
		if !used {
			nodes = slices.Delete(nodes, n, n+1)
			left[node.Parent] = true
			n = -1
		}
	}
	r.Nodes = nil
	if len(nodes) > 0 {
		r.Nodes, _ = json.Marshal(nodes)
	}
	return r
}

// HasLinked reports whether the plan creates objects linked to the row.
func (r CSVReading) HasLinked() bool {
	var nodes []json.RawMessage
	return json.Unmarshal(r.Nodes, &nodes) == nil && len(nodes) > 0
}

// HasLinked reads the plan that the person confirms, not a later draft.
func (r CSVRevision) HasLinked() bool {
	var basis struct{ Plan CSVReading }
	return json.Unmarshal(r.Basis, &basis) == nil && basis.Plan.HasLinked()
}

// withLinked shows the properties proved on their linked object as chosen.
// The draft keeps its own state until Install writes the final proofs.
func (j CSVTerms) withLinked(items []TableReviewItem) []TableReviewItem {
	if len(j.Linked) == 0 {
		return items
	}
	items = slices.Clone(items)
	for n, c := range j.Linked {
		if n < len(items) {
			if items[n].Disposition.hasMeaning() && items[n].Disposition.Preferred != nil && items[n].Disposition.Preferred.TermRef == c.TermRef {
				continue
			}
			items[n].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &c}
		}
	}
	return items
}

// tryLinked proves one option on the whole path from the row. Each answer is
// saved before the next call. One proof is used, several go to the person.
func (j *CSVTerms) tryLinked(d TableDraft, items []TableReviewItem, options []TableCandidate, assess func([]TableReviewItem) (TableCandidate, bool, error)) error {
	if j.Tried < len(options) {
		option := options[j.Tried]
		trial := slices.Clone(items)
		trial[j.Index].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &option}
		fresh, fit, err := assess(trial)
		if err != nil && !errors.As(err, new(candidateExpired)) {
			return err
		}
		j.Tried++
		if err == nil && fit && !j.Command.Reading.repeats(items, items[j.Index], fresh.TermRef) {
			j.Fits = append(j.Fits, fresh)
		}
		if j.Tried < len(options) {
			return nil
		}
	}
	usable := slices.DeleteFunc(slices.Clone(j.Fits), j.refuses)
	if len(usable) == 0 && j.Unverifiable == "" {
		// Only refused terms are left. The collection names them.
		usable = j.Fits[:min(1, len(j.Fits))]
	}
	switch len(usable) {
	case 0:
		j.transitionTerms(noFit)
	case 1:
		if j.Linked == nil {
			j.Linked = map[int]TableCandidate{}
		}
		// Keep the discovery identity of the selected path. Reassessment
		// after adoption uses the publication as its new proof source.
		fit := usable[0]
		if old, ok := j.Linked[j.Index]; !ok || old.Origin.RequestID == "" || old.TermRef != fit.TermRef || !slices.Equal(old.Path, fit.Path) {
			j.Linked[j.Index] = fit
		}
		j.Refreshed[j.Index] = fit
		j.transitionTerms(fitChoice)
	default:
		j.Fits = usable
		j.transitionTerms(severalFits)
		return nil
	}
	j.Tried, j.Fits = 0, nil
	return nil
}

func (j CSVTerms) refuses(c TableCandidate) bool {
	if j.Unverifiable != "" && (c.TermRef == j.Unverifiable || slices.ContainsFunc(c.Terms, func(term CSVTerm) bool { return term.SemanticID == j.Unverifiable })) {
		return true
	}
	return slices.ContainsFunc(slices.Concat(j.Missing, j.Refused), func(t CSVTermUse) bool {
		return (t.Outcome == "REJECTED" || t.Outcome == "CHANGES_REQUESTED") && (t.SemanticID == c.TermRef || slices.ContainsFunc(c.Terms, func(v CSVTerm) bool { return v.SemanticID == t.SemanticID }))
	})
}

type candidateExpired struct{ error }

func (e candidateExpired) Unwrap() error { return e.error }

var ErrCSVNodeEvidence = errors.New("CSV_NODE_EVIDENCE_INVALID")

// Before discovery a missing FIT cannot supply a leaf yet. Check the
// possible references without rewriting names or inventing any receipts.
func (r CSVReading) checkNodeEvidence(items []TableReviewItem) error {
	if len(r.Nodes) == 0 {
		return nil
	}
	ids := map[string]bool{"file": true}
	for _, item := range items {
		field := r.Fields[item.Name]
		if field.Target != nil || len(field.NativeList) != 0 && previewObject(field.NativeList)["kind"] == "LIST" {
			ids[item.Name] = true
		} else if item.Disposition.Kind != "EXCLUDE" {
			ids[item.Name] = true
			ids[fmt.Sprintf("assessment-%d", item.Ordinal)] = true
		}
	}
	_, err := r.resolveNodeEvidence(ids, nil)
	return err
}

// Resolve column names only against evidence emitted for this basis.
func (r CSVReading) nodeEvidence(leaves, evidence []csvObject) (json.RawMessage, error) {
	ids := map[string]bool{}
	for _, e := range evidence {
		ids[e["id"].(string)] = true
	}
	columns := map[string]string{}
	for _, leaf := range leaves {
		refs, _ := leaf["evidenceRefs"].([]string)
		if leaf["action"] == "INCLUDE" && len(refs) > 0 {
			columns[leaf["field"].(string)] = refs[len(refs)-1]
		}
	}
	return r.resolveNodeEvidence(ids, columns)
}

func (r CSVReading) resolveNodeEvidence(ids map[string]bool, columns map[string]string) (json.RawMessage, error) {
	var nodes []csvObject
	if json.Unmarshal(r.Nodes, &nodes) != nil {
		return nil, ErrInvalid
	}
	if len(nodes) == 0 {
		return r.Nodes, nil
	}
	invalid := false
	for _, node := range nodes {
		var refs []string
		rawRefs, ok := node["evidenceRefs"].([]any)
		if !ok {
			return nil, ErrInvalid
		}
		for _, raw := range rawRefs {
			id, ok := raw.(string)
			if !ok {
				return nil, ErrInvalid
			}
			if !ids[id] {
				id = columns[id]
				if !ids[id] {
					invalid = true
					id = "file"
				}
			}
			if !slices.Contains(refs, id) {
				refs = append(refs, id)
			}
		}
		node["evidenceRefs"] = refs
	}
	r.Nodes, _ = json.Marshal(nodes)
	if invalid {
		return nil, &CSVKeyPropertyError{Cause: ErrCSVNodeEvidence, NodePlan: &r}
	}
	return r.Nodes, nil
}

// ErrCSVNodeKey is a linked object whose key cannot tell the rows apart.
var ErrCSVNodeKey = errors.New("CSV_NODE_KEY_NOT_UNIQUE")

// unkeyed finds the first linked object identified by values that repeat or
// are missing. UDP would hold the whole lot after the confirmation. The counts
// cover the whole file, so Semantic decides alone on conditional groups and on
// optional keys. A local or excluded column is never a key. The second
// result is the same plan with one separate object for each row. Semantic
// still decides a joint key that the counts of its columns cannot refute.
func (r CSVReading) unkeyed(src csvSource, items []TableReviewItem) ([]CSVColumnRef, *CSVReading) {
	var nodes []csvObject
	if len(r.Nodes) == 0 || json.Unmarshal(r.Nodes, &nodes) != nil {
		return nil, nil
	}
	whole := len(r.Groups) == 0 || len(r.Groups) == 1 && len(r.Groups[0].When) == 0
	var columns []CSVColumnRef
	for _, node := range nodes {
		path, _ := node["path"].([]any)
		for _, value := range path {
			step, _ := value.(csvObject)
			key, _ := step["key"].([]any)
			if len(key) == 0 || step["recordGroup"] != nil {
				continue
			}
			var refs []CSVColumnRef
			counted := whole && step["optionalKey"] != true
			unusable, missing, unique, pairs := false, false, false, int64(1)
			for _, k := range key {
				n := slices.IndexFunc(items, func(i TableReviewItem) bool { return i.Name == k })
				if n < 0 {
					return nil, nil
				}
				col := src.Observed.Columns[items[n].Name]
				refs = append(refs, CSVColumnRef{n, items[n].Name})
				unusable = unusable || r.Fields[items[n].Name].Target != nil || items[n].Disposition.Kind == "EXCLUDE"
				missing = missing || col.NullCount != 0
				unique = unique || col.DistinctCount == src.Observed.RowCount
				if pairs < src.Observed.RowCount {
					pairs *= min(col.DistinctCount, src.Observed.RowCount)
				}
			}
			if !unusable && (!counted || !missing && (unique || len(key) > 1 && pairs >= src.Observed.RowCount)) {
				continue
			}
			if columns == nil {
				columns = refs
			}
			step["key"], step["optionalKey"] = []string{}, false
			delete(step, "identityScope")
		}
	}
	if columns == nil {
		return nil, nil
	}
	r.Nodes, _ = json.Marshal(nodes)
	return columns, &r
}
