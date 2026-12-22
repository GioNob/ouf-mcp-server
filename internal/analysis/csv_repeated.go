package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

const CSVNodeKeyRepeated = "NODE_KEY_REPEATED"

// Semantic reports one-based positions. Only retain positions reconstructed
// from the attested plan, never the owner's counterexample text.
type CSVNodeKey struct {
	Node, Step int
	Columns    []int
}

func repeatedKeys(m *RowModel, header []string) []CSVNodeKey {
	positions := make(map[string]int, len(header))
	for i, name := range header {
		positions[name] = i + 1
	}
	known := map[string]CSVNodeKey{}
	for i, n := range m.Plan.Nodes {
		for j, step := range n.Path {
			key, _ := step["key"].([]any)
			if len(key) == 0 || step["recordGroup"] != nil {
				continue
			}
			location := CSVNodeKey{Node: i + 1, Step: j + 1}
			var cols []string
			for _, k := range key {
				col := positions[k.(string)]
				if col == 0 {
					return nil
				}
				cols = append(cols, strconv.Itoa(col))
				location.Columns = append(location.Columns, col)
			}
			label := fmt.Sprintf("NODE_%d_STEP_%d COLUMNS [%s]", i+1, j+1, strings.Join(cols, ", "))
			known[label] = location
		}
	}
	var found []CSVNodeKey
	for _, rule := range m.Result.Rules {
		if rule.Status == "PASS" {
			continue
		}
		pos, ok := known[rule.Counterexample]
		if !ok || rule.Code != CSVNodeKeyRepeated || rule.Owner != "SEMANTIC" || rule.Phase != "VALUES" || rule.Status != "FAIL" {
			return nil
		}
		delete(known, rule.Counterexample)
		found = append(found, pos)
	}
	return found
}

// Recompute offers against the current draft on each authorized read.
// The normal correction command is the only operation that can submit one.
type CSVNodeChoices struct {
	Revision           int64
	ReviewID           string
	Separate, Property *CSVReading
	Exclude            []int
}

func (r CSVRevision) nodeChoices(d TableDraft, items []TableReviewItem) *CSVNodeChoices {
	if len(r.Repeated) == 0 || d.Phase != "DRAFT" || d.AdoptionPending || time.Now().Before(d.LeaseUntil) {
		return nil
	}
	// Only the original draft distinguishes plan overrides from later edits.
	// Older checkpoints lack that revision and remain readable without offers.
	if r.DraftRevision == 0 || r.DraftRevision != d.Revision {
		return nil
	}
	var basis struct {
		Plan struct {
			CSVReading
			Leaves []struct {
				CSVField
				Field, Action string
			}
		}
	}
	if json.Unmarshal(r.Basis, &basis) != nil || len(basis.Plan.Leaves) != len(items) {
		return nil
	}
	plan := basis.Plan.CSVReading
	plan.Reason = "Una descrizione distinta per ogni riga."
	plan.Fields = map[string]CSVField{}
	recordTerms := map[string]bool{}
	for i, l := range basis.Plan.Leaves {
		if items[i].Name != l.Field || items[i].Ordinal != i {
			return nil
		}
		if l.Action != "INCLUDE" {
			// Even an excluded field can override the draft's reason.
			fallback, err := d.Start.CSV.csvLeaf(items[i], CSVField{}, false)
			if err != nil || fallback["reason"] != l.Reason {
				plan.Fields[l.Field] = CSVField{Reason: l.Reason}
			}
			continue
		}
		f := l.CSVField
		target := previewObject(f.Target)
		if target["role"] == "LOCAL_KEY" {
			f = CSVField{Target: f.Target, Reason: f.Reason}
		} else {
			f.Reason = strings.TrimPrefix(f.Reason, items[i].Disposition.meaningPrefix())
			f.Node, _ = target["node"].(string)
			f.Target = nil
			if f.Node == "record" {
				iri, _ := target["propertyIri"].(string)
				recordTerms[iri] = true
				// Omit unchanged default fields to keep the chat command small.
				if f.Reader == "IDENTITY" && len(f.DependsOn)+len(f.Transformations)+len(f.NativeList)+len(f.Codelist)+len(f.Constructor) == 0 {
					fallback, err := d.Start.CSV.csvLeaf(items[i], CSVField{}, target["role"] == "IDENTITY")
					if err == nil && fallback["reason"] == f.Reason {
						continue
					}
				}
			}
		}
		plan.Fields[l.Field] = f
	}
	var nodes []csvObject
	if json.Unmarshal(plan.Nodes, &nodes) != nil {
		return nil
	}
	// Reproduce the original plan before editing. A changed class or column
	// disposition must not silently become part of this choice.
	original, err := BuildCSV(d, items, plan, &r)
	if err != nil {
		return nil
	}
	old, _ := previewObject(r.Basis)["plan"].(csvObject)
	delete(old, "change")
	if Digest(old) != Digest(previewObject(original.Basis)["plan"]) {
		return nil
	}
	for _, loc := range r.Repeated {
		if loc.Node < 1 || loc.Node > len(nodes) {
			return nil
		}
		path, _ := nodes[loc.Node-1]["path"].([]any)
		if loc.Step < 1 || loc.Step > len(path) {
			return nil
		}
		step := path[loc.Step-1].(csvObject)
		step["key"], step["optionalKey"] = []string{}, false
		delete(step, "identityScope")
	}
	choices := &CSVNodeChoices{Revision: d.Revision, ReviewID: d.ReviewID}
	separate := plan
	separate.Nodes, _ = json.Marshal(nodes)
	if _, err := BuildCSV(d, items, separate, &r); err == nil {
		choices.Separate = &separate
	}
	// Removing a link must not orphan descendants, discard other path
	// steps or silently change the meaning of unrelated columns.
	if len(r.Repeated) != 1 {
		return choices
	}
	loc := r.Repeated[0]
	node := nodes[loc.Node-1]
	if len(node["path"].([]any)) != 1 || node["parent"] != "record" {
		return choices
	}
	for _, n := range nodes {
		if n["parent"] == node["id"] {
			return choices
		}
	}
	flat := plan
	flat.Nodes, _ = json.Marshal(slices.Delete(nodes, loc.Node-1, loc.Node))
	flat.Fields = make(map[string]CSVField, len(plan.Fields))
	excluded := slices.Clone(items)
	property := true
	var ordinals []int
	for i, item := range items {
		f, included := plan.Fields[item.Name]
		if !included {
			continue
		}
		if f.Node != node["id"] {
			flat.Fields[item.Name] = f
			continue
		}
		if !slices.Contains(loc.Columns, i+1) {
			return choices
		}
		ordinals = append(ordinals, i)
		excluded[i].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVNodeExclusion}
		c := item.Disposition.Preferred
		if item.Disposition.Kind != "PUBLISHED" || c == nil || recordTerms[c.TermRef] || c.Verdict != "FIT" || c.SubjectRef != d.RowClass.ClassRef ||
			!slices.Equal(c.Path, []string{c.TermRef}) || c.AssessmentBinding != tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash) ||
			!(CSVTerms{Started: r.Started}).proven(*c) || c.Transform.ID != f.Reader || len(f.NativeList)+len(f.Codelist)+len(f.Constructor)+len(f.Transformations) > 0 {
			property = false
		} else {
			recordTerms[c.TermRef] = true
		}
	}
	if len(ordinals) != len(loc.Columns) {
		return choices
	}
	if CanonicalUUID(d.ReviewID) {
		if _, err := BuildCSV(d, excluded, flat, &r); err == nil {
			choices.Exclude = ordinals
		}
	}
	if property {
		flat.Reason = "Conservo i dati direttamente sulla riga."
		for _, i := range ordinals {
			name := items[i].Name
			f := plan.Fields[name]
			f.Node = "record"
			flat.Fields[name] = f
		}
		if _, err := BuildCSV(d, items, flat, &r); err == nil {
			choices.Property = &flat
		}
	}
	return choices
}

const CSVNodeExclusion = "Collegamento escluso per scelta della persona perché più righe indicano lo stesso oggetto."
