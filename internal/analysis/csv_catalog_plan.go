package analysis

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
)

// catalogModel resolves the full path of a node with the same rules as
// the eventual row model.
func (r CSVReading) catalogModel(root string) (RowModel, error) {
	var m RowModel
	m.Plan.Roots = map[string]string{"record": root, "dataset": csvDataset}
	if len(r.Nodes) > 0 && json.Unmarshal(r.Nodes, &m.Plan.Nodes) != nil {
		return m, ErrInvalid
	}
	err := m.validateProjection()
	return m, err
}

func catalogHopsMatch(steps []map[string]any, hops []csvCatalogHop, exact bool) bool {
	if len(steps) != len(hops) {
		return false
	}
	for n, step := range steps {
		if step["direction"] != "FORWARD" || step["classIri"] != hops[n].Class || exact && step["propertyIri"] != hops[n].Relation {
			return false
		}
	}
	return true
}

// catalogReadings prepares isolated plans. A named object keeps its role
// and identity. An unassigned column requires a choice before reusing a node.
func (r CSVReading) catalogReadings(root string, item TableReviewItem, path []csvCatalogHop) ([]csvCatalogFit, error) {
	m, err := r.catalogModel(root)
	if err != nil {
		return nil, err
	}
	old := r.Fields[item.Name].Node
	parents := make(map[string]string, len(m.Plan.Nodes))
	for _, node := range m.Plan.Nodes {
		parents[node.ID] = node.Parent
	}
	under := func(id, ancestor string) bool {
		for id != "" {
			if id == ancestor {
				return true
			}
			id = parents[id]
		}
		return false
	}
	if len(path) == 0 {
		return []csvCatalogFit{{Reading: r.catalogRebind(item.Name, old, "record"), Node: "record"}}, nil
	}
	if under(old, "record") && catalogHopsMatch(m.Paths[old], path, true) {
		return []csvCatalogFit{{Reading: r, Node: old}}, nil
	}
	// A correction preserves the keys, group and scope of its known object.
	if under(old, "record") && catalogHopsMatch(m.Paths[old], path, false) {
		corrected, err := r.replaceCatalogPath(item.Name, old, path)
		return []csvCatalogFit{{Reading: corrected, Node: corrected.Fields[item.Name].Node}}, err
	}
	var choices []csvCatalogFit
	if old == "" || old == "record" {
		for _, node := range m.Plan.Nodes {
			if !under(node.ID, "record") || len(m.Paths[node.ID]) > len(path) || len(m.Paths[node.ID]) == 0 ||
				!catalogHopsMatch(m.Paths[node.ID], path[:len(m.Paths[node.ID])], true) {
				continue
			}
			var headings []string
			for name, f := range r.Fields {
				if under(f.Node, node.ID) {
					headings = append(headings, name)
				}
			}
			if len(headings) == 0 {
				continue
			}
			slices.Sort(headings)
			same, err := r.appendCatalogPath(item, path[len(m.Paths[node.ID]):], node.ID, old)
			if err != nil {
				return nil, err
			}
			choices = append(choices, csvCatalogFit{Reading: same, Node: same.Fields[item.Name].Node,
				Role: "Lo stesso oggetto descritto da «" + tablePrefix(headings[0], 45) + "»"})
		}
	}
	separate, err := r.appendCatalogPath(item, path, "record", old)
	if err != nil {
		return nil, err
	}
	role := ""
	if len(choices) > 0 {
		role = "Un oggetto diverso"
	}
	return append(choices, csvCatalogFit{Reading: separate, Node: separate.Fields[item.Name].Node, Role: role}), nil
}

func catalogNodeID(parent string, ordinal, n int, hop csvCatalogHop) string {
	return "collegato-" + Digest([]any{parent, ordinal, n, hop})[:16]
}

func (r CSVReading) appendCatalogPath(item TableReviewItem, hops []csvCatalogHop, parent, old string) (CSVReading, error) {
	var nodes []csvObject
	if len(r.Nodes) > 0 && json.Unmarshal(r.Nodes, &nodes) != nil {
		return r, ErrInvalid
	}
	for n, hop := range hops {
		id := catalogNodeID(parent, item.Ordinal, n, hop)
		if !slices.ContainsFunc(nodes, func(node csvObject) bool { return node["id"] == id }) {
			nodes = append(nodes, csvObject{"id": id, "parent": parent, "portion": "", "reason": "La colonna descrive un oggetto collegato.", "evidenceRefs": []string{"file"},
				"path": []csvObject{{"propertyIri": hop.Relation, "classIri": hop.Class, "direction": "FORWARD", "key": []string{}, "optionalKey": false}}})
		}
		parent = id
	}
	if len(nodes) > 0 {
		r.Nodes, _ = json.Marshal(nodes)
	}
	return r.catalogRebind(item.Name, old, parent), nil
}

func (r CSVReading) replaceCatalogPath(name, old string, hops []csvCatalogHop) (CSVReading, error) {
	var nodes []csvObject
	if json.Unmarshal(r.Nodes, &nodes) != nil {
		return r, ErrInvalid
	}
	byID := map[string]csvObject{}
	for _, node := range nodes {
		id, _ := node["id"].(string)
		byID[id] = node
	}
	var chain []csvObject
	for id := old; id != "record"; {
		node := byID[id]
		if node == nil {
			return r, ErrInvalid
		}
		chain = append(chain, node)
		id, _ = node["parent"].(string)
	}
	parent, index := "record", 0
	for _, node := range slices.Backward(chain) {
		id := node["id"].(string)
		steps := node["path"].([]any)
		changed := parent != node["parent"]
		for n, step := range steps {
			changed = changed || step.(map[string]any)["propertyIri"] != hops[index+n].Relation
		}
		if changed {
			// A replacement is first proved only for the current column.
			// Keep any old branch reachable from another column.
			node = maps.Clone(node)
			path := make([]csvObject, len(steps))
			for n, step := range steps {
				path[n] = maps.Clone(step.(map[string]any))
				path[n]["propertyIri"] = hops[index+n].Relation
			}
			id = "collegato-" + Digest([]any{parent, node["id"], path})[:16]
			node["id"], node["parent"], node["path"] = id, parent, path
			if !slices.ContainsFunc(nodes, func(n csvObject) bool { return n["id"] == id }) {
				nodes = append(nodes, node)
			}
		}
		parent, index = id, index+len(steps)
	}
	r.Nodes, _ = json.Marshal(nodes)
	return r.catalogRebind(name, old, parent), nil
}

func (r CSVReading) catalogRebind(name, old, node string) CSVReading {
	r.Fields = maps.Clone(r.Fields)
	if r.Fields == nil {
		r.Fields = map[string]CSVField{}
	}
	field := r.Fields[name]
	field.Node = node
	r.Fields[name] = field
	if old != "" && old != node && old != "record" && old != "dataset" {
		r = r.withoutUnusedNodes(map[string]bool{old: true})
	}
	return r
}

func (j *CSVTerms) catalogAssessStep(d TableDraft, items []TableReviewItem, assess func(CSVTerms, []TableReviewItem) (TableCandidate, bool, error)) error {
	f := j.Frontier
	item := items[j.Index]
	if f.Checked < len(f.Options) && j.CatalogChecks < csvCatalogCheckLimit {
		option := f.Options[f.Checked]
		plans, err := j.Command.Reading.catalogReadings(d.RowClass.ClassRef, item, option.Path)
		if err != nil {
			return err
		}
		target := tableTarget(item.Ordinal, d.RowClass.ClassRef, option.Property.TermRef)
		c := TableCandidate{TermRef: option.Property.TermRef, SubjectRef: target.SubjectRef, Path: target.Path, Transform: target.Transform,
			Origin: TableCandidateRef{TermRef: option.Property.Publication.RevisionID}, TableAssessment: TableAssessment{Published: publicationJSON(*option.Property.Publication)}}
		trialItems := slices.Clone(items)
		trialItems[j.Index].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &c}
		trial := *j
		if f.PlanIndex < 0 || f.PlanIndex >= len(plans) {
			return ErrConflict
		}
		plan := plans[f.PlanIndex]
		trial.Command.Reading = plan.Reading
		c.Transform = d.Start.CSV.csvTransform(item.Ordinal, option.Property, f.TextFallback || option.ObjectProperty || plan.Reading.TextOnly(item))
		fresh, fit, err := assess(trial, trialItems)
		if err != nil {
			return err
		}
		j.CatalogChecks++
		if !f.TextFallback && fresh.retryAsText() {
			f.TextFallback = true
			return nil
		}
		f.TextFallback = false
		f.PlanIndex++
		if f.PlanIndex == len(plans) {
			f.Checked++
			f.PlanIndex = 0
		}
		if j.CatalogChecks == csvCatalogCheckLimit && f.Checked < len(f.Options) {
			f.Truncated = true
		}
		if fit && fresh.Group == nil && fresh.Codelist == nil && !rejectedMeaning(item.Search.RejectedMeanings, fresh.TermRef, fresh.Path) && !j.refuses(fresh) && !j.occupied(plan.Reading, items, item, fresh) {
			plan.Candidate = fresh
			plan.Path = option.Path
			plan.Reading = CSVReading{}
			plan.Label = j.catalogOptionMeaning(option)
			f.Fits = append(f.Fits, plan)
		}
		return nil
	}
	f.Truncated = f.Truncated || f.Checked < len(f.Options)
	if f.Direct && !f.DirectOnly && len(f.Fits) == 0 {
		f.PlanIndex = 0
		f.Direct, f.Head, f.Probe, f.Checked, f.Options = false, 0, 0, 0, nil
		f.Truncated = f.Truncated || f.SeedTruncated
		j.transitionTerms(expandCatalog)
		return nil
	}
	if f.Truncated && len(f.Fits) < 2 {
		j.transitionTerms(incompleteCatalog)
		return nil
	}
	switch len(f.Fits) {
	case 0:
		if len(f.Gaps) > 0 && j.Mirror == nil {
			if !f.PlanChecked {
				f.PlanChecked = true
				j.planRelations()
				if f.Checked < len(f.Options) {
					return nil
				}
			}
			if !f.HintsChecked {
				f.HintsChecked = true
				j.relationHints(items)
				if f.Checked < len(f.Options) {
					return nil
				}
			}
			j.transitionTerms(discoverRelation)
			return nil
		}
		j.transitionTerms(noFit)
	case 1:
		if err := j.commitCatalogFit(f.Fits[0]); err != nil {
			return err
		}
		j.discardFrontier()
		j.acceptProperty(items, j.Index, f.Fits[0].Candidate)
	default:
		j.transitionTerms(severalFits)
	}
	return nil
}

func (j *CSVTerms) commitCatalogFit(fit csvCatalogFit) error {
	f := j.Frontier
	plans, err := j.Command.Reading.catalogReadings(f.Root, TableReviewItem{Name: f.Column, Ordinal: f.Ordinal}, fit.Path)
	if err != nil {
		return err
	}
	n := slices.IndexFunc(plans, func(plan csvCatalogFit) bool { return plan.Node == fit.Node && plan.Role == fit.Role })
	if n < 0 {
		return ErrConflict
	}
	j.Command.Reading = plans[n].Reading
	if j.Linked == nil {
		j.Linked = map[int]TableCandidate{}
	}
	if j.Refreshed == nil {
		j.Refreshed = map[int]TableCandidate{}
	}
	j.Linked[j.Index], j.Refreshed[j.Index] = fit.Candidate, fit.Candidate
	return nil
}

func (j CSVTerms) catalogOptionMeaning(option csvCatalogOption) string {
	display := func(iri string) string {
		s := j.CatalogLabels[iri]
		if meaning := j.CatalogMeanings[iri]; meaning != "" && !strings.EqualFold(s, meaning) {
			s += " (" + meaning + ")"
		}
		return s
	}
	var parts []string
	for _, step := range option.Path {
		if label := display(step.Relation); label != "" {
			parts = append(parts, label)
		}
	}
	if property := display(option.Property.TermRef); property != "" {
		parts = append(parts, property)
	}
	return tablePrefix(strings.Join(parts, " → "), 240)
}

// CSVCatalogChoice binds the decision to the exact trial plan and receipt.
type CSVCatalogChoice struct {
	AssessRef, Selection, Meaning, Role string
}

func (j CSVTerms) canChooseCatalog() bool {
	return j.Frontier != nil && (j.Reason == CSVLinkedChoice || j.SearchExhausted() && len(j.Frontier.Fits) > 0)
}

// Recheck saved trials against the current review before display or adoption.
func (j *CSVTerms) filterCatalog(items []TableReviewItem, scope *CSVReviewScope) {
	j.ReviewScope = scope
	if j.Frontier == nil || j.Index < 0 || j.Index >= len(items) {
		return
	}
	f := *j.Frontier
	item := items[j.Index]
	f.Fits = slices.DeleteFunc(slices.Clone(f.Fits), func(fit csvCatalogFit) bool {
		r := j.Command.Reading.catalogRebind(item.Name, "", fit.Node)
		c := fit.Candidate
		return c.Group != nil || rejectedMeaning(item.Search.RejectedMeanings, c.TermRef, c.Path) || scope.BlocksProperty(r.PropertyPathUse(items, item, c.TermRef, c.Path), item.Ordinal)
	})
	j.Frontier = &f
}

func (j CSVTerms) CatalogChoices() []CSVCatalogChoice {
	if !j.canChooseCatalog() {
		return nil
	}
	var choices []CSVCatalogChoice
	for _, fit := range j.Frontier.Fits {
		choices = append(choices, CSVCatalogChoice{fit.Candidate.AssessRef, j.catalogSelection(fit), fit.Label, fit.Role})
	}
	return choices
}

func (j CSVTerms) CatalogChoiceColumn() string {
	if j.Frontier != nil {
		return j.Frontier.Column
	}
	return ""
}

func (j CSVTerms) catalogSelection(fit csvCatalogFit) string {
	return Digest([]any{j.Pin, j.Index, fit.Candidate.AssessRef, fit.Path, fit.Node, fit.Role})
}

func (j *CSVTerms) ApplyCatalogChoice(ordinal int, ref, selection string, columns ...TableReviewItem) bool {
	j.filterCatalog(columns, j.ReviewScope)
	if j.Index != ordinal || !j.canChooseCatalog() {
		return false
	}
	for _, fit := range j.Frontier.Fits {
		if fit.Candidate.AssessRef == ref && j.catalogSelection(fit) == selection {
			if err := j.commitCatalogFit(fit); err != nil {
				return false
			}
			var p PublishedMatch
			if json.Unmarshal(fit.Candidate.Published, &p) == nil && p.SemanticID == fit.Candidate.TermRef {
				if j.Chosen == nil {
					j.Chosen = map[int]string{}
				}
				j.Chosen[ordinal] = meaningVersion(p, fit.Candidate.Path)
			}
			j.transitionTerms(acceptCatalogChoice)
			if ordinal >= 0 && ordinal < len(columns) {
				if pair := j.Command.Reading.PropertyPathUse(columns, columns[ordinal], fit.Candidate.TermRef, fit.Candidate.Path); pair != nil {
					j.Repeated = pair
					j.transitionTerms(noFit)
				}
			}
			j.Serial++
			return true
		}
	}
	return false
}
