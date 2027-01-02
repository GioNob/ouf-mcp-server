package analysis

import (
	"encoding/json"
	"reflect"
	"slices"
)

func excludedMeaning(name, reason string) csvObject {
	return csvObject{"field": name, "action": "EXCLUDE", "verdict": "ABSTAIN", "reason": reason, "policyRef": csvAccessPolicy, "dataAccessLabel": "RESTRICTED", "accessReason": csvRestrictedReason, "evidenceRefs": []any{"file"}, "alternatives": []any{}, "dependsOn": []any{}}
}

// Work only on disposable copies of the frozen origin. Shared pieces have
// one identity and one content, even when several columns cite them.
type meaningParts struct {
	byID  map[string]csvObject
	order []any
}

func (p *meaningParts) add(v csvObject) error {
	id, _ := v["id"].(string)
	if id == "" {
		return ErrProfile
	}
	if p.byID == nil {
		p.byID = map[string]csvObject{}
		p.order = []any{}
	}
	if prior, ok := p.byID[id]; ok {
		if !reflect.DeepEqual(prior, v) {
			return ErrProfile
		}
		return nil
	}
	p.byID[id] = v
	p.order = append(p.order, v)
	return nil
}
func (p meaningParts) ordered(before any, refresh bool) []any {
	rows, _ := before.([]any)
	prior, _ := indexedMeaningObjects(before)
	if refresh {
		return slices.DeleteFunc(rows, func(v any) bool { obj, _ := v.(csvObject); id, _ := obj["id"].(string); return p.byID[id] == nil })
	}
	if reflect.DeepEqual(prior, p.byID) {
		return rows
	}
	if p.order == nil {
		return []any{}
	}
	return p.order
}
func (a CSVMeaningOffers) compose(raw json.RawMessage, m csvMeaningChange, retired []retiredColumn) (json.RawMessage, error) {
	doc := previewObject(raw)
	h, e := rowHash(doc)
	if e != nil || h != m.OriginBasisHash {
		return nil, ErrConflict
	}
	plan, _ := doc["plan"].(csvObject)
	leaves, _ := plan["leaves"].([]any)
	refresh := m.Columns == nil
	if len(leaves) == 0 || len(leaves) != len(a.Columns) || !refresh && len(leaves) != len(m.Columns) {
		return nil, ErrProfile
	}
	var nodes, proofs meaningParts
	old, err := indexedMeaningObjects(doc["evidence"])
	if err != nil || old["file"] == nil {
		return nil, ErrProfile
	}
	for _, id := range []string{"file", readerMarker} {
		if old[id] != nil {
			if err := proofs.add(old[id]); err != nil {
				return nil, err
			}
		}
	}
	retiredByColumn := map[int][]string{}
	for _, c := range retired {
		retiredByColumn[c.Ordinal] = c.OptionIDs
	}
	removed := map[string]bool{}
	for n, col := range a.Columns {
		leaf, _ := leaves[n].(csvObject)
		name, _ := leaf["field"].(string)
		if name == "" || n != col.Ordinal {
			return nil, ErrProfile
		}
		if refresh {
			if ids := retiredByColumn[n]; len(ids) > 0 && !slices.ContainsFunc(col.Options, func(o meaningOption) bool {
				return !slices.Contains(ids, o.OptionID) && reflect.DeepEqual(previewObject(o.Leaf), leaf)
			}) {
				removed[name] = true
			}
			continue
		}
		c := m.Columns[n]
		if c.Ordinal == nil || *c.Ordinal != n || c.Open == nil {
			return nil, ErrProfile
		}
		if c.Action == "EXCLUDE" {
			leaves[n] = excludedMeaning(name, "Esclusa dalla persona in THS.")
			continue
		}
		id := c.OptionID
		if c.Action == "KEEP" && len(col.Options) == 1 {
			id = col.Options[0].OptionID
		}
		i := slices.IndexFunc(col.Options, func(o meaningOption) bool { return o.OptionID == id })
		if i < 0 {
			return nil, ErrProfile
		}
		opt := col.Options[i]
		if c.Action != "KEEP" {
			leaf = previewObject(opt.Leaf)
		}
		if leaf == nil || leaf["field"] != name {
			return nil, ErrProfile
		}
		if *c.Open {
			leaf["dataAccessLabel"], leaf["accessReason"] = "OPEN", csvOpenReason
		} else {
			leaf["dataAccessLabel"], leaf["accessReason"] = "RESTRICTED", csvRestrictedReason
		}
		leaves[n] = leaf
		for _, part := range opt.Nodes {
			if err := nodes.add(previewObject(part)); err != nil {
				return nil, err
			}
		}
		for _, part := range opt.Evidence {
			if err := proofs.add(previewObject(part)); err != nil {
				return nil, err
			}
		}
	}
	if refresh {
		for changed := true; changed; {
			changed = false
			for _, v := range leaves {
				l := v.(csvObject)
				name := l["field"].(string)
				deps, _ := l["dependsOn"].([]any)
				for _, d := range deps {
					dep, _ := d.(string)
					if removed[dep] && !removed[name] {
						removed[name] = true
						changed = true
					}
				}
			}
		}
	}
	all, err := indexedMeaningObjects(plan["nodes"])
	if err != nil {
		return nil, err
	}
	used := map[string]bool{}
	keep := func(v csvObject) error {
		refs, _ := v["evidenceRefs"].([]any)
		for _, ref := range refs {
			id, _ := ref.(string)
			if err := proofs.add(old[id]); err != nil {
				return err
			}
		}
		return nil
	}
	for i, v := range leaves {
		leaf := v.(csvObject)
		name := leaf["field"].(string)
		if removed[name] {
			leaves[i] = excludedMeaning(name, refreshReason)
			continue
		}
		if ref, ok := leaf["valueMapRef"].(string); ok {
			used[ref] = true
		}
		if refresh {
			if err := keep(leaf); err != nil {
				return nil, err
			}
			target, _ := leaf["target"].(csvObject)
			id, _ := target["node"].(string)
			for all[id] != nil && nodes.byID[id] == nil {
				node := all[id]
				if nodes.add(node) != nil || keep(node) != nil {
					return nil, ErrProfile
				}
				id, _ = node["parent"].(string)
			}
		}
	}
	maps, ok := plan["valueMaps"].([]any)
	if !ok {
		return nil, ErrProfile
	}
	plan["valueMaps"] = slices.DeleteFunc(maps, func(v any) bool { obj, _ := v.(csvObject); id, _ := obj["valueMapRef"].(string); return !used[id] })
	plan["nodes"] = nodes.ordered(plan["nodes"], refresh)
	doc["evidence"] = proofs.ordered(doc["evidence"], refresh)
	delete(plan, "change")
	doc["revision"] = m.Revision
	return json.Marshal(doc)
}
