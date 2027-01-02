package analysis

import (
	"reflect"
	"slices"
)

const refreshReason = "Significato da verificare nel catalogo corrente."

// Match unchanged leaves against the original proposal, even after an
// intervening selection. Use the same piece checks for shared nodes and
// evidence as for a completed card, without recording a human choice.
func (a CSVMeaningOffers) verifyRefresh(base, doc csvObject, retired []retiredColumn) error {
	original, _ := base["plan"].(csvObject)
	plan, _ := doc["plan"].(csvObject)
	prior, _ := original["leaves"].([]any)
	leaves, _ := plan["leaves"].([]any)
	before, hadChange := original["change"]
	after, hasChange := plan["change"]
	if len(prior) != len(a.Columns) || len(leaves) != len(prior) || hasChange && (!hadChange || !reflect.DeepEqual(before, after)) {
		return ErrProfile
	}
	// The note belongs to the correction that MCP sent. The owner's own
	// check may leave it out, but can neither add nor alter it.
	delete(plan, "change")
	affected := map[string]bool{}
	dependents := map[string][]string{}
	for _, v := range prior {
		leaf, _ := v.(csvObject)
		name, _ := leaf["field"].(string)
		deps, _ := leaf["dependsOn"].([]any)
		for _, dep := range deps {
			field, _ := dep.(string)
			dependents[field] = append(dependents[field], name)
		}
	}
	last := -1
	var queue []string
	for _, c := range retired {
		n := c.Ordinal
		if n <= last || n >= len(a.Columns) || a.Columns[n].Use != "VALUE" || len(c.OptionIDs) == 0 || len(c.OptionIDs) > len(a.Columns[n].Options) {
			return ErrProfile
		}
		last = n
		for i, id := range c.OptionIDs {
			if id == "" || slices.Contains(c.OptionIDs[:i], id) || !slices.ContainsFunc(a.Columns[n].Options, func(o meaningOption) bool { return o.OptionID == id }) {
				return ErrProfile
			}
		}
		leaf, _ := prior[n].(csvObject)
		field, _ := leaf["field"].(string)
		queue = append(queue, field)
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if !affected[name] {
			affected[name] = true
			queue = append(queue, dependents[name]...)
		}
	}
	pieces := make([]meaningSelection, len(prior))
	for n, col := range a.Columns {
		leaf, _ := leaves[n].(csvObject)
		name, _ := leaf["field"].(string)
		if !reflect.DeepEqual(prior[n], leaf) && (!affected[name] || leaf["action"] != "EXCLUDE" || leaf["reason"] != refreshReason) {
			return ErrProfile
		}
		piece := meaningSelection{Ordinal: new(n), Open: new(false), Action: "EXCLUDE"}
		if leaf["action"] != "EXCLUDE" {
			piece.Action = "SELECT"
			if col.Use == "KEY" {
				piece.Action = "KEEP"
			}
			i := slices.IndexFunc(col.Options, func(o meaningOption) bool { return reflect.DeepEqual(previewObject(o.Leaf), leaf) })
			if i < 0 {
				return ErrProfile
			}
			piece.OptionID = col.Options[i].OptionID
		}
		pieces[n] = piece
	}
	return a.verifyChange(base, doc, pieces)
}
