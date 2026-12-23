package analysis

import (
	"encoding/json"
	"maps"
	"slices"
)

// Constructor inputs still need individual leaves for coverage and evidence.
// Only the anchor produces the composite value.
func (r CSVReading) sameValue(a, b TableReviewItem) bool {
	x, y := r.Fields[a.Name], r.Fields[b.Name]
	if x.Node != y.Node && !(rowNode(x.Node) && rowNode(y.Node)) {
		return false
	}
	if a.Disposition.Kind == "GROUP" || b.Disposition.Kind == "GROUP" {
		g := a.Disposition.Group
		if a.Disposition.Kind != "GROUP" || b.Disposition.Kind != "GROUP" || g == nil || g.Ref == "" ||
			g.Ref != b.Disposition.GroupRef || g.Ref != a.Disposition.GroupRef || !g.Executable() || Digest(g) != Digest(b.Disposition.Group) {
			return false
		}
		return slices.ContainsFunc(g.Members, func(m TableGroupMember) bool { return m.Ordinal == a.Ordinal }) && slices.ContainsFunc(g.Members, func(m TableGroupMember) bool { return m.Ordinal == b.Ordinal })
	}
	var producer string
	for name, f := range r.Fields {
		if len(f.Constructor) == 0 || f.Node != x.Node && !(rowNode(f.Node) && rowNode(x.Node)) {
			continue
		}
		var c struct {
			ConstructorID string
			Inputs        []struct{ FieldName string }
		}
		if json.Unmarshal(f.Constructor, &c) != nil || c.ConstructorID == "" {
			continue
		}
		input := func(k string) bool {
			return (name == k || slices.Contains(f.DependsOn, k)) && slices.ContainsFunc(c.Inputs, func(i struct{ FieldName string }) bool { return i.FieldName == k })
		}
		if !input(name) || (!input(a.Name) && !input(b.Name)) {
			continue
		}
		// Two distinct constructors remain two outputs even if they share inputs.
		if producer != "" || !input(a.Name) || !input(b.Name) {
			return false
		}
		producer = name
	}
	return producer != ""
}

// Compile a recorded group using the same ordered roles as table confirmation.
func (r CSVReading) constructors(items []TableReviewItem, b *CSVBinding, subject string) (CSVReading, error) {
	var byOrdinal map[int]TableReviewItem
	for _, item := range items {
		v := item.Disposition
		if v.Kind != "GROUP" {
			continue
		}
		g, c := v.Group, v.Preferred
		if g == nil || !g.Valid(item.Ordinal, subject) || !g.Executable() || !b.accepts(*g.Publication) ||
			c == nil || c.Verdict != "FIT" || c.TermRef != g.Publication.SemanticID ||
			c.Group != nil && Digest(c.Group) != Digest(g) || v.GroupRef != g.Ref {
			return r, ErrConflict
		}
		if byOrdinal == nil {
			byOrdinal = map[int]TableReviewItem{}
			for _, i := range items {
				byOrdinal[i.Ordinal] = i
			}
			r.Fields = maps.Clone(r.Fields)
			if r.Fields == nil {
				r.Fields = map[string]CSVField{}
			}
		}
		anchor, ok := byOrdinal[g.Members[0].Ordinal]
		if !ok || anchor.Disposition.Kind != "GROUP" || Digest(anchor.Disposition.Group) != Digest(g) {
			return r, ErrConflict
		}
		if g.Members[0].Ordinal != item.Ordinal {
			continue
		}
		con, err := compileTableGroup(*g, byOrdinal)
		if err != nil {
			return r, err
		}
		delete(con, "kind")
		delete(con, "targetPropertyIri")
		delete(con, "dataAccessLabel")
		raw, err := json.Marshal(con)
		if err != nil {
			return r, err
		}
		f := r.Fields[item.Name]
		f.DependsOn = slices.Clone(f.DependsOn)
		if len(f.Constructor) > 0 && Digest(previewObject(f.Constructor)) != Digest(previewObject(raw)) {
			return r, ErrConflict
		}
		for _, m := range g.Members {
			other := byOrdinal[m.Ordinal]
			field := r.Fields[other.Name]
			if field.Target != nil || len(field.NativeList)+len(field.Codelist) > 0 || Digest(other.Disposition.Group) != Digest(g) {
				return r, ErrConflict
			}
			if m.Ordinal == item.Ordinal {
				continue
			}
			if len(field.Constructor) > 0 || !r.sameValue(item, other) {
				return r, ErrConflict
			}
			if !slices.Contains(f.DependsOn, other.Name) {
				f.DependsOn = append(f.DependsOn, other.Name)
			}
		}
		f.Constructor = raw
		r.Fields[item.Name] = f
	}
	return r, nil
}
