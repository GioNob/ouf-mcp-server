package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

var (
	ErrLocalKeyInvalid        = orchestration.ErrLocalKeyInvalid
	ErrLocalKeyUsage          = orchestration.ErrLocalKeyUsage
	ErrRecordPropertyRequired = orchestration.ErrRecordPropertyRequired
	errExecutionPins          = errors.New("ROW_EXECUTION_PINS")
)

// Check the original object before decoding into Go values: omitempty would
// otherwise erase forbidden empty arrays, null members and a second key form.
func ValidateCSVPlanInput(plan any) error {
	obj, _ := plan.(csvObject)
	fields, _ := obj["fields"].(csvObject)
	choice := false
	for _, field := range fields {
		f, _ := field.(csvObject)
		if _, ok := f["target"]; ok {
			choice = true
			break
		}
	}
	if !choice {
		return nil
	}
	if !manifest.CSVLocalKeyEnabled() {
		return ErrInvalid
	}
	schema, err := manifest.ReadingSchema(true)
	if err != nil || schema.Validate(plan) != nil {
		return ErrLocalKeyInvalid
	}
	return nil
}

func (r CSVReading) hasLocalChoice() bool {
	for _, f := range r.Fields {
		if f.Target != nil {
			return true
		}
	}
	return false
}

// A compound choice has to be executable as a whole. Leave published
// components untouched and ask about all unresolved components together.
func (r CSVReading) withLocalKeys(b *CSVBinding, items []TableReviewItem) (CSVReading, bool) {
	keys := map[string]bool{}
	for _, name := range r.Key {
		keys[name] = true
	}
	for _, g := range r.Groups {
		if g.Action == "INCLUDE" {
			for _, name := range g.Key {
				keys[name] = true
			}
		}
	}
	local := r
	local.Fields = make(map[string]CSVField, len(r.Fields)+1)
	for name, field := range r.Fields {
		local.Fields[name] = field
	}
	changed := false
	for _, item := range items {
		if !keys[item.Name] || r.Fields[item.Name].Target != nil {
			continue
		}
		role := b.role(item.Disposition, CSVField{})
		if role == csvExcluded || role == csvNoProperty && (item.Disposition.Kind == "OPEN" || item.Disposition.Kind == "CANDIDATE") {
			local.Fields[item.Name] = CSVField{Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}
			changed = true
		}
	}
	return local, changed
}

// withoutLocalKeys drops the choice that the person asked to change. Without a
// property the proposal asks again, and the local key stays one of the answers.
func (r CSVReading) withoutLocalKeys(scope *CSVReviewScope) CSVReading {
	fields := make(map[string]CSVField, len(r.Fields))
	for name, field := range r.Fields {
		if field.Target == nil || !slices.ContainsFunc(scope.columns, func(column string) bool {
			return column == name && scope.allows(slices.Index(scope.columns, name))
		}) {
			fields[name] = field
		}
	}
	r.Fields = fields
	return r
}

func (b CSVBinding) allowsLocal() bool {
	return manifest.CSVLocalKeyEnabled() && b.Pin.HasColumnAccess() && b.Pin.Unit.UnitRef == "table:0" && slices.Equal(b.Pin.Contracts, []string{rowV2, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"})
}

func canChooseLocal(item TableReviewItem) bool {
	d := item.Disposition
	if d.Preferred != nil && (d.Preferred.Codelist != nil || d.Preferred.Group != nil) {
		return false
	}
	switch d.Kind {
	case "PUBLISHED":
		return d.Publication != nil
	case "EXCLUDE":
		return item.Search.PublishedSearch && strings.TrimSpace(d.Reason) != "" && d.Group == nil && d.GroupRef == "" && d.CodelistRef == "" && len(d.TargetOrdinals) == 0
	case "CANDIDATE", "OPEN":
		return item.Search.PublishedSearch
	}
	return false
}

func localLeaf(item TableReviewItem, f CSVField, key bool) (csvObject, error) {
	if !key {
		return nil, ErrLocalKeyUsage
	}
	if !canChooseLocal(item) {
		return nil, ErrLocalKeyInvalid
	}
	switch item.AccessLabel {
	case "", "OPEN", "ANONYMOUS", "RESTRICTED":
	default:
		return nil, ErrLocalKeyInvalid
	}
	if item.Disposition.Kind == "EXCLUDE" {
		f.Reason = item.Disposition.Reason
	} else if f.Reason == "" {
		f.Reason = "Solo uso locale."
	}
	return csvObject{
		"field": item.Name, "action": "INCLUDE", "verdict": "FIT", "reader": "IDENTITY",
		"dependsOn": []string{}, "alternatives": []csvObject{}, "reason": f.Reason,
		"target": f.Target, "evidenceRefs": []string{"file"}, "dataAccessLabel": "RESTRICTED",
		"accessReason": csvRestrictedReason, "policyRef": csvAccessPolicy,
	}, nil
}

// Check the cross-field constraints separately from JSON Schema and the
// result bindings. Semantic owns joint uniqueness and minimality after trim.
func validateLocalPlan(doc csvObject) error {
	var m struct {
		Source   csvSource
		Evidence []struct{ ID, Kind, Ref, Detail string }
		Plan     struct {
			Roots  map[string]string
			Groups []CSVGroup
			Leaves []struct {
				RowLeaf
				PolicyRef   string
				Constructor struct{ Inputs []struct{ FieldName string } }
				Codelist    struct{ DescriptionField string }
			}
			Nodes []struct {
				Path []struct {
					Key         []string
					RecordGroup string
				}
			}
		}
	}
	raw, err := json.Marshal(doc)
	if err != nil || json.Unmarshal(raw, &m) != nil || m.Source.Mode != "CSV" || m.Source.UnitProfileRef.UnitRef != "table:0" {
		return ErrLocalKeyInvalid
	}
	p := m.Plan
	if p.Roots["dataset"] != csvDataset {
		return errExecutionPins
	}
	header := m.Source.Projection.Header
	if len(header) != len(p.Leaves) || len(header) != len(m.Source.Projection.Columns) {
		return ErrLocalKeyUsage
	}
	file := false
	for _, e := range m.Evidence {
		if e.ID == "file" {
			matches := e.Detail == m.Source.Observed.FileHash
			if m.Source.Observed.FileHash == "" && e.Detail != "" && manifest.CodelistEnabled() {
				matches = unitHash.MatchString(e.Detail)
			}
			if file || e.Kind != "OBSERVED" || e.Ref != "table:0" || !matches {
				return ErrLocalKeyInvalid
			}
			file = true
		}
	}
	if !file {
		return ErrLocalKeyInvalid
	}
	fields := map[string]bool{}
	local := map[string]bool{}
	identity := map[string]bool{}
	material := false
	properties := map[[2]string]bool{}
	for i, l := range p.Leaves {
		if l.Field != header[i] || fields[l.Field] || m.Source.Projection.Columns[l.Field].Type == "" {
			return ErrLocalKeyUsage
		}
		fields[l.Field] = true
		if l.PolicyRef != csvAccessPolicy || !(l.DataAccessLabel == "RESTRICTED" && l.AccessReason == csvRestrictedReason || l.DataAccessLabel == "OPEN" && l.AccessReason == csvOpenReason) {
			return ErrLocalKeyInvalid
		}
		if l.Action != "INCLUDE" {
			continue
		}
		node, _ := l.Target["node"].(string)
		if l.Target["role"] == "LOCAL_KEY" {
			if m.Source.Projection.Columns[l.Field].Type != "string" || strings.TrimSpace(l.Reason) == "" || l.DataAccessLabel != "RESTRICTED" {
				return ErrLocalKeyInvalid
			}
			local[l.Field] = true
		} else {
			iri, _ := l.Target["propertyIri"].(string)
			k := [2]string{node, iri}
			if iri == "" || properties[k] {
				return ErrLocalKeyInvalid
			}
			properties[k] = true
			// A native list identifier describes the list, not the record.
			if node == "record" && (l.NativeList == nil || l.NativeList.Kind != "LIST") &&
				(l.Target["role"] == "IDENTITY" || l.Target["role"] == "PROPERTY" || l.Target["role"] == "CONCEPT") {
				material = true
			}
		}
		if local[l.Field] || l.Target["role"] == "IDENTITY" {
			if node != "record" {
				return ErrLocalKeyUsage
			}
			identity[l.Field] = true
		}
	}
	used, groups, technical := map[string]bool{}, map[string]bool{}, map[string]bool{}
	fallback := false
	for _, g := range p.Groups {
		if groups[g.ID] || len(g.When) == 0 && fallback {
			return ErrLocalKeyUsage
		}
		groups[g.ID] = true
		fallback = fallback || len(g.When) == 0
		for _, c := range g.When {
			if !fields[c.Field] || local[c.Field] {
				return ErrLocalKeyUsage
			}
		}
		if g.Action != "INCLUDE" {
			continue
		}
		if len(g.Key) < 1 || len(g.Key) > 3 || g.Scope != "LOT" {
			return ErrLocalKeyUsage
		}
		for i, k := range g.Key {
			if !identity[k] || slices.Contains(g.Key[:i], k) {
				return ErrLocalKeyUsage
			}
			used[k] = true
			if local[k] {
				technical[g.ID] = true
			}
		}
	}
	if len(used) == 0 || len(used) != len(identity) {
		return ErrLocalKeyUsage
	}
	for _, l := range p.Leaves {
		if l.NativeList != nil && local[l.NativeList.ListField] || local[l.Codelist.DescriptionField] {
			return ErrLocalKeyUsage
		}
		for _, f := range l.DependsOn {
			if local[f] {
				return ErrLocalKeyUsage
			}
		}
		for _, a := range l.Constructor.Inputs {
			if local[a.FieldName] {
				return ErrLocalKeyUsage
			}
		}
	}
	for _, n := range p.Nodes {
		for _, s := range n.Path {
			if technical[s.RecordGroup] {
				return ErrLocalKeyUsage
			}
			for _, k := range s.Key {
				if local[k] {
					return ErrLocalKeyUsage
				}
			}
		}
	}
	if !material {
		return ErrRecordPropertyRequired
	}
	return nil
}

func (m *RowModel) hasLocalKey() bool {
	return slices.ContainsFunc(m.Plan.Leaves, func(l RowLeaf) bool { return l.Target["role"] == "LOCAL_KEY" })
}
