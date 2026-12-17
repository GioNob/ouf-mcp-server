package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const SchemaDiscovery = "API_SCHEMA"
const SchemaMode = "API_SCHEMA_V1"

type RowLeaf struct {
	NativeList                                                   *struct{ Kind, ListField string } `json:"nativeList,omitempty"`
	Field, Action, Reason, DataAccessLabel, AccessReason, Reader string
	DependsOn                                                    []string
	Target                                                       map[string]any
	Alternatives                                                 []map[string]any
}

type RowCatalog struct {
	Hash             string `json:"hash"`
	Version          string `json:"version"`
	PublicationSetID string `json:"publicationSetId"`
}

type RowModel struct {
	Contract, AnalysisID, Tenant string
	Evidence                     []map[string]any
	EvidenceByID, LeafByField    map[string]map[string]any
	ArrayScope                   map[string]string
	FactsHash                    string
	Revision                     int64
	Source                       struct {
		Mode, SourceID, SchemaHash string
		UnitProfileRef             UnitProfileRef
		Projection                 struct {
			Document map[string]any
			Columns  map[string]map[string]any
			Key      []string
		}
	}
	Catalog RowCatalog
	Plan    struct {
		ValueMaps []json.RawMessage `json:"valueMaps,omitempty"`
		Grain     string
		Roots     map[string]string
		Leaves    []RowLeaf
		Nodes     []struct {
			ID, Parent, Portion string
			Path                []map[string]any
		}
		Change *struct {
			PreviousRevision                                  int64
			PreviousBasisHash, Kind, Answer, Question, Source string
			Fields, Recheck                                   []string
			NewCollisions                                     [][]string
		}
	}
	Result struct {
		Binding  struct{ BasisHash, PlanHash, ProfileHash string }
		Status   string
		Rules    []struct{ Code, Owner, Phase, Status, Obligation, Counterexample string }
		Approval *struct{ BasisHash, RulesHash, ReceiptRef string }
	}
	ReviewURL     string    `json:"-"`
	ReviewExpires time.Time `json:"-"`
	RulesHash     string
	Fields        map[string]map[string]any
	Paths         map[string][]map[string]any
}

// ParseRowModel validates the closed wire shape and the pins MCP relies on.
// Domain verification and native receipts remain with their respective owners.
func ParseRowModel(raw []byte, catalog RowCatalog) (*RowModel, error) {
	return parseRowModel(raw, catalog, rowV1)
}

func parseRowModel(raw []byte, catalog RowCatalog, contract string) (*RowModel, error) {
	return parseBoundedRowModel(raw, catalog, contract, 1<<20)
}

func parseBoundedRowModel(raw []byte, catalog RowCatalog, contract string, limit int) (*RowModel, error) {
	if len(raw) > limit || !ValidEvidenceJSON(raw) {
		return nil, ErrInvalid
	}
	var doc map[string]any
	resolve := contracts.RowModelSchema
	if contract == rowV2 {
		resolve = contracts.RowModelV2Schema
		if manifest.CSVLocalKeyEnabled() {
			var shape RowModel
			if json.Unmarshal(raw, &shape) == nil && shape.hasLocalKey() {
				resolve = contracts.LocalRowSchema
			}
		}
	}
	schema, err := resolve()
	if err != nil || json.Unmarshal(raw, &doc) != nil || doc["contract"] != contract || schema.Validate(doc) != nil {
		return nil, ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	doc = nil
	var m RowModel
	modelDecoder := json.NewDecoder(bytes.NewReader(raw))
	modelDecoder.UseNumber()
	if d.Decode(&doc) != nil || modelDecoder.Decode(&m) != nil {
		return nil, ErrInvalid
	}
	src := doc["source"].(map[string]any)
	schemaHash, err := rowHash(map[string]any{"schemaVersion": src["schemaVersion"], "projection": src["projection"]})
	if err != nil || schemaHash != m.Source.SchemaHash {
		return nil, errors.New("SCHEMA_HASH")
	}
	if m.Catalog != catalog {
		return nil, errors.New("CATALOG_HASH")
	}
	basis := maps.Clone(doc)
	delete(basis, "result")
	binding := m.Result.Binding
	planHash, _ := rowHash(doc["plan"])
	profileHash, _ := rowHash(src)
	basisHash, _ := rowHash(basis)
	if basisHash != binding.BasisHash || planHash != binding.PlanHash || profileHash != binding.ProfileHash {
		return nil, errors.New("STALE_BINDING")
	}
	m.RulesHash, err = rowHash(doc["result"].(map[string]any)["rules"])
	if err != nil {
		return nil, ErrInvalid
	}
	if approval := m.Result.Approval; approval != nil {
		if approval.BasisHash != basisHash {
			return nil, errors.New("STALE_APPROVAL")
		}
		if approval.RulesHash != m.RulesHash {
			return nil, errors.New("STALE_RULES")
		}
	}
	if err = m.validateProjection(); err != nil {
		return nil, err
	}
	if contract == rowV2 {
		if err := m.validateV2(doc); err != nil {
			return nil, err
		}
	}
	return &m, nil
}

func (m *RowModel) validateProjection() error {
	nodes := map[string]int{}
	for i, n := range m.Plan.Nodes {
		if _, ok := nodes[n.ID]; ok || m.Plan.Roots[n.ID] != "" {
			return ErrInvalid
		}
		nodes[n.ID] = i
	}
	m.Paths = map[string][]map[string]any{}
	for _, n := range m.Plan.Nodes {
		// Reverse once per chain instead of repeatedly copying its growing prefix.
		var chain []int
		seen := map[string]bool{}
		for id := n.ID; m.Plan.Roots[id] == ""; {
			if seen[id] {
				return errors.New("NODE_CYCLE")
			}
			index, ok := nodes[id]
			if !ok {
				return ErrInvalid
			}
			seen[id] = true
			chain = append(chain, index)
			id = m.Plan.Nodes[index].Parent
		}
		for _, index := range slices.Backward(chain) {
			m.Paths[n.ID] = append(m.Paths[n.ID], m.Plan.Nodes[index].Path...)
		}
	}
	if m.Source.Mode != "SCHEMA" {
		return nil
	}
	m.Fields = map[string]map[string]any{}
	m.ArrayScope = map[string]string{}
	mandatory := map[string]bool{}
	var walk func(map[string]any, string, string, bool) error
	walk = func(node map[string]any, ptr, scope string, required bool) error {
		required = required && node["nullable"] == false
		switch node["type"] {
		case "object":
			props := node["properties"].(map[string]any)
			keys, _ := node["required"].([]any)
			for _, k := range keys {
				if props[k.(string)] == nil {
					return ErrInvalid
				}
			}
			for name, v := range props {
				token := strings.ReplaceAll(strings.ReplaceAll(name, "~", "~0"), "/", "~1")
				if err := walk(v.(map[string]any), ptr+"/"+token, scope, required && slices.Contains(keys, any(name))); err != nil {
					return err
				}
			}
		case "array":
			return walk(node["items"].(map[string]any), ptr+"/*", ptr+"/*", false)
		default:
			m.Fields[ptr] = node
			m.ArrayScope[ptr] = scope
			mandatory[ptr] = required
		}
		return nil
	}
	if err := walk(m.Source.Projection.Document, "", "", true); err != nil {
		return err
	}
	if len(m.Fields) != len(m.Plan.Leaves) || len(m.Fields) > 1024 {
		return ErrProfile
	}
	seen := map[string]bool{}
	for _, leaf := range m.Plan.Leaves {
		if seen[leaf.Field] || m.Fields[leaf.Field] == nil {
			return ErrProfile
		}
		seen[leaf.Field] = true
		if leaf.Action != "INCLUDE" {
			mandatory[leaf.Field] = false
		}
		for _, dep := range leaf.DependsOn {
			if dep == leaf.Field || m.Fields[dep] == nil {
				return ErrProfile
			}
		}
		validTarget := func(t map[string]any) bool {
			id, _ := t["node"].(string)
			return m.Plan.Roots[id] != "" || m.Paths[id] != nil
		}
		if leaf.Target != nil && !validTarget(leaf.Target) {
			return ErrProfile
		}
		for _, a := range leaf.Alternatives {
			if !validTarget(a["target"].(map[string]any)) {
				return ErrProfile
			}
		}
	}
	for _, k := range m.Source.Projection.Key {
		if !mandatory[k] {
			return ErrProfile
		}
	}
	pending := map[string]string{"KEY_COMPLETENESS_UNIQUENESS": "INGESTION/LOT", "VALUE_COVERAGE": "INGESTION/LOT", "INSTANCE_CARDINALITY": "INGESTION/LOT", "GRAPH_RECONCILIATION": "UDP/GRAPH"}
	for _, r := range m.Result.Rules {
		if r.Status == "DEFERRED" && pending[r.Code] == r.Owner+"/"+r.Phase {
			delete(pending, r.Code)
		}
	}
	if len(pending) > 0 {
		return errors.New("LOT_OBLIGATIONS")
	}
	return nil
}
