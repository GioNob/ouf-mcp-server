package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf16"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const rowV1 = "ouf.row-model.v1"
const rowV2 = "ouf.row-model.v2"
const csvListIdentifier = "http://purl.org/dc/terms/identifier"

// Preserve the original diagnostics of the frozen positive and negative
// examples. Reads have already checked this hash. New plans have no binding.
func frozenListBasis(hash string) bool {
	switch hash {
	case "sha256:0b714b49db8d60e99f0d06e871b0e038d2d18ce7c604651ffdc7451ce0bb6535", // liste
		"sha256:8ebd70707447581bd9f9bf95e65de9b15e608ba2455e32081e7774a872f6a532", // no-dipendenza
		"sha256:034169222da574f6cb41461f3f232464edd6daacdc2f70e3fa2cf29498a7b49c": // no-ambito
		return true
	}
	return false
}

// The zero value denotes a historical v1 practice. Never infer a version
// from the owner response or renegotiate a persisted practice on restart.
type RowContracts struct{ Model, Bundle, Outcome string }

func rowV2Contracts() RowContracts {
	return RowContracts{rowV2, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}
}

func (p RowContracts) Enabled() bool {
	return p == (RowContracts{}) && manifest.RowModelEnabled() || p == rowV2Contracts() && manifest.RowModelV2Enabled()
}

func (p RowContracts) contract() string {
	if p == (RowContracts{}) {
		return rowV1
	}
	return p.Model
}

// Project only authorized declarations and evidence referenced by this leaf.
// Never include observations, source rows, mapping entries or private arguments.
func (m *RowModel) describeLeaf(l RowLeaf, item map[string]any) {
	leaf := m.LeafByField[l.Field]
	keys := []string{"verdict", "nativeList", "constructor", "transformations"}
	if !manifest.CodelistEnabled() {
		keys = append(keys, "codelist", "valueMapRef")
	}
	for _, k := range keys {
		if v, ok := leaf[k]; ok {
			item[k] = v
		}
	}
	if item["primary"] == nil {
		item["path"], item["dependsOn"] = m.path(l.Target), l.DependsOn
	}
	if !manifest.CodelistEnabled() {
		if item["primary"] == nil {
			item["reason"], item["accessReason"] = l.Reason, l.AccessReason
		}
		refs, _ := leaf["evidenceRefs"].([]any)
		evidence := make([]map[string]any, 0, len(refs))
		for _, ref := range refs {
			e := m.EvidenceByID[ref.(string)]
			if e["kind"] == "OBSERVED" {
				e = map[string]any{"id": e["id"], "kind": e["kind"]}
			}
			evidence = append(evidence, e)
		}
		item["evidence"] = evidence
	}
	if ch := m.Plan.Change; ch != nil {
		item["requested"] = slices.Contains(ch.Fields, l.Field)
		for _, group := range ch.NewCollisions {
			if slices.Contains(group, l.Field) {
				item["newCollisions"] = true
			}
		}
	}
}

func validCodeCoverage(c, pin, col map[string]any, mode string) bool {
	def := pin["definition"].(map[string]any)
	if def["targetVocabulary"] != pin["targetVocabulary"] {
		return false
	}
	codes := map[any]bool{}
	previous := ""
	for _, e := range def["entries"].([]any) {
		code := e.(map[string]any)["code"].(string)
		if strings.TrimSpace(code) != code || slices.Compare(utf16.Encode([]rune(previous)), utf16.Encode([]rune(code))) >= 0 {
			return false
		}
		codes[code] = true
		previous = code
	}
	for _, s := range c["sentinels"].([]any) {
		if !codes[s] {
			return false
		}
	}
	if mode != "SCHEMA" {
		return c["basis"] == "DISTINCT"
	}
	values, _ := col["enum"].([]any)
	var count int64
	for _, v := range values {
		if v == nil {
			continue
		}
		s, ok := v.(string)
		if !ok || !codes[s] {
			return false
		}
		count++
	}
	matched, err := c["matched"].(json.Number).Int64()
	return c["basis"] == "ENUM" && err == nil && matched == count
}

func (m *RowModel) validateV2(doc map[string]any) error {
	if m.hasLocalKey() {
		if !manifest.CSVLocalKeyEnabled() {
			return ErrLocalKeyInvalid
		}
		if err := validateLocalPlan(doc); err != nil {
			return err
		}
		if err := validateCSVGraph(*m); err != nil {
			return ErrLocalKeyUsage
		}
	}
	if m.Source.Mode == "CSV" {
		m.Fields = m.Source.Projection.Columns
	}
	if len(m.Fields) != len(m.Plan.Leaves) {
		return ErrProfile
	}
	plan := doc["plan"].(map[string]any)
	m.FactsHash, _ = rowHash([]any{plan["nodes"], plan["leaves"]})
	m.EvidenceByID = map[string]map[string]any{}
	for _, e := range m.Evidence {
		id := e["id"].(string)
		if m.EvidenceByID[id] != nil {
			return ErrProfile
		}
		m.EvidenceByID[id] = e
	}
	// A proof deferred to a lot cannot justify a current path or leaf.
	for _, raw := range plan["nodes"].([]any) {
		for _, ref := range raw.(map[string]any)["evidenceRefs"].([]any) {
			if e := m.EvidenceByID[ref.(string)]; e == nil || e["kind"] == "DEFERRED" {
				return ErrProfile
			}
		}
	}
	// The producer validates a basis before an owner result exists.
	var rules []any
	if result, ok := doc["result"].(map[string]any); ok {
		rules = result["rules"].([]any)
	}
	for _, raw := range rules {
		rule := raw.(map[string]any)
		refs, _ := rule["proof"].([]any)
		for _, ref := range refs {
			e := m.EvidenceByID[ref.(string)]
			if e == nil || (e["kind"] == "DEFERRED") != (rule["status"] == "DEFERRED") {
				return ErrProfile
			}
		}
		for _, f := range rule["fields"].([]any) {
			if m.Fields[f.(string)] == nil {
				return ErrProfile
			}
		}
	}
	m.LeafByField = map[string]map[string]any{}
	for _, entry := range plan["leaves"].([]any) {
		l := entry.(map[string]any)
		f := l["field"].(string)
		if m.LeafByField[f] != nil || m.Fields[f] == nil {
			return ErrProfile
		}
		m.LeafByField[f] = l
	}
	pins := map[string]map[string]any{}
	for _, entry := range plan["valueMaps"].([]any) {
		pin := entry.(map[string]any)
		ref := pin["valueMapRef"].(string)
		h, err := rowHash(pin["definition"])
		if err != nil || h != "sha256:"+pin["definitionSha256"].(string) || pins[ref] != nil {
			return ErrProfile
		}
		pins[ref] = pin
	}
	for _, leaf := range m.Plan.Leaves {
		f := leaf.Field
		l := m.LeafByField[f]
		refs, _ := l["evidenceRefs"].([]any)
		attested := false
		for _, ref := range refs {
			e := m.EvidenceByID[ref.(string)]
			if e == nil || e["kind"] == "DEFERRED" {
				return ErrProfile
			}
			attested = attested || e["kind"] == "ATTESTED"
		}
		if leaf.Action != "INCLUDE" {
			continue
		}
		for _, dep := range leaf.DependsOn {
			if dep == f || m.LeafByField[dep]["action"] != "INCLUDE" {
				return ErrProfile
			}
		}
		same := func(k string) bool { return slices.Contains(leaf.DependsOn, k) && m.ArrayScope[k] == m.ArrayScope[f] }
		text := m.Fields[f]["type"] == "string"
		if n, ok := l["nativeList"].(map[string]any); ok {
			if !text || l["verdict"] != "FIT" {
				return ErrProfile
			}
			if n["kind"] == "LIST" {
				if n["scope"] != nil && !attested {
					return errors.New("LIST_ATTESTATION")
				}
				iri := leaf.Target["propertyIri"]
				legacy := iri == "urn:ns:dcterms:identifier" && frozenListBasis(m.Result.Binding.BasisHash)
				if len(leaf.DependsOn) != 0 || iri != csvListIdentifier && !legacy {
					return ErrProfile
				}
			} else {
				k := n["listField"].(string)
				producer, _ := m.LeafByField[k]["nativeList"].(map[string]any)
				if !same(k) || producer["kind"] != "LIST" {
					return errors.New("LIST_DEPENDENCY")
				}
			}
		}
		if l["transformations"] != nil && !text {
			return ErrProfile
		}
		if con, ok := l["constructor"].(map[string]any); ok {
			seen := map[string]bool{}
			roles := map[string]bool{}
			for _, in := range con["inputs"].([]any) {
				arg := in.(map[string]any)
				k := arg["fieldName"].(string)
				if seen[k] || k != f && !same(k) || con["constructorId"] == "TEXT_JOIN_V1" && m.Fields[k]["type"] != "string" {
					return errors.New("INPUT_DEPENDENCY")
				}
				seen[k], roles[arg["role"].(string)] = true, true
			}
			if !seen[f] || con["constructorId"] == "POINT_FROM_LAT_LON_V1" && (!roles["lat"] || !roles["lon"]) {
				return ErrProfile
			}
		}
		if c, ok := l["codelist"].(map[string]any); ok {
			if c["contract"] == codelistv2.Proposal {
				raw, _ := json.Marshal(c)
				p, deps, ok := codelistv2.ReadProposal(raw)
				if !manifest.CodelistV2Enabled() || !ok || doc["result"] != nil || !text || p.Field != f || p.Target.Node != leaf.Target["node"] || p.Target.PropertyIri != leaf.Target["propertyIri"] || l["valueMapRef"] != nil || !slices.Equal(deps, leaf.DependsOn) {
					return ErrProfile
				}
				for _, dep := range deps {
					if !same(dep) {
						return ErrProfile
					}
				}
				continue
			}
			if c["contract"] == proposalContract {
				if doc["result"] != nil || !text || c["field"] != f || c["node"] != leaf.Target["node"] || c["propertyIri"] != leaf.Target["propertyIri"] || l["valueMapRef"] != nil {
					return ErrProfile
				}
				match := c["match"].(map[string]any)
				if desc, ok := match["descriptionField"].(string); ok && (!same(desc) || m.Fields[desc]["type"] != "string") {
					return ErrProfile
				}
				continue
			}
			ref := l["valueMapRef"].(string)
			pin := pins[ref]
			pub := "@" + m.Catalog.PublicationSetID
			if !text || c["propertyIri"] != leaf.Target["propertyIri"] || !slices.Contains(refs, c["evidenceRef"]) ||
				!strings.HasSuffix(ref, pub) || pin["targetVocabulary"] != c["codelistRef"].(string)+pub {
				return ErrProfile
			}
			if k, _ := c["descriptionField"].(string); c["criterion"] == "PAIR" && (!same(k) || m.Fields[k]["type"] != "string") {
				return ErrProfile
			}
			if !validCodeCoverage(c, pin, m.Fields[f], m.Source.Mode) {
				return errors.New("CODELIST_COVERAGE")
			}
		}
	}
	return nil
}
