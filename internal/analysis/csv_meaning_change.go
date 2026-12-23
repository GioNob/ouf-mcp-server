package analysis

import (
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

type CSVMeaningProgress struct {
	Total     int  `json:"total"`
	Confirmed int  `json:"confirmed"`
	Settled   bool `json:"settled"`
}

func (p CSVMeaningProgress) Valid() bool {
	return p.Total >= 1 && p.Total <= 1024 && p.Confirmed >= 0 && p.Confirmed <= p.Total && (!p.Settled || p.Total == p.Confirmed)
}

type meaningSelection struct {
	Ordinal  *int   `json:"ordinal"`
	Action   string `json:"action"`
	OptionID string `json:"optionId,omitempty"`
	Open     *bool  `json:"open"`
}
type csvMeaningChange struct {
	OriginRevision  int64              `json:"originRevision"`
	OriginBasisHash string             `json:"originBasisHash"`
	Revision        int64              `json:"revision"`
	BasisHash       string             `json:"basisHash"`
	Basis           json.RawMessage    `json:"basis"`
	Columns         []meaningSelection `json:"columns"`
}
type csvMeaningHistory struct {
	OriginRevision   int64
	OriginBasisHash  string
	PreviousReceipts []string
	Columns          []meaningSelection
}

func (r CSVRevision) humanRevision() bool { return r.Access != nil || r.Meaning != nil }
func (r CSVRevision) validOffers() bool {
	if r.MeaningOffers == nil {
		return r.MeaningOffersHash == "" && r.Meaning == nil && r.MeaningReview == nil
	}
	a := r.MeaningOffers
	if a.Contract != meaningContract || r.Access != nil || r.MeaningReview == nil || !r.MeaningReview.Valid() || r.MeaningReview.Total != len(a.Columns) {
		return false
	}
	hash, err := meaningHash(a)
	if err != nil || hash != r.MeaningOffersHash {
		return false
	}
	sum, err := rowHash(previewObject(r.Basis))
	return err == nil && sum == r.BasisHash
}
func (r *CSVRevision) matchReview(pin CSVPin, access, change, progress json.RawMessage, rev, version int64, hash string) error {
	if !r.validOffers() {
		return ErrProfile
	}
	if r.MeaningOffers == nil {
		if change != nil || progress != nil {
			return ErrProfile
		}
		return r.matchAccess(pin, access, rev, version, hash)
	}
	if access != nil || !pin.HasColumnAccess() || r.MeaningOffers.PublicationSetID != pin.Catalog.PublicationSetID || r.MeaningOffers.RuleVersion != pin.SearchVersion() {
		return ErrProfile
	}
	next := *r
	if change == nil {
		if r.Meaning != nil || rev != r.Revision || hash != r.BasisHash {
			return ErrProfile
		}
	} else {
		var m csvMeaningChange
		if _, ok := closedFields(change, "originRevision", "originBasisHash", "revision", "basisHash", "basis", "columns"); !ok || json.Unmarshal(change, &m) != nil || m.Revision != rev || m.BasisHash != hash {
			return ErrProfile
		}
		var fields struct{ Columns []json.RawMessage }
		if json.Unmarshal(change, &fields) != nil {
			return ErrProfile
		}
		for _, raw := range fields.Columns {
			if _, ok := closedFields(raw, "ordinal", "action", "open", "optionId"); !ok {
				if _, ok = closedFields(raw, "ordinal", "action", "open"); !ok {
					return ErrProfile
				}
			}
		}
		if err := next.adoptMeaning(m, version); err != nil {
			return err
		}
	}
	if progress != nil {
		var p CSVMeaningProgress
		fields := previewObject(progress)
		if fields["confirmed"] == nil || fields["settled"] == nil || json.Unmarshal(progress, &p) != nil || !p.Valid() || p.Total != len(r.MeaningOffers.Columns) {
			return ErrProfile
		}
		next.MeaningReview = &p
	}
	*r = next
	return nil
}

// Validate membership directly on the owner's immutable document. No
// local composition, order assumptions on shared proofs, or re-hashing
// of a reconstructed basis is used to attest the owner revision.
func (r *CSVRevision) adoptMeaning(m csvMeaningChange, version int64) error {
	origin, hash := r.Revision, r.BasisHash
	if r.Meaning != nil {
		origin, hash = r.Meaning.OriginRevision, r.Meaning.OriginBasisHash
	}
	if m.OriginRevision != origin || m.OriginBasisHash != hash || m.Revision <= origin || m.Revision < r.Revision || version < r.OwnerVersion || r.Delivery != CSVReceived {
		return ErrConflict
	}
	if !ValidEvidenceJSON(m.Basis) {
		return ErrProfile
	}
	doc := previewObject(m.Basis)
	h, e := rowHash(doc)
	if e != nil || h != m.BasisHash || doc["revision"] != json.Number(strconv.FormatInt(m.Revision, 10)) {
		return ErrProfile
	}
	if m.Revision == r.Revision {
		if r.Meaning == nil || h != r.BasisHash || !reflect.DeepEqual(r.Meaning.Columns, m.Columns) {
			return ErrProfile
		}
		return nil
	}
	if version <= r.OwnerVersion || r.State != "VERIFYING" && r.State != "IN_REVIEW" && r.State != "PASS" {
		return ErrConflict
	}
	old := previewObject(r.Basis)
	if sum, err := rowHash(old); err != nil || sum != r.BasisHash {
		return ErrProfile
	}
	if err := r.MeaningOffers.verifyChange(old, doc, m.Columns); err != nil {
		return err
	}
	history := &csvMeaningHistory{OriginRevision: origin, OriginBasisHash: hash, Columns: m.Columns}
	if r.Meaning != nil {
		history.PreviousReceipts = slices.Clone(r.Meaning.PreviousReceipts)
	}
	if r.Receipt != "" {
		history.PreviousReceipts = append(history.PreviousReceipts, r.Receipt)
	}
	r.Meaning = history
	r.Basis, r.BasisHash, r.Revision = m.Basis, h, m.Revision
	r.State, r.Receipt, r.ReviewURL, r.ReviewEnd, r.ChallengeRenewable = "VERIFYING", "", "", time.Time{}, false
	r.CodelistSummaries = nil
	r.MeaningReview = &CSVMeaningProgress{Total: len(m.Columns), Confirmed: len(m.Columns)}
	return nil
}

func indexedMeaningObjects(v any) (map[string]csvObject, error) {
	entries, ok := v.([]any)
	if !ok {
		return nil, ErrProfile
	}
	out := map[string]csvObject{}
	for _, entry := range entries {
		obj, _ := entry.(csvObject)
		id, _ := obj["id"].(string)
		if id == "" || out[id] != nil {
			return nil, ErrProfile
		}
		out[id] = obj
	}
	return out, nil
}
func (a CSVMeaningOffers) verifyChange(old, doc csvObject, choices []meaningSelection) error {
	plan, _ := doc["plan"].(csvObject)
	original, _ := old["plan"].(csvObject)
	leaves, _ := plan["leaves"].([]any)
	prior, _ := original["leaves"].([]any)
	if len(choices) != len(a.Columns) || len(leaves) != len(choices) || len(prior) != len(choices) || plan["change"] != nil {
		return ErrProfile
	}
	nodes, err := indexedMeaningObjects(plan["nodes"])
	if err != nil {
		return err
	}
	proofs, err := indexedMeaningObjects(doc["evidence"])
	if err != nil {
		return err
	}
	before, err := indexedMeaningObjects(old["evidence"])
	if err != nil {
		return err
	}
	for _, id := range []string{"file", readerMarker} {
		if !reflect.DeepEqual(proofs[id], before[id]) {
			return ErrProfile
		}
	}
	used := map[string]bool{"file": true, readerMarker: true}
	visited := map[string]bool{}
	items := make([]TableReviewItem, len(leaves))
	selected := make([]csvObject, len(leaves))
	opened := map[string]bool{}
	for n, c := range choices {
		col := a.Columns[n]
		l, _ := leaves[n].(csvObject)
		prev, _ := prior[n].(csvObject)
		name, _ := prev["field"].(string)
		if col.Ordinal != n || c.Ordinal == nil || *c.Ordinal != n || c.Open == nil || name == "" || l["field"] != name {
			return ErrProfile
		}
		items[n] = TableReviewItem{Name: name, Ordinal: n}
		selected[n] = l
		if c.Action == "EXCLUDE" {
			reason, _ := l["reason"].(string)
			if col.Use != "VALUE" || c.OptionID != "" || *c.Open || strings.TrimSpace(reason) == "" || len([]rune(reason)) > 400 {
				return ErrProfile
			}
			expected := csvObject{"field": name, "action": "EXCLUDE", "verdict": "ABSTAIN", "reason": reason, "alternatives": []any{}, "dependsOn": []any{}, "evidenceRefs": []any{"file"}, "dataAccessLabel": "RESTRICTED", "accessReason": csvRestrictedReason, "policyRef": csvAccessPolicy}
			if !reflect.DeepEqual(l, expected) {
				return ErrProfile
			}
			continue
		}
		id := c.OptionID
		if col.Use == "KEY" {
			if c.Action != "KEEP" || len(col.Options) != 1 {
				return ErrProfile
			}
			if id == "" {
				id = col.Options[0].OptionID
			}
		} else if c.Action != "SELECT" || col.Use != "VALUE" {
			return ErrProfile
		}
		i := slices.IndexFunc(col.Options, func(o meaningOption) bool { return o.OptionID == id })
		if i < 0 {
			return ErrProfile
		}
		option := col.Options[i]
		if h, e := option.hash(); e != nil || h != id {
			return ErrProfile
		}
		want := previewObject(option.Leaf)
		if *c.Open {
			target := propertyTarget(want)
			if iri, _ := target["propertyIri"].(string); iri == "" || target["role"] == "LOCAL_KEY" || target["role"] == "RELATIONSHIP" || want["policyRef"] != csvAccessPolicy {
				return ErrProfile
			}
			opened[name] = true
			want["dataAccessLabel"], want["accessReason"] = "OPEN", csvOpenReason
		}
		if !reflect.DeepEqual(l, want) {
			return ErrProfile
		}
		for _, raw := range option.Nodes {
			obj := previewObject(raw)
			key, _ := obj["id"].(string)
			if !reflect.DeepEqual(nodes[key], obj) {
				return ErrProfile
			}
			visited[key] = true
		}
		for _, raw := range option.Evidence {
			obj := previewObject(raw)
			key, _ := obj["id"].(string)
			if !reflect.DeepEqual(proofs[key], obj) {
				return ErrProfile
			}
			used[key] = true
		}
	}
	if len(visited) != len(nodes) {
		return ErrProfile
	}
	for id := range proofs {
		if !used[id] {
			return ErrProfile
		}
	}
	var model RowModel
	raw, _ := json.Marshal(doc)
	// Strip only the variable sections on disposable decoded copies.
	delete(original, "change")
	for _, v := range []csvObject{old, doc} {
		delete(v, "revision")
		delete(v, "evidence")
		p := v["plan"].(csvObject)
		delete(p, "nodes")
		delete(p, "leaves")
	}
	if !reflect.DeepEqual(old, doc) {
		return ErrProfile
	}
	if json.Unmarshal(raw, &model) != nil || model.validateProjection() != nil || model.validateV2(previewObject(raw)) != nil || validateCSVGraph(model) != nil {
		return ErrProfile
	}
	for _, l := range model.Plan.Leaves {
		if opened[l.Field] && slices.ContainsFunc(l.DependsOn, func(name string) bool { return !opened[name] }) {
			return ErrProfile
		}
	}
	var src csvSource
	source, _ := json.Marshal(doc["source"])
	if json.Unmarshal(source, &src) != nil || repeatedProperty(items, selected, src) != nil {
		return ErrProfile
	}
	return nil
}

func (r CSVRevision) meaningAdvance(next CSVRevision) bool {
	h := next.Meaning
	if r.MeaningOffers == nil || h == nil || next.Revision <= r.Revision || next.Dispatches != r.Dispatches || next.Attempts != r.Attempts && !(next.State == "HELD" && next.Attempts == r.Attempts+1) {
		return false
	}
	m := csvMeaningChange{h.OriginRevision, h.OriginBasisHash, next.Revision, next.BasisHash, next.Basis, h.Columns}
	return r.adoptMeaning(m, next.OwnerVersion) == nil && reflect.DeepEqual(r.Meaning, h) && next.attestedState()
}
