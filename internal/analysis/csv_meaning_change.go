package analysis

import (
	"encoding/json"
	"maps"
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
type retiredColumn struct {
	Ordinal   int      `json:"ordinal"`
	OptionIDs []string `json:"optionIds"`
}

type csvMeaningHistory struct {
	EarlierRetired   map[string]bool `json:",omitempty"`
	OriginBasis      json.RawMessage `json:",omitempty"`
	Retired          []retiredColumn `json:",omitempty"`
	OriginRevision   int64
	OriginBasisHash  string
	PreviousReceipts []string
	Columns          []meaningSelection
}

// MeaningRefreshing distinguishes automatic verification from a completed selection.
func (r CSVRevision) MeaningRefreshing() bool {
	return r.Meaning != nil && r.Meaning.Columns == nil && (r.State == "VERIFYING" || r.State == "PASS")
}

func (r CSVRevision) humanRevision() bool { return r.Access != nil || r.Meaning != nil }

// AwaitsPage tells that the page of the person opens the next card. When the owner
// asks the chat to prepare it, as after a rename, nobody else would.
func (r CSVRevision) AwaitsPage() bool {
	return r.humanRevision() && (r.State == "VERIFYING" || r.State == "PASS" && r.Comparison == "")
}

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
func (r *CSVRevision) matchReview(pin CSVPin, access, change, refresh, progress json.RawMessage, rev, version int64, hash string) error {
	if !r.validOffers() {
		return ErrProfile
	}
	if r.MeaningOffers == nil {
		if refresh != nil || change != nil || progress != nil {
			return ErrProfile
		}
		return r.matchAccess(pin, access, rev, version, hash)
	}
	// The draft of a correction may already use a newer catalog than the
	// card it answers. That card stays bound to its own saved basis.
	same := r.MeaningOffers.PublicationSetID == pin.Catalog.PublicationSetID && (r.MeaningOffers.RuleVersion == pin.SearchVersion() || pin.public() && r.MeaningOffers.RuleVersion == "1")
	if access != nil || !pin.HasColumnAccess() || !same && r.State != "CHANGES_REQUESTED" {
		return ErrProfile
	}
	next := *r
	if refresh != nil {
		if change != nil {
			return ErrProfile
		}
		keys := []string{"originRevision", "originBasisHash", "revision", "basisHash", "retired"}
		if !pin.public() {
			keys = append(keys, "basis")
		}
		fields, ok := closedFields(refresh, keys...)
		var m csvMeaningChange
		var entries []json.RawMessage
		if !ok || json.Unmarshal(refresh, &m) != nil || m.Revision != rev || m.BasisHash != hash || json.Unmarshal(fields["retired"], &entries) != nil {
			return ErrProfile
		}
		retired := make([]retiredColumn, len(entries))
		for i, entry := range entries {
			if _, ok := closedFields(entry, "ordinal", "optionIds"); !ok || json.Unmarshal(entry, &retired[i]) != nil {
				return ErrProfile
			}
		}
		if err := next.adoptMeaning(m, version, retired); err != nil {
			return err
		}
	} else if change == nil {
		if r.Meaning != nil || rev != r.Revision || hash != r.BasisHash {
			return ErrProfile
		}
	} else {
		var m csvMeaningChange
		keys := []string{"originRevision", "originBasisHash", "revision", "basisHash", "columns"}
		if !pin.public() {
			keys = append(keys, "basis")
		}
		if _, ok := closedFields(change, keys...); !ok || json.Unmarshal(change, &m) != nil || m.Columns == nil || m.Revision != rev || m.BasisHash != hash {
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
		if err := next.adoptMeaning(m, version, nil); err != nil {
			return err
		}
	}
	if progress != nil {
		var p CSVMeaningProgress
		fields := previewObject(progress)
		if len(fields) != 3 || fields["confirmed"] == nil || fields["settled"] == nil || json.Unmarshal(progress, &p) != nil || !p.Valid() || p.Total != len(r.MeaningOffers.Columns) {
			return ErrProfile
		}
		next.MeaningReview = &p
	}
	*r = next
	return nil
}

// Verify the reconstructed revision before moving the durable receipt fence.
func (r *CSVRevision) adoptMeaning(m csvMeaningChange, version int64, retired []retiredColumn) error {
	origin, hash := r.Revision, r.BasisHash
	proposal := r.Basis
	refresh := m.Columns == nil
	if r.Meaning != nil {
		proposal = r.Meaning.OriginBasis
		if !refresh {
			retired = r.Meaning.Retired
		}
		origin, hash = r.Meaning.OriginRevision, r.Meaning.OriginBasisHash
	}
	if m.OriginRevision != origin || m.OriginBasisHash != hash || m.Revision <= origin || m.Revision < r.Revision || version < r.OwnerVersion || r.Delivery != CSVReceived {
		return ErrConflict
	}
	if m.Basis == nil {
		reconstructed, err := r.MeaningOffers.compose(proposal, m, retired)
		if err != nil {
			return err
		}
		m.Basis = reconstructed
	}
	if !ValidEvidenceJSON(m.Basis) {
		return ErrProfile
	}
	doc := previewObject(m.Basis)
	h, e := rowHash(doc)
	if e != nil || h != m.BasisHash || doc["revision"] != json.Number(strconv.FormatInt(m.Revision, 10)) {
		return ErrProfile
	}
	if len(retired) == 0 {
		retired = nil
	}
	if m.Revision == r.Revision {
		if r.Meaning == nil || h != r.BasisHash || !reflect.DeepEqual(r.Meaning.Retired, retired) {
			return ErrProfile
		}
		if reflect.DeepEqual(r.Meaning.Columns, m.Columns) {
			return nil
		}
		// Confirming the provisional plan as it stands needs no new check:
		// the owner keeps the revision, its basis and its receipt.
		if r.Meaning.Columns != nil || refresh || version <= r.OwnerVersion {
			return ErrProfile
		}
		if err := r.verifySelection(previewObject(r.Basis), doc, m.Columns, retired); err != nil {
			return err
		}
		history := *r.Meaning
		history.Columns = m.Columns
		r.Meaning = &history
		r.MeaningReview = &CSVMeaningProgress{Total: len(r.MeaningOffers.Columns), Confirmed: len(m.Columns)}
		return nil
	}
	if version <= r.OwnerVersion || !r.changeable() {
		return ErrConflict
	}
	old := previewObject(r.Basis)
	if sum, err := rowHash(old); err != nil || sum != r.BasisHash {
		return ErrProfile
	}
	if refresh {
		base := previewObject(proposal)
		if sum, err := rowHash(base); err != nil || sum != hash {
			return ErrProfile
		}
		if err := r.MeaningOffers.verifyRefresh(base, doc, retired); err != nil {
			return err
		}
	} else if err := r.verifySelection(old, doc, m.Columns, retired); err != nil {
		return err
	}
	history := &csvMeaningHistory{OriginBasis: proposal, Retired: retired, OriginRevision: origin, OriginBasisHash: hash, Columns: m.Columns}
	if r.Meaning != nil {
		// The latest list binds duplicate reads. Keep earlier withdrawals
		// separately so a later catalog cannot silently restore a choice.
		history.EarlierRetired = r.Meaning.EarlierRetired
		if refresh && len(r.Meaning.Retired) > 0 {
			history.EarlierRetired = maps.Clone(history.EarlierRetired)
			if history.EarlierRetired == nil {
				history.EarlierRetired = make(map[string]bool)
			}
			for _, col := range r.Meaning.Retired {
				for _, id := range col.OptionIDs {
					history.EarlierRetired[id] = true
				}
			}
		}
		history.PreviousReceipts = slices.Clone(r.Meaning.PreviousReceipts)
	}
	if r.Receipt != "" {
		history.PreviousReceipts = append(history.PreviousReceipts, r.Receipt)
	}
	r.Meaning = history
	r.Basis, r.BasisHash, r.Revision = m.Basis, h, m.Revision
	r.State, r.Receipt, r.ReviewURL, r.ReviewEnd, r.ChallengeRenewable = "VERIFYING", "", "", time.Time{}, false
	r.CodelistSummaries, r.UnrecognizedColumns = nil, nil
	r.MeaningReview = &CSVMeaningProgress{Total: len(r.MeaningOffers.Columns), Confirmed: len(m.Columns)}
	return nil
}

// A complete selection never contains an option withdrawn by the catalog.
func (r CSVRevision) verifySelection(old, doc csvObject, columns []meaningSelection, retired []retiredColumn) error {
	if r.Meaning != nil {
		for _, choice := range columns {
			if r.Meaning.EarlierRetired[choice.OptionID] {
				return ErrProfile
			}
		}
	}
	for _, col := range retired {
		if col.Ordinal < 0 || col.Ordinal >= len(columns) || slices.Contains(col.OptionIDs, columns[col.Ordinal].OptionID) {
			return ErrProfile
		}
	}
	return r.MeaningOffers.verifyChange(old, doc, columns)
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
		if source, _ := v["source"].(csvObject); source["observed"] == nil {
			delete(p, "valueMaps")
		}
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

// sameMeaning keeps the history of a revision. Its only step forward is the
// confirmation of the provisional plan, checked again on the saved basis.
func (r CSVRevision) sameMeaning(next CSVRevision) bool {
	if Digest(r.Meaning) == Digest(next.Meaning) {
		return true
	}
	h := next.Meaning
	if r.Meaning == nil || h == nil || h.Columns == nil {
		return false
	}
	m := csvMeaningChange{h.OriginRevision, h.OriginBasisHash, next.Revision, next.BasisHash, next.Basis, h.Columns}
	return r.adoptMeaning(m, next.OwnerVersion, nil) == nil && Digest(r.Meaning) == Digest(h)
}

func (r CSVRevision) meaningAdvance(next CSVRevision) bool {
	h := next.Meaning
	if r.MeaningOffers == nil || h == nil || next.Revision <= r.Revision || next.Dispatches != r.Dispatches || next.Attempts != r.Attempts && !(next.State == "HELD" && next.Attempts == r.Attempts+1) {
		return false
	}
	if next.MeaningRefreshing() && next.State == "VERIFYING" && (next.ReviewURL != "" || !next.ReviewEnd.IsZero() || next.ChallengeRenewable || len(next.CodelistSummaries)+len(next.UnrecognizedColumns) != 0) {
		return false
	}
	m := csvMeaningChange{h.OriginRevision, h.OriginBasisHash, next.Revision, next.BasisHash, next.Basis, h.Columns}
	return r.adoptMeaning(m, next.OwnerVersion, h.Retired) == nil && reflect.DeepEqual(r.Meaning, h) && next.attestedState()
}
