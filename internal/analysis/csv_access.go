package analysis

import (
	"encoding/json"
	"reflect"
	"slices"
	"strconv"
	"time"
)

const (
	csvDataset          = "http://www.w3.org/ns/dcat#Dataset"
	csvAccessPolicy     = "urn:ouf:csv:access:v1"
	csvRestrictedReason = "Riservata per difetto."
	csvOpenReason       = "Apertura esplicita in THS."
)

type csvAccessRevision struct {
	OriginRevision  int64  `json:"originRevision"`
	OriginBasisHash string `json:"originBasisHash"`
	OpenOrdinals    []int  `json:"openOrdinals"`
}

// One private copy of the MCP proposal, plus enough information to
// reconstruct every observed access selection without chaining edits.
type csvAccessHistory struct {
	Origin  json.RawMessage
	Changes []csvAccessChange
}
type csvAccessChange struct {
	PreviousRevision, PreviousVersion int64
	PreviousHash, PreviousReceipt     string
	OpenOrdinals                      []int
}

func (r CSVRevision) accessOrigin() (json.RawMessage, int64, string) {
	if r.Access == nil {
		return r.Basis, r.Revision, r.BasisHash
	}
	if len(r.Access.Changes) == 0 {
		return nil, 0, ""
	}
	first := r.Access.Changes[0]
	return r.Access.Origin, first.PreviousRevision, first.PreviousHash
}

// The ordinal is defined by the frozen source, never by a chat page.
// BuildCSV stored exactly one leaf per header in that same order.
func (r CSVRevision) accessBasis(revision int64, open []int) (json.RawMessage, string, error) {
	raw, original, hash := r.accessOrigin()
	doc := previewObject(raw)
	h, err := rowHash(doc)
	if err != nil || h != hash || original < 1 || revision <= original || doc["revision"] != json.Number(strconv.FormatInt(original, 10)) || open == nil || len(open) > 1024 {
		return nil, "", ErrProfile
	}
	var basis struct {
		Source csvSource
		Plan   struct {
			Roots  map[string]string
			Leaves []struct {
				RowLeaf
				PolicyRef   string
				Constructor struct{ Inputs []struct{ FieldName string } }
			}
		}
	}
	if json.Unmarshal(raw, &basis) != nil || basis.Source.Mode != "CSV" || basis.Plan.Roots["dataset"] != csvDataset {
		return nil, "", ErrProfile
	}
	header := basis.Source.Projection.Header
	leaves := basis.Plan.Leaves
	if len(header) == 0 || len(header) != len(leaves) {
		return nil, "", ErrProfile
	}
	selected := map[string]bool{}
	for i, n := range open {
		if n < 0 || n >= len(header) || i > 0 && n <= open[i-1] {
			return nil, "", ErrProfile
		}
		selected[header[n]] = true
	}
	plan, _ := doc["plan"].(csvObject)
	entries, _ := plan["leaves"].([]any)
	if len(entries) != len(header) {
		return nil, "", ErrProfile
	}
	for n, l := range leaves {
		if l.Field != header[n] || l.PolicyRef != csvAccessPolicy || l.DataAccessLabel != "RESTRICTED" || l.AccessReason != csvRestrictedReason {
			return nil, "", ErrProfile
		}
		if !selected[l.Field] {
			continue
		}
		property, _ := l.Target["propertyIri"].(string)
		if l.Action != "INCLUDE" || property == "" {
			return nil, "", ErrProfile
		}
		for _, dep := range l.DependsOn {
			if !selected[dep] {
				return nil, "", ErrProfile
			}
		}
		for _, input := range l.Constructor.Inputs {
			if !selected[input.FieldName] {
				return nil, "", ErrProfile
			}
		}
		entry, ok := entries[n].(csvObject)
		if !ok {
			return nil, "", ErrProfile
		}
		entry["dataAccessLabel"], entry["accessReason"] = "OPEN", csvOpenReason
	}
	doc["revision"] = json.Number(strconv.FormatInt(revision, 10))
	h, err = rowHash(doc)
	if err != nil {
		return nil, "", err
	}
	body, err := json.Marshal(doc)
	return body, h, err
}

func (r *CSVRevision) matchAccess(p CSVPin, raw json.RawMessage, revision, version int64, hash string) error {
	if raw == nil {
		if r.Access != nil || revision != r.Revision || hash != r.BasisHash {
			return ErrProfile
		}
		return nil
	}
	var a csvAccessRevision
	fields, ok := closedFields(raw, "originRevision", "originBasisHash", "openOrdinals")
	if p.AccessPolicyRef != csvAccessPolicy || !ok || json.Unmarshal(raw, &a) != nil {
		return ErrProfile
	}
	// encoding/json would otherwise decode a null array element as ordinal zero.
	var ordinals []json.RawMessage
	if json.Unmarshal(fields["openOrdinals"], &ordinals) != nil {
		return ErrProfile
	}
	for _, ordinal := range ordinals {
		if string(ordinal) == "null" {
			return ErrProfile
		}
	}
	_, n, h := r.accessOrigin()
	if a.OriginRevision != n || a.OriginBasisHash != h {
		return ErrProfile
	}
	if revision == r.Revision {
		if r.Access == nil || len(r.Access.Changes) == 0 || hash != r.BasisHash || !slices.Equal(a.OpenOrdinals, r.Access.Changes[len(r.Access.Changes)-1].OpenOrdinals) {
			return ErrProfile
		}
		return nil
	}
	return r.applyAccess(revision, version, hash, a.OpenOrdinals)
}

func (r *CSVRevision) applyAccess(revision, version int64, hash string, open []int) error {
	if revision <= r.Revision || version <= r.OwnerVersion || r.Delivery != CSVReceived || r.State != "IN_REVIEW" && r.State != "PASS" && r.State != "VERIFYING" {
		return ErrConflict
	}
	var previous []int
	if r.Access != nil {
		if len(r.Access.Changes) == 0 {
			return ErrProfile
		}
		previous = r.Access.Changes[len(r.Access.Changes)-1].OpenOrdinals
	}
	if revision == r.Revision+1 && slices.Equal(previous, open) {
		return ErrConflict
	}
	body, expected, err := r.accessBasis(revision, open)
	if err != nil || hash != expected {
		return ErrProfile
	}
	origin, _, _ := r.accessOrigin()
	history := &csvAccessHistory{Origin: origin}
	if r.Access != nil {
		history.Changes = slices.Clone(r.Access.Changes)
	}
	history.Changes = append(history.Changes, csvAccessChange{r.Revision, r.OwnerVersion, r.BasisHash, r.Receipt, open})
	r.Access, r.Basis, r.BasisHash, r.Revision = history, body, hash, revision
	r.State, r.Receipt, r.ReviewURL, r.ReviewEnd, r.ChallengeRenewable = "VERIFYING", "", "", time.Time{}, false
	return nil
}

// Validate the same transition against the locked head, including the
// proposal and all previous selections, before replacing the checkpoint.
func (r CSVRevision) accessAdvance(next CSVRevision) bool {
	if next.Access == nil || len(next.Access.Changes) == 0 || next.Revision <= r.Revision || next.Dispatches != r.Dispatches || next.Attempts != r.Attempts {
		return false
	}
	changes := next.Access.Changes
	if r.applyAccess(next.Revision, next.OwnerVersion, next.BasisHash, changes[len(changes)-1].OpenOrdinals) != nil || !r.sameAccess(next) {
		return false
	}
	return next.State == "VERIFYING" && next.Receipt == "" || next.attestedProgress() || next.State == "HELD" && len(next.Reasons) > 0
}

func (r CSVRevision) attestedProgress() bool {
	if r.Access == nil || slices.ContainsFunc(r.Access.Changes, func(c csvAccessChange) bool { return c.PreviousReceipt == r.Receipt }) {
		return false
	}
	return CanonicalUUID(r.Receipt) && (r.State == "PASS" || r.State == "BLOCKED" || r.State == "IN_REVIEW" || r.State == "CHANGES_REQUESTED" || slices.Contains(csvPublicationStates, r.State))
}

func (r CSVRevision) sameAccess(next CSVRevision) bool {
	if !reflect.DeepEqual(r.Access, next.Access) {
		return false
	}
	if r.Access == nil {
		return true
	}
	hash, err := rowHash(previewObject(next.Basis))
	return err == nil && hash == r.BasisHash && (r.Receipt == "" || next.Receipt == r.Receipt)
}
