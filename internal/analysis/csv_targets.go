package analysis

import (
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Private owner request, always bound to the attested revision, never a chat command.
type meaningTargets struct {
	Contract         string          `json:"contract"`
	RequestID        string          `json:"requestId"`
	OriginRevision   int64           `json:"originRevision"`
	OriginBasisHash  string          `json:"originBasisHash"`
	PublicationSetID string          `json:"publicationSetId"`
	Columns          []meaningTarget `json:"columns"`
}

type meaningTarget struct {
	Ordinal         int    `json:"ordinal"`
	SemanticID      string `json:"semanticId"`
	SemanticVersion string `json:"semanticVersion"`
	RevisionID      string `json:"revisionId"`
}

// targetTerm is the published term that the owner asked for in this proposal.
func (r CSVRevision) targetTerm(ordinal int) string {
	if r.RefreshedBy == "" || r.TargetOrigin == nil || r.TargetOrigin.MeaningTargets == nil {
		return ""
	}
	for _, col := range r.TargetOrigin.MeaningTargets.Columns {
		if col.Ordinal == ordinal {
			return col.SemanticID
		}
	}
	return ""
}

func (r *CSVRevision) readTargets(raw json.RawMessage, state string, version int64) error {
	if raw == nil {
		if r.MeaningTargets != nil && state == "CHANGES_REQUESTED" {
			return ErrConflict
		}
		return nil
	}
	f, ok := closedFields(raw, "contract", "requestId", "originRevision", "originBasisHash", "publicationSetId", "columns")
	var t meaningTargets
	var columns []json.RawMessage
	if !ok || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &t) != nil || t.Contract != "ouf.csv.meaning-targets.v1" || !CanonicalUUID(t.RequestID) || !CanonicalUUID(t.PublicationSetID) ||
		!ValidBatchHash(t.OriginBasisHash) || t.OriginRevision < 1 || t.OriginRevision > 2147483647 || len(t.Columns) < 1 || len(t.Columns) > 100 || json.Unmarshal(f["columns"], &columns) != nil {
		return ErrProfile
	}
	if state != "CHANGES_REQUESTED" || r.MeaningOffers == nil || r.Reading == nil || r.Delivery != CSVReceived || t.OriginRevision != r.Revision || t.OriginBasisHash != strings.TrimPrefix(r.BasisHash, "sha256:") || t.RequestID == r.CommandKey {
		return ErrConflict
	}
	seen := map[int]bool{}
	for n, col := range t.Columns {
		if _, ok := closedFields(columns[n], "ordinal", "semanticId", "semanticVersion", "revisionId"); !ok || col.Ordinal < 0 || col.Ordinal >= len(r.MeaningOffers.Columns) || seen[col.Ordinal] || !columnIRI(col.SemanticID) || !CanonicalUUID(col.RevisionID) ||
			col.Ordinal >= CSVMaxColumns || col.SemanticVersion == "" || utf8.RuneCountInString(col.SemanticVersion) > 128 || strings.ContainsFunc(col.SemanticVersion, unicode.IsSpace) || strings.ContainsFunc(col.SemanticVersion, unicode.IsControl) {
			return ErrProfile
		}
		seen[col.Ordinal] = true
	}
	if r.MeaningTargets != nil && (Digest(r.MeaningTargets) != Digest(t) || version != r.OwnerVersion) {
		return ErrConflict
	}
	if r.MeaningTargets == nil {
		r.TargetReuse = nil
		r.TargetRequest, r.TargetReplacementVersion = "", 0
		r.TargetStop, r.TargetReplacement, r.TargetDispatches, r.TargetHeld = "", "", 0, false
	}
	r.MeaningTargets = &t
	return nil
}

// Only a completed search can offer creation. The chat needs no
// definitions, examples or vocabulary members to accompany the page.
func (d TableDraft) meaningHint(offers *CSVMeaningOffers, items []TableReviewItem) string {
	p := d.RowClass.Pipeline
	if p == nil || !d.Start.CSV.Pin.public() || p.Pending() {
		return ""
	}
	var proofs readerProofs
	_ = json.Unmarshal(d.Start.CSV.ReaderProofs, &proofs)
	hint := ""
	for n, col := range offers.Columns {
		if col.Use != "VALUE" {
			continue
		}
		s := p.Columns[n]
		if s == nil || len(col.Options) > 0 && !s.onlyGenericFits() {
			continue
		}
		if !col.Complete || s.Truncated || manifest.ExternalDiscoveryEnabled() && s.Live != nil && s.Live.V2 != nil && !s.Live.V2.noMatchRecorded() {
			return "INCOMPLETE"
		}
		if items[n].Search.RequestID == "" || !s.RowChecked || s.Batch == nil || s.Batch.Result == nil || !s.Batch.Result.Complete || s.Batch.Result.More {
			continue
		}
		name := meaningWords(items[n].Name)
		capacity := name == "capienza" || name == "capienza pubblico"
		if capacity && n < len(proofs.Columns) && proofs.Columns[n].Reader == "INTEGER_V1" && !proofs.Columns[n].Partial && !proofs.Columns[n].RequiresConfirmation {
			hint = "CAPACITY"
		} else if hint == "" && (s.Asked >= otherWordsRounds || items[n].Search.Reformulations >= otherWordsRounds || capacity) {
			hint = "MISSING"
		}
	}
	return hint
}

func (r CSVRevision) targetsReady(d TableDraft) bool {
	t := r.MeaningTargets
	return t != nil && !r.TargetHeld && r.State == "CHANGES_REQUESTED" && r.Revision == t.OriginRevision && strings.TrimPrefix(r.BasisHash, "sha256:") == t.OriginBasisHash && d.Start.CSV.Pin.Catalog.PublicationSetID == t.PublicationSetID && len(r.TargetFits) == len(t.Columns)
}
