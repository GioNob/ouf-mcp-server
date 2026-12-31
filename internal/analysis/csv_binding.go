package analysis

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

const CSVMaxColumns = 512

type KeyDecision struct {
	Ordinal int    `json:"ordinal"`
	Code    string `json:"code"`
}
type CSVPin struct {
	Verification    string            `json:"verification,omitempty"`
	ColumnCount     int               `json:"columnCount,omitempty"`
	KeyDecisions    []KeyDecision     `json:"keyDecisions,omitempty"`
	TypedColumns    *readerPin        `json:"typedColumns,omitempty"`
	Extensions      []string          `json:"extensions,omitempty"`
	AccessPolicyRef string            `json:"accessPolicyRef,omitempty"`
	Tenant          string            `json:"tenant"`
	SourceID        string            `json:"sourceId"`
	PracticeRef     string            `json:"practiceRef"`
	AssetID         string            `json:"assetId"`
	Unit            UnitProfileRef    `json:"unitProfileRef"`
	ProfileHash     string            `json:"profileHash"`
	FileHash        string            `json:"fileHash,omitempty"`
	Contracts       []string          `json:"contracts"`
	Catalog         RowCatalog        `json:"catalog"`
	Generation      string            `json:"generation"`
	Version         int64             `json:"version"`
	State           string            `json:"state"`
	EligibleFrom    time.Time         `json:"eligibleFrom"`
	Classifications []json.RawMessage `json:"classifications"`
	SharedLists     []json.RawMessage `json:"sharedLists,omitzero"`
	Points          []json.RawMessage `json:"points,omitzero"`
}

// Only the canonical source is retained. Neither a sample nor a user supplied
// summary can prove the counts or the file behind the owner's pin.
type CSVBinding struct {
	Destination       *CSVDestination `json:"destination,omitempty"`
	MeaningReview     bool            `json:"meaningReview,omitempty"`
	ColumnMeaningRule string          `json:"columnMeaningRule,omitempty"`
	ReaderProofs      json.RawMessage `json:"readerProofs,omitempty"`
	ReaderRevision    *int64          `json:"readerRevision,omitempty"`
	PracticeVersion   int64           `json:"practiceVersion"`
	Pin               CSVPin          `json:"pin"`
	ModelID           string          `json:"analysisId"`
	Source            json.RawMessage `json:"source"`
}

type csvSource struct {
	Keys                       map[string]string `json:"-"`
	SourceID, Mode, SchemaHash string
	UnitProfileRef             UnitProfileRef
	Projection                 struct {
		Header  []string
		Columns map[string]struct{ Type string }
	}
	Observed struct {
		FileHash string
		RowCount int64
		Columns  map[string]struct{ NullCount, DistinctCount int64 }
	}
}

func (b CSVBinding) snapshot() csvSource {
	var src csvSource
	_ = json.Unmarshal(b.Source, &src)
	if b.Pin.public() {
		src.Keys = map[string]string{}
		for _, d := range b.Pin.KeyDecisions {
			if d.Ordinal >= 0 && d.Ordinal < len(src.Projection.Header) {
				src.Keys[src.Projection.Header[d.Ordinal]] = d.Code
			}
		}
	}
	return src
}

func (pin CSVPin) HasColumnAccess() bool {
	return pin.AccessPolicyRef == csvAccessPolicy
}

var generationIRI = regexp.MustCompile("^[A-Za-z][A-Za-z0-9+.-]*:[^\\s<>\"{}|\\\\^\x60]+$")

func (pin CSVPin) CodelistV3() bool {
	return manifest.CodelistV3Enabled() && slices.Equal(pin.Extensions, []string{"ouf.codelist.v3"})
}

// CodelistV2 reports use of the shared automatic exchange (v2 or v3).
func (pin CSVPin) CodelistV2() bool {
	return pin.CodelistV3() || manifest.CodelistV2Enabled() && slices.Equal(pin.Extensions, []string{"ouf.codelist.v2"})
}

func (pin CSVPin) public() bool { return pin.Verification == "PROFILE_VERIFIED" }
func (pin CSVPin) validDecisions(n int) bool {
	if !pin.public() || pin.ColumnCount != n || n < 1 || n > CSVMaxColumns || len(pin.KeyDecisions) != n {
		return false
	}
	for i, d := range pin.KeyDecisions {
		if d.Ordinal != i {
			return false
		}
		switch d.Code {
		case "COMPLETE_UNIQUE", "MISSING", "REPEATED", "MISSING_AND_REPEATED", "UNKNOWN":
		default:
			return false
		}
	}
	return true
}
func (pin CSVPin) reduced() bool {
	return pin.CodelistV2() || slices.Equal(pin.Extensions, []string{"ouf.codelist.v1"})
}

func (pin CSVPin) validFor(tenant string, p Profile) bool {
	if pin.AccessPolicyRef != "" && !pin.HasColumnAccess() {
		return false
	}
	if pin.public() {
		if !pin.validDecisions(p.ColumnCount) || !pin.HasColumnAccess() || !csvSourceID(pin.SourceID) || pin.FileHash != "" || pin.Points != nil || pin.SharedLists != nil || len(pin.Classifications) != 0 || !generationIRI.MatchString(pin.Generation) || utf8.RuneCountInString(pin.Generation) > 256 || pin.Version >= 1<<53 || pin.Extensions != nil && (!manifest.CodelistEnabled() || !pin.reduced()) {
			return false
		}
	} else if pin.Verification != "" || pin.ColumnCount != 0 || pin.KeyDecisions != nil {
		return false
	} else if pin.Extensions != nil {
		if !manifest.CodelistEnabled() || !pin.reduced() || pin.FileHash != "" || pin.SharedLists != nil || pin.Points != nil || len(pin.Classifications) != 0 || !generationIRI.MatchString(pin.Generation) || utf8.RuneCountInString(pin.Generation) > 256 || pin.Version >= 1<<53 {
			return false
		}
	} else if !unitHash.MatchString(pin.FileHash) || pin.Points == nil || pin.SharedLists == nil {
		return false
	}
	if pin.SourceID == "" || !unitHash.MatchString(pin.ProfileHash) ||
		!pin.Unit.Valid() || pin.Unit.UnitRef != "table:0" || p.unitProfileRef() == nil || *p.unitProfileRef() != pin.Unit ||
		!CanonicalUUID(pin.PracticeRef) || pin.PracticeRef == uuid.Nil.String() || tenant == "" || tenant != pin.Tenant || pin.AssetID != p.AssetID || !CanonicalUUID(pin.AssetID) ||
		pin.Version < 1 || pin.State != "ACTIVE" || pin.EligibleFrom.IsZero() || time.Now().Before(pin.EligibleFrom) || pin.Generation == "" ||
		pin.Classifications == nil ||
		!slices.Equal(pin.Contracts, []string{rowV2, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}) ||
		!unitHash.MatchString(pin.Catalog.Hash) || !CanonicalUUID(pin.Catalog.PublicationSetID) || pin.Catalog.Version == "" {
		return false
	}
	return true
}

func (b CSVBinding) Validate(tenant string, p Profile) error {
	if d := b.Destination; d != nil && (!d.valid() || !csvSourceID(b.Pin.SourceID) || d.Mode == "REPLACE" && (d.SourceID != b.Pin.SourceID || d.BasePracticeRef == b.Pin.PracticeRef)) {
		return ErrProfile
	}
	if b.ColumnMeaningRule != "" && b.ColumnMeaningRule != columnRule {
		return ErrProfile
	}
	pin := b.Pin
	if !manifest.RowModelV2Enabled() || !(ValidBatchAttempt(b.ModelID) || (pin.public() || pin.reduced()) && CanonicalUUID(b.ModelID) && b.ModelID != uuid.Nil.String()) || b.ModelID == pin.PracticeRef ||
		b.PracticeVersion < 1 || !pin.validFor(tenant, p) || len(b.Source) > 2<<20 || !ValidEvidenceJSON(b.Source) {
		return ErrProfile
	}
	var src csvSource
	var obj map[string]any
	resolve := contracts.CSVSourceSchema
	if pin.public() {
		resolve = contracts.ChatSourceSchema
	} else if pin.reduced() {
		resolve = contracts.HistoricalChatSource
	}
	schema, err := resolve()
	if err != nil || json.Unmarshal(b.Source, &obj) != nil || schema.Validate(obj) != nil || json.Unmarshal(b.Source, &src) != nil {
		return ErrProfile
	}
	if !unitHash.MatchString(src.SchemaHash) || src.UnitProfileRef != pin.Unit || src.SourceID != pin.SourceID || src.Mode != "CSV" || src.Observed.FileHash != pin.FileHash {
		return ErrProfile
	}
	if pin.public() || !pin.reduced() {
		doc := previewObject(b.Source)
		hash, err := rowHash(doc)
		if err != nil || hash != pin.ProfileHash {
			return ErrProfile
		}
		schemaHash, err := rowHash(map[string]any{"schemaVersion": doc["schemaVersion"], "projection": doc["projection"]})
		if err != nil || src.SchemaHash != schemaHash {
			return ErrProfile
		}

	}
	if pin.public() {
		proj, _ := previewObject(b.Source)["projection"].(csvObject)
		h, e := rowHash([]any{"TABLE", proj["delimiter"], proj["header"]})
		if e != nil || h != pin.Unit.SchemaHash {
			return ErrProfile
		}
	}
	if _, err = b.readers(src); err != nil {
		return err
	}
	n := len(src.Projection.Header)
	if n > CSVMaxColumns {
		return UnitError("TABLE_COLUMN_LIMIT_EXCEEDED")
	}
	if n < 1 || p.ColumnCount != n || len(src.Projection.Columns) != n || !pin.public() && len(src.Observed.Columns) != n {
		return ErrProfile
	}
	seen := map[string]bool{}
	for _, name := range src.Projection.Header {
		if pin.public() {
			if seen[name] || !UsableColumnName(name) || src.Projection.Columns[name].Type != "string" {
				return ErrProfile
			}
			seen[name] = true
			continue
		}
		stats, ok := src.Observed.Columns[name]
		if pin.reduced() && src.Projection.Columns[name].Type != "string" || seen[name] || !ok || !csvDataType(src.Projection.Columns[name].Type) || stats.NullCount > src.Observed.RowCount || stats.DistinctCount > src.Observed.RowCount-stats.NullCount {
			return ErrProfile
		}
		seen[name] = true
	}
	return nil
}

func (b CSVBinding) digest() string  { return strings.TrimPrefix(b.Pin.ProfileHash, "sha256:") }
func (b CSVBinding) catalog() string { return strings.TrimPrefix(b.Pin.Catalog.Hash, "sha256:") }
func (b CSVBinding) profile() map[string]any {
	u := b.Pin.Unit
	return map[string]any{"profileId": u.ProfileID, "profileVersion": u.Version, "unitRef": u.UnitRef, "schemaHash": strings.TrimPrefix(u.SchemaHash, "sha256:"), "profileDigest": b.digest()}
}
func csvDataType(typ string) bool {
	switch strings.ToUpper(typ) {
	case "STRING", "INTEGER", "DECIMAL", "BOOLEAN", "DATE", "DATETIME", "TIME", "URI", "IRI", "UNKNOWN":
		return true
	}
	return false
}

func csvRowClass(ref string) bool {
	return len(ref) <= 512 && ValidTableReference(ref) && strings.Contains(ref, ":")
}

var propertyIRI = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9:._~/#%@+\\p{L}\\p{N}-]*$")

func validPropertyIRI(ref string) bool {
	return len(ref) <= 2048 && strings.Contains(ref, ":") && propertyIRI.MatchString(ref)
}

func ValidCSVClassIRI(ref string) bool {
	return csvRowClass(ref)
}

func (b CSVBinding) classes(id string) (json.RawMessage, error) {
	src := b.snapshot()
	cols := make([]map[string]any, len(src.Projection.Header))
	for n, name := range src.Projection.Header {
		if !csvDataType(src.Projection.Columns[name].Type) {
			return nil, ErrProfile
		}
		cols[n] = map[string]any{"ordinal": n, "name": name, "dataType": strings.ToUpper(src.Projection.Columns[name].Type)}
		if !b.Pin.public() {
			cols[n]["nonNullCount"] = src.Observed.RowCount - src.Observed.Columns[name].NullCount
		}
	}
	if b.Pin.public() {
		return json.Marshal(csvObject{"analysisId": id, "profile": b.profile(), "profileSummary": csvObject{"columns": cols}, "catalogHash": b.catalog(), "hints": []string{}})
	}
	return json.Marshal(map[string]any{"analysisId": id, "profile": b.profile(), "profileSummary": map[string]any{"rowCount": src.Observed.RowCount, "columns": cols}, "catalogHash": b.catalog(), "hints": []string{}})
}
func (b CSVBinding) UsableClass(c TableClassCandidate) bool {
	if manifest.CSVMissingTermsEnabled() {
		p, ok := b.livePublication(c.Published, c.ClassRef)
		return ok && csvRowClass(c.ClassRef) && c.Meaning() != "" && samePublication(p, c.Publication)
	}
	return c.Publication != nil && c.ClassRef == c.Publication.SemanticID && csvRowClass(c.ClassRef) && b.accepts(*c.Publication)
}
func (b CSVBinding) accepts(p PublishedMatch) bool {
	return p.PublicationSetID == b.Pin.Catalog.PublicationSetID && CanonicalUUID(p.RevisionID) && p.SemanticVersion != "" && (ValidTableReference(p.SemanticID) || validPropertyIRI(p.SemanticID))
}
func (b CSVBinding) published(raw []byte, p PublishedMatch, typ string) bool {
	if _, ok := closedFields(raw, "semanticId", "semanticVersion", "revisionId", "publicationSetId", "artifactType", "status"); !ok || !b.accepts(p) || !ValidEvidenceJSON(raw) {
		return false
	}
	doc := previewObject(raw)
	return doc["semanticId"] == p.SemanticID && doc["semanticVersion"] == p.SemanticVersion && doc["revisionId"] == p.RevisionID && doc["publicationSetId"] == p.PublicationSetID && doc["artifactType"] == typ && doc["status"] == "ACTIVE"
}

func (b CSVBinding) assessment(in TableAssessInput, opt TableWorkOption, invalid *int64) (json.RawMessage, json.RawMessage, error) {
	src := b.snapshot()
	t := &in.Target
	if !in.Valid() || !csvRowClass(t.SubjectRef) || t.Ordinal >= len(src.Projection.Header) || len(t.Path) == 0 || t.Path[len(t.Path)-1] != opt.TermRef {
		return nil, nil, ErrInvalid
	}
	if opt.Publication != nil {
		if !b.accepts(*opt.Publication) || opt.Publication.SemanticID != opt.TermRef || in.Candidate.TermRef != opt.Publication.RevisionID {
			return nil, nil, ErrProfile
		}
	} else if opt.RequestID == "" || in.Candidate != tableWorkCandidateRef(opt) {
		return nil, nil, ErrScope
	}
	if !b.Pin.TransformValid(in) {
		return nil, nil, ErrInvalid
	}
	name := src.Projection.Header[t.Ordinal]
	typ := src.Projection.Columns[name].Type
	if !csvDataType(typ) {
		return nil, nil, ErrProfile
	}
	target := map[string]any{"ordinal": t.Ordinal, "subjectRef": t.SubjectRef, "dataType": strings.ToUpper(typ)}
	if !b.Pin.public() {
		var count int64
		if invalid != nil {
			count = *invalid
		} else if !strings.EqualFold(typ, "string") {
			return nil, nil, ErrProfile
		}
		nonNull := src.Observed.RowCount - src.Observed.Columns[name].NullCount
		if count < 0 || count > nonNull {
			return nil, nil, ErrProfile
		}
		target["nonNullCount"], target["invalidCount"] = nonNull, count
	}
	if t.Transform.typedCSV() {
		if !negotiateReaders() || b.Pin.TypedColumns == nil || t.Transform.proofHash() != b.Pin.TypedColumns.ProofHash {
			return nil, nil, ErrInvalid
		}
		p, err := b.readers(src)
		if err != nil || *b.ReaderRevision < 0 || p.Columns[t.Ordinal].reader() != t.Transform.ID || src.Projection.Columns[name].Type != "string" {
			return nil, nil, ErrProfile
		}
		in.ExpectedRevision = *b.ReaderRevision
		c := p.Columns[t.Ordinal]
		r, _ := findReader(b.Pin.readers(), t.Transform.ID)
		target["dataType"] = r.Type
		if !b.Pin.public() {
			target["nonNullCount"], target["invalidCount"] = c.NonNullCount, r.counts(c).InvalidCount
		}
	}
	raw, _ := json.Marshal(target)
	digest, err := rowHash(previewObject(raw))
	if err != nil {
		return nil, nil, err
	}
	context, err := json.Marshal(map[string]any{"profile": b.profile(), "catalogHash": b.catalog(), "rowClassRef": t.SubjectRef, "targetProfile": target, "targetContextDigest": strings.TrimPrefix(digest, "sha256:")})
	if err != nil {
		return nil, nil, err
	}
	args, err := json.Marshal(in)
	return args, context, err
}

func (s BatchStart) CurrentCatalog(hash string) bool {
	if s.CSV != nil {
		return s.FileContracts == rowV2Contracts() && s.FileContracts.Enabled() && hash == s.CSV.catalog()
	}
	return hash != "" && hash == TableCatalogHash()
}
