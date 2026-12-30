package analysis

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

type meaningEvidence struct {
	PracticeRef  string `json:"practiceRef"`
	Revision     int64  `json:"revision"`
	Ordinal      int    `json:"ordinal"`
	EvidenceHash string `json:"evidenceHash"`
}

// Only an owner read may populate this private checkpoint. The Gateway
// must re-read the evidence independently before admitting the command.
type verifiedMeaning struct {
	Evidence                 meaningEvidence
	MeaningTerms, ClassTerms []string
}

func meaningRead(start BatchStart, ordinal int) (csvObject, bool) {
	b := start.CSV
	if !manifest.LiveCatalogsEnabled() || b == nil || !batchDigest.MatchString(start.ID) || !liveID(b.ModelID) || ordinal < 0 || ordinal >= CSVMaxColumns || b.ReaderRevision == nil || *b.ReaderRevision < 1 || *b.ReaderRevision > 2147483647 {
		return nil, false
	}
	p := b.Pin
	if !p.Unit.Valid() || p.Unit.UnitRef != "table:0" || !liveID(p.PracticeRef) || !liveID(p.AssetID) || !csvSourceID(p.SourceID) || p.Tenant == "" || utf8.RuneCountInString(p.Tenant) > 256 || strings.IndexFunc(p.Tenant, unicode.IsControl) >= 0 || p.ColumnCount > 0 && ordinal >= p.ColumnCount {
		return nil, false
	}
	return csvObject{"contract": rowV2, "view": "MEANING_METADATA_V1", "analysisId": b.ModelID, "batchId": start.ID, "practiceRef": p.PracticeRef, "unitProfileRef": p.Unit, "revision": *b.ReaderRevision, "ordinal": ordinal}, true
}

func liveID(id string) bool { return CanonicalUUID(id) && id != uuid.Nil.String() }

// The Row Model opening binds this digest, not a UUID.
var batchDigest = regexp.MustCompile("^[0-9a-f]{64}$")

var meaningWord = regexp.MustCompile("^\\p{L}+(?:_\\p{L}+)*$")

func validMeaningTerms(terms, classes []string) bool {
	if len(terms) == 0 || classes == nil {
		return false
	}
	cost := 0
	for _, list := range [][]string{terms, classes} {
		words := 0
		seen := map[string]bool{}
		for _, term := range list {
			n := len(utf16.Encode([]rune(term)))
			cost += n
			words += 1 + strings.Count(term, "_")
			if cost > 48 || n < 2 || n > 32 || words > 3 || !norm.NFC.IsNormalString(term) || !meaningWord.MatchString(term) {
				return false
			}
			key := norm.NFKC.String(cases.Fold().String(norm.NFKC.String(term)))
			if seen[key] {
				return false
			}
			seen[key] = true
		}
	}
	return true
}

func verifyMeaning(raw []byte, start BatchStart, ordinal int) (*verifiedMeaning, string) {
	const denied = "MEANING_ORIGIN_DENIED"
	if _, ok := meaningRead(start, ordinal); !ok || !ValidEvidenceJSON(raw) {
		return nil, denied
	}
	doc := previewObject(raw)
	if doc["contract"] != "MeaningMetadataV1" {
		return nil, denied
	}
	if doc["state"] == "LOCAL_ONLY" && len(doc) == 3 {
		code, _ := doc["reasonCode"].(string)
		switch code {
		case "NO_VERIFIED_MEANING", "COLUMN_RESTRICTED", "PROFILE_CLASSIFICATION_PENDING", "UNSAFE_MEANING_TERMS":
			return nil, code
		}
	}
	var m struct {
		Tenant, SourceID, AssetID, Field string
		UnitProfileRef                   UnitProfileRef
		meaningEvidence
		MeaningTerms, ClassTerms []string
	}
	if len(doc) != 13 || json.Unmarshal(raw, &m) != nil {
		return nil, denied
	}
	for _, k := range []string{"tenant", "sourceId", "assetId", "practiceRef", "revision", "ordinal", "unitProfileRef", "field", "classField", "meaningTerms", "classTerms", "evidenceHash"} {
		if _, ok := doc[k]; !ok || doc[k] == nil && k != "classField" {
			return nil, denied
		}
	}
	unit, _ := doc["unitProfileRef"].(csvObject)
	if len(unit) != 4 || unit["profileId"] == nil || unit["profileVersion"] == nil || unit["unitRef"] == nil || unit["schemaHash"] == nil {
		return nil, denied
	}
	b := start.CSV
	p := b.Pin
	if m.Tenant != p.Tenant || m.SourceID != p.SourceID || m.AssetID != p.AssetID || m.PracticeRef != p.PracticeRef || m.Revision != *b.ReaderRevision || m.Ordinal != ordinal || m.UnitProfileRef != p.Unit {
		return nil, denied
	}
	if m.Field != "COLUMN_MEANING_LABEL" && m.Field != "APPROVED_COLUMN_TERM" || len(m.ClassTerms) == 0 && doc["classField"] != nil || len(m.ClassTerms) > 0 && doc["classField"] != "ROW_CLASS_LABEL" {
		return nil, denied
	}
	delete(doc, "evidenceHash")
	hash, err := rowHash(doc)
	if err != nil || hash != m.EvidenceHash {
		return nil, denied
	}
	if !validMeaningTerms(m.MeaningTerms, m.ClassTerms) {
		return nil, "UNSAFE_MEANING_TERMS"
	}
	return &verifiedMeaning{m.meaningEvidence, m.MeaningTerms, m.ClassTerms}, ""
}

func (m verifiedMeaning) request(scope Scope, pin CSVPin) csvObject {
	key := "batch:" + Digest([]any{BatchMode, scope, pin.AssetID, pin.Unit, m.Evidence, "PROPERTY"})
	return csvObject{"requestedArtifactType": "PROPERTY", "intent": strings.Join(m.MeaningTerms, " "), "preferredLanguages": []string{"it"}, "idempotencyKey": key, "meaningTerms": m.MeaningTerms, "classTerms": m.ClassTerms, "meaningEvidence": m.Evidence}
}
