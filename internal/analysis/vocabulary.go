package analysis

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const vocabularyUnavailable = "Vocabolario non disponibile"

func unavailableVocabulary(c TableCandidate) bool {
	return c.Verdict != "FIT" && (slices.Contains(c.ReasonCodes, "OBJECT_RESOLUTION_REQUIRED") || slices.Contains(c.ReasonCodes, "CODELIST_UNAVAILABLE"))
}

type CodelistScheme struct {
	RangeIri  string `json:"rangeIri"`
	SchemeIri string `json:"schemeIri"`
	Label     string `json:"label"`
}

// Validate Semantic's original FIT (including its terms) before applying
// local eligibility. Offers can only originate in the bound evidence.
func (c *TableCandidate) decodeAssessment(raw []byte, b *CSVBinding, ordinal int, name string, source *PublishedMatch, now time.Time) bool {
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &c.TableAssessment) != nil || !validTableAssessment(c.TableAssessment, now) || c.Codelist != nil && (c.Codelist.Automatic || c.Codelist.Schemes != nil || c.Codelist.Truncated || c.Codelist.OmittedSchemes != 0 || c.Codelist.Notice != "") {
		return false
	}
	if b != nil && b.Pin.TypedColumns != nil && c.Verdict == "FIT" {
		if c.Transform.typedCSV() {
			var p readerProofs
			if !negotiateReaders() || json.Unmarshal(b.ReaderProofs, &p) != nil || ordinal < 0 || ordinal >= len(p.Columns) ||
				p.Columns[ordinal].provenRange(*c, b.Pin.TypedColumns.ProofHash) == "" {
				return false
			}
		} else if slices.ContainsFunc(c.Evidence, func(e json.RawMessage) bool { return previewObject(e)["code"] == "CSV_READER_PROVEN" }) {
			return false
		}
	}
	if liveCSV(b) && !b.validTerms(*c, source) {
		return false
	}
	list, ok := c.vocabularyEvidence(ordinal)
	if !ok || list == nil {
		return ok
	}
	if c.Codelist != nil {
		return false
	}
	if !manifest.CodelistEnabled() || !liveCSV(b) || !b.Pin.reduced() || len(c.Terms) != 2*len(c.Path) {
		*c = c.WithoutVocabularyOffer()
		return true
	}
	var src csvSource
	if json.Unmarshal(b.Source, &src) != nil || ordinal < 0 || ordinal >= len(src.Projection.Header) || name != "" && name != src.Projection.Header[ordinal] {
		return false
	}
	// The draft has no shared nodes yet. Use the same path IDs as D-179
	// until the confirmed columns are assembled into one reading.
	node := "record"
	for n, rel := range c.Path[:len(c.Path)-1] {
		node = catalogNodeID(node, ordinal, n, csvCatalogHop{rel, c.Terms[2*n+2].SemanticID})
	}
	list.Automatic = b.Pin.CodelistV2()
	if !list.Automatic {
		list.Proposal = vocabularyProposal(src.Projection.Header[ordinal], node, c.TermRef, list.Schemes[0])
	}
	c.Codelist = list
	return list.Hypothesis()
}

// Read the conditional offer from the receipt, including after a checkpoint.
// The derived list alone is not evidence for the range and scheme.
func (c TableCandidate) vocabularyEvidence(ordinal int) (*TableCodelist, bool) {
	var details csvObject
	verified := false
	for _, e := range c.Evidence {
		obj := previewObject(e)
		switch obj["code"] {
		case "VERIFIED_OBJECT_VALUE_CLASS":
			verified = true
		case "CODELIST_RESOLUTION_REQUIRED":
			if details != nil || len(obj) != 3 || obj["ordinal"] != json.Number(strconv.Itoa(ordinal)) {
				return nil, false
			}
			details, _ = obj["details"].(csvObject)
			if details == nil {
				return nil, false
			}
		}
	}
	if details == nil {
		return nil, true
	}
	offers, _ := details["schemes"].([]any)
	truncated, ok := details["truncated"].(bool)
	if !ok || len(details) != 3 || details["propertyIri"] != c.TermRef || len(offers) < 1 || len(offers) > 20 || verified || c.Verdict != "FIT" || c.Group != nil || len(c.Gaps) > 0 {
		return nil, false
	}
	list := &TableCodelist{Truncated: truncated}
	for _, entry := range offers {
		o, _ := entry.(csvObject)
		var s CodelistScheme
		s.RangeIri, _ = o["rangeIri"].(string)
		s.SchemeIri, _ = o["schemeIri"].(string)
		s.Label, _ = o["label"].(string)
		if len(o) != 3 || !generationIRI.MatchString(s.RangeIri) || !generationIRI.MatchString(s.SchemeIri) || strings.TrimSpace(s.Label) == "" || utf8.RuneCountInString(s.Label) > 256 {
			return nil, false
		}
		if n := len(list.Schemes); n > 0 {
			prev := list.Schemes[n-1]
			if prev.SchemeIri > s.SchemeIri || prev.SchemeIri == s.SchemeIri && prev.RangeIri >= s.RangeIri {
				return nil, false
			}
		}
		list.Schemes = append(list.Schemes, s)
	}
	return list, true
}

func (c *TableCandidate) offers(ordinal int, p hypothesis) bool {
	if !c.requiresCodelist() || !c.Codelist.Hypothesis() || c.TermRef != p.PropertyIri {
		return false
	}
	list, ok := c.vocabularyEvidence(ordinal)
	return ok && list != nil && list.Truncated == c.Codelist.Truncated && slices.Equal(list.Schemes, c.Codelist.Schemes) &&
		slices.ContainsFunc(list.Schemes, func(s CodelistScheme) bool { return s.RangeIri == p.RangeIri && s.SchemeIri == p.SchemeIri })
}

func vocabularyProposal(field, node, property string, first CodelistScheme) json.RawMessage {
	raw, _ := json.Marshal(csvObject{
		"contract": proposalContract, "field": field, "node": node,
		"propertyIri": property, "rangeIri": first.RangeIri, "schemeIri": first.SchemeIri,
		"match":         csvObject{"criterion": "NOTATION"},
		"normalization": csvObject{"spaces": "PRESERVE", "case": "PRESERVE", "leadingZeros": "PRESERVE"},
		"validity":      csvObject{"clock": "OBSERVED_AT"}, "dependsOn": []string{},
	})
	return raw
}

// WithoutVocabularyOffer also handles checkpoints saved before the feature
// was disabled. Preserve unrelated evidence and legacy codelists.
func (c TableCandidate) WithoutVocabularyOffer() TableCandidate {
	offer := func(e json.RawMessage) bool {
		return previewObject(e)["code"] == "CODELIST_RESOLUTION_REQUIRED"
	}
	if !c.requiresCodelist() && !slices.ContainsFunc(c.Evidence, offer) {
		return c
	}
	c.Evidence = slices.DeleteFunc(slices.Clone(c.Evidence), offer)
	c.Codelist, c.Terms = nil, nil
	c.Verdict = "INSUFFICIENT_EVIDENCE"
	c.ReasonCodes = []string{"OBJECT_RESOLUTION_REQUIRED"}
	return c
}

func (c *TableCandidate) requiresCodelist() bool {
	return c != nil && c.Codelist != nil && len(c.Codelist.Schemes) > 0
}

// A confirmed vocabulary hypothesis needs its proposal in the plan.
func (f CSVField) missingCodelist(item TableReviewItem) bool {
	return item.Disposition.Kind != "EXCLUDE" && item.Disposition.Preferred.requiresCodelist() && (!f.proposed() || f.Target != nil)
}
