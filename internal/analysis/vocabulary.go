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

type CodelistScheme struct {
	RangeIri  string `json:"rangeIri"`
	SchemeIri string `json:"schemeIri"`
	Label     string `json:"label"`
}

// Validate Semantic's original FIT (including its terms) before applying
// local eligibility. Offers can only originate in the bound evidence.
func (c *TableCandidate) decodeAssessment(raw []byte, b *CSVBinding, ordinal int, name string, source *PublishedMatch, now time.Time) bool {
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &c.TableAssessment) != nil || !validTableAssessment(c.TableAssessment, now) || c.Codelist != nil && (c.Codelist.Schemes != nil || c.Codelist.Truncated || c.Codelist.OmittedSchemes != 0 || c.Codelist.Notice != "") {
		return false
	}
	var details csvObject
	verified := false
	for _, e := range c.Evidence {
		obj := previewObject(e)
		switch obj["code"] {
		case "VERIFIED_OBJECT_VALUE_CLASS":
			verified = true
		case "CODELIST_RESOLUTION_REQUIRED":
			if details != nil || len(obj) != 3 || obj["ordinal"] != json.Number(strconv.Itoa(ordinal)) {
				return false
			}
			details, _ = obj["details"].(csvObject)
			if details == nil {
				return false
			}
		}
	}
	if liveCSV(b) && !b.validTerms(*c, source) {
		return false
	}
	if details == nil {
		return true
	}
	offers, _ := details["schemes"].([]any)
	truncated, ok := details["truncated"].(bool)
	if !ok || len(details) != 3 || details["propertyIri"] != c.TermRef || len(offers) < 1 || len(offers) > 20 || verified || c.Verdict != "FIT" || c.Group != nil || c.Codelist != nil || len(c.Gaps) > 0 {
		return false
	}
	list := &TableCodelist{Truncated: truncated}
	for _, entry := range offers {
		o, _ := entry.(csvObject)
		var s CodelistScheme
		s.RangeIri, _ = o["rangeIri"].(string)
		s.SchemeIri, _ = o["schemeIri"].(string)
		s.Label, _ = o["label"].(string)
		if len(o) != 3 || !generationIRI.MatchString(s.RangeIri) || !generationIRI.MatchString(s.SchemeIri) || strings.TrimSpace(s.Label) == "" || utf8.RuneCountInString(s.Label) > 256 {
			return false
		}
		if n := len(list.Schemes); n > 0 {
			prev := list.Schemes[n-1]
			if prev.SchemeIri > s.SchemeIri || prev.SchemeIri == s.SchemeIri && prev.RangeIri >= s.RangeIri {
				return false
			}
		}
		list.Schemes = append(list.Schemes, s)
	}
	if !manifest.CodelistEnabled() || !liveCSV(b) || !b.Pin.reduced() || len(c.Path) != 1 {
		*c = c.WithoutVocabularyOffer()
		return true
	}
	var src csvSource
	if json.Unmarshal(b.Source, &src) != nil || ordinal < 0 || ordinal >= len(src.Projection.Header) || name != "" && name != src.Projection.Header[ordinal] {
		return false
	}
	first := list.Schemes[0]
	list.Proposal, _ = json.Marshal(csvObject{
		"contract": proposalContract, "field": src.Projection.Header[ordinal], "node": "record",
		"propertyIri": c.TermRef, "rangeIri": first.RangeIri, "schemeIri": first.SchemeIri,
		"match":         csvObject{"criterion": "NOTATION"},
		"normalization": csvObject{"spaces": "PRESERVE", "case": "PRESERVE", "leadingZeros": "PRESERVE"},
		"validity":      csvObject{"clock": "OBSERVED_AT"}, "dependsOn": []string{},
	})
	c.Codelist = list
	return list.Hypothesis()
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
