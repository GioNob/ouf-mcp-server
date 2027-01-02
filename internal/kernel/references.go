package kernel

import (
	"encoding/json"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

// A review is independent of the import. Keep the validated action for
// both legacy practice reads and terminal/resume observations.
func referencePractice(next, args, obs nextstep.Object) {
	practice, _ := args["onboardingVersionId"].(string)
	source, _ := args["sourceId"].(string)
	if practice == "" || source == "" || obs["onboardingVersionId"] != practice || obs["sourceId"] != source ||
		obs["practiceRef"] != nil && obs["practiceRef"] != practice {
		return
	}
	switch obs["state"] {
	case "VISIBLE":
		if obs["workflowState"] != "ACTIVE" || next["reasonCode"] != "CSV_VISIBLE" || next["action"] != "DONE" && next["action"] != "CALL_TOOL" {
			return
		}
	case "IN_REVIEW":
		if obs["workflowState"] != "IN_REVIEW" || next["action"] != "WAIT_FOR_HUMAN" || obs["humanReviewPending"] != true {
			return
		}
	default:
		return
	}
	nextstep.ReferenceReview(next, practice)
}

var referenceCursor = regexp.MustCompile("^[A-Za-z0-9_-]{1,256}$")

const referenceTypeLimit = 256

// The Gateway permits percent escapes only in absolute IRIs. Simple codes
// without a percent sign use the common character checks alone.
var encodedReferenceType = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:([^%<>"{}|\\^]|%[0-9A-Fa-f]{2})+$`)

func referenceType(s string) bool {
	if s == "" || utf8.RuneCountInString(s) > referenceTypeLimit || strings.IndexFunc(s, func(r rune) bool {
		return r == '*' || unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return false
	}
	return !strings.Contains(s, "%") || encodedReferenceType.MatchString(s)
}

// Compare the exact property names as well as their decoded values. Go's
// struct decoder alone accepts aliases differing only in case and nulls.
func referenceFields(raw []byte, keys ...string) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) != len(keys) {
		return false
	}
	for _, k := range keys {
		if obj[k] == nil || string(obj[k]) == "null" {
			return false
		}
	}
	return true
}

func validReferenceQuery(raw []byte, q relatedSearchInput) bool {
	keys := []string{"anchorObjectId", "anchorTypeCode", "relationIri", "direction", "targetTypeCodes", "limit"}
	if q.Continuation != "" {
		keys = append(keys, "continuation")
		if !referenceCursor.MatchString(q.Continuation) {
			return false
		}
	}
	if q.ApplicationSessionRef != "" {
		keys = append(keys, "applicationSessionRef")
		if utf8.RuneCountInString(q.ApplicationSessionRef) > 128 {
			return false
		}
	}
	u, err := url.Parse(q.RelationIRI)
	if !analysis.ValidEvidenceJSON(raw) || !referenceFields(raw, keys...) || !analysis.ReferenceUUID(q.AnchorObjectID) || !referenceType(q.AnchorTypeCode) || err != nil || !u.IsAbs() || utf8.RuneCountInString(q.RelationIRI) > 256 || strings.IndexFunc(q.RelationIRI, unicode.IsSpace) >= 0 || q.Direction != "INBOUND" && q.Direction != "OUTBOUND" || q.Limit < 1 || q.Limit > 200 || len(q.TargetTypeCodes) < 1 || len(q.TargetTypeCodes) > 10 {
		return false
	}
	for n, t := range q.TargetTypeCodes {
		if !referenceType(t) || slices.Contains(q.TargetTypeCodes[:n], t) {
			return false
		}
	}
	return true
}

// The THS proposal, preview and doubt list have no conversational payload.
// Remove entire private records even when nested in a practice reply.
func stripReferenceReview(value any) bool {
	removed := false
	switch obj := value.(type) {
	case map[string]any:
		// Drop the envelope too. Even the number of empty options, a
		// continuation or a digest can disclose an inaccessible list.
		contract, _ := obj["contract"].(string)
		if strings.HasPrefix(contract, "Reference") && contract != "ReferenceDefinitionV1" || obj["optionId"] != nil ||
			obj["ruleId"] != nil && (obj["question"] != nil || obj["groupId"] != nil || obj["options"] != nil) {
			clear(obj)
			return true
		}
		for key, child := range obj {
			switch strings.ToLower(key) {
			case "examples", "previewhash", "snapshothash", "samplevalues", "samples", "filename",
				"referencepreview", "referencedoubts", "referencequestions", "referenceoptions",
				"referencereviewpending", "referencereviewurl", "referencecandidates", "referencekeys":
				delete(obj, key)
				removed = true
			default:
				if stripReferenceReview(child) {
					removed = true
				}
			}
		}
	case []any:
		for _, child := range obj {
			if stripReferenceReview(child) {
				removed = true
			}
		}
	}
	return removed
}

// No previews, doubt rows or owner diagnostics cross this boundary.
func validReferencePage(args, raw []byte) bool {
	var q relatedSearchInput
	var page struct {
		Hits               []json.RawMessage
		Truncated, Partial bool
		NextCursor         string
		Plan               json.RawMessage
	}
	var plan struct {
		AnchorObjectID, AnchorType, RelationIRI, Direction, PhysicalStrategy string
		MaxResults                                                           int
		TargetTypes                                                          []string
	}
	if !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(args, &q) != nil || !validReferenceQuery(args, q) || json.Unmarshal(raw, &page) != nil || len(page.Hits) > q.Limit || page.Truncated && !page.Partial && len(page.Hits) != q.Limit {
		return false
	}
	keys := []string{"hits", "truncated", "partial", "plan"}
	if page.Partial || (page.Truncated && page.NextCursor != "") {
		keys = append(keys, "nextCursor")
		if !referenceCursor.MatchString(page.NextCursor) || page.NextCursor == q.Continuation {
			return false
		}
	}
	if !referenceFields(raw, keys...) || !referenceFields(page.Plan, "anchorObjectId", "anchorType", "relationIri", "direction", "targetTypes", "maxResults", "physicalStrategy") || json.Unmarshal(page.Plan, &plan) != nil ||
		plan.AnchorObjectID != q.AnchorObjectID || plan.AnchorType != q.AnchorTypeCode || plan.Direction != q.Direction || plan.RelationIRI != q.RelationIRI || plan.MaxResults != q.Limit || plan.PhysicalStrategy != "FIXED_RELATIONSHIP_JOIN" || len(plan.TargetTypes) != len(q.TargetTypeCodes) {
		return false
	}
	for _, t := range q.TargetTypeCodes {
		if !slices.Contains(plan.TargetTypes, t) {
			return false
		}
	}
	seen := map[string]bool{}
	for _, row := range page.Hits {
		var h struct{ RelationshipID, UrbanObjectID, CanonicalType string }
		if !referenceFields(row, "relationshipId", "urbanObjectId", "canonicalType") || json.Unmarshal(row, &h) != nil || !analysis.ReferenceUUID(h.RelationshipID) || !analysis.ReferenceUUID(h.UrbanObjectID) || seen[h.RelationshipID] || !slices.Contains(q.TargetTypeCodes, h.CanonicalType) {
			return false
		}
		seen[h.RelationshipID] = true
	}
	return true
}
