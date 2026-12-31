package codelistv2

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
	"slices"
	"strings"
)

type PublicSummary struct {
	Contract  string `json:"contract"`
	Field     string `json:"field"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
	SchemeIRI string `json:"schemeIri,omitempty"`
}

func ParsePublic(raw []byte) (PublicSummary, bool) {
	var s PublicSummary
	var obj map[string]any
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &s) != nil || json.Unmarshal(raw, &obj) != nil || strings.TrimSpace(s.Field) == "" || !slices.Contains([]string{"ouf.codelist.summary.v1", Contract, ContractV3}, s.Contract) {
		return s, false
	}
	clean, _ := json.Marshal(s)
	var projected map[string]any
	json.Unmarshal(clean, &projected)
	if len(obj) != len(projected) {
		return s, false
	}
	for k, v := range projected {
		if obj[k] != v {
			return s, false
		}
	}
	if s.SchemeIRI != "" && (!strings.Contains(s.SchemeIRI, ":") || strings.ContainsAny(s.SchemeIRI, " \t\n\r")) {
		return s, false
	}
	if s.Reason != "" && !slices.Contains(strings.Fields("DIVERGENT_IRIS INSUFFICIENT_SUPPORT INCOMPATIBLE NO_MATCH AMBIGUOUS_SCHEME NO_EVIDENCE STALE LIMIT NO_COMPATIBLE_SCHEME UNVERIFIED ORIGINAL_LIMIT DISTINCT_LIMIT EVIDENCE_LIMIT PAGE_LIMIT DATE_NOT_RECOGNIZED CODELIST_COVERAGE CODELIST_ABSTENTION OTHER"), s.Reason) {
		return s, false
	}
	return s, slices.Contains([]string{"VERIFIED", "VERIFIED_PARTIAL", "UNVERIFIED", "ABSTAINED", "INCOMPATIBLE"}, s.Status)
}

// The presentation sentence is never used for control or persisted.
func PublicAbstention(raw []byte) (PublicSummary, bool) {
	var body struct {
		Code, State, WorkflowState, ReasonCode string
		AllowedActions                         []string
		Next                                   map[string]any
		CodelistSummaries                      []json.RawMessage
	}
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &body) != nil || body.Code != "CODELIST_ABSTAIN" || len(body.CodelistSummaries) != 1 {
		return PublicSummary{}, false
	}
	step := body.Next
	// The exchange's RETURNED continuation has no workflow action fields.
	// The receipt consumer also validates the resume selector and version.
	if body.WorkflowState != "ERROR" || body.ReasonCode != "OWNER_ERROR" || !slices.Equal(body.AllowedActions, []string{"NONE"}) {
		var fields map[string]json.RawMessage
		message, _ := step["userMessage"].(string)
		alternatives, ok := step["alternatives"].([]any)
		if body.State != "RETURNED" || !ok || len(alternatives) != 0 || len(step) != 6 || message == "" ||
			json.Unmarshal(raw, &fields) != nil || string(fields["terminal"]) != "false" {
			return PublicSummary{}, false
		}
		for _, k := range []string{"basisHash", "receiptRef"} {
			if v, present := fields[k]; present {
				var value string
				if json.Unmarshal(v, &value) != nil || value == "" {
					return PublicSummary{}, false
				}
				delete(fields, k)
			}
		}
		if len(fields) != 13 {
			return PublicSummary{}, false
		}
		for _, k := range []string{"onboardingVersionId", "practiceRef", "sourceId", "profileHash", "version", "revision", "challengeStatus", "resume", "code", "state", "next", "codelistSummaries"} {
			if fields[k] == nil || string(fields[k]) == "null" {
				return PublicSummary{}, false
			}
		}
	}
	if step != nil && (step["action"] != "BLOCKED" || step["actor"] != "AGENT" || step["reasonCode"] != body.Code || step["contract"] != "ouf.next-step.v1") {
		return PublicSummary{}, false
	}
	s, ok := ParsePublic(body.CodelistSummaries[0])
	return s, ok && (s.Status == "ABSTAINED" || s.Status == "UNVERIFIED" || s.Status == "INCOMPATIBLE")
}
