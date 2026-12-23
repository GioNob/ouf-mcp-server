// Package codelistv2 validates the aggregate shared by admission and analysis.
package codelistv2

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

const Proposal = "ouf.codelist.proposal.v2"
const Contract = "ouf.codelist.summary.v2"

type Counts struct {
	Total       int64 `json:"total"`
	Matched     int64 `json:"matched"`
	Unmatched   int64 `json:"unmatched"`
	Missing     int64 `json:"missing"`
	Ambiguous   int64 `json:"ambiguous"`
	Conflicting int64 `json:"conflicting"`
	OutOfPeriod int64 `json:"outOfPeriod"`
}

type Summary struct {
	Contract    string `json:"contract"`
	Field       string `json:"field"`
	Status      string `json:"status"`
	Reason      string `json:"reason,omitempty"`
	Distinct    Counts `json:"distinct"`
	Rows        Counts `json:"rows"`
	Route       string `json:"route"`
	Meaning     string `json:"meaning"`
	Explanation string `json:"explanation"`
}

func counts(raw json.RawMessage, c Counts) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) != 7 {
		return false
	}
	for _, key := range []string{"total", "matched", "unmatched", "missing", "ambiguous", "conflicting", "outOfPeriod"} {
		var n int64
		if string(obj[key]) == "null" || json.Unmarshal(obj[key], &n) != nil || n < 0 || n >= 1<<53 {
			return false
		}
	}
	return c.Total == c.Matched+c.Unmatched+c.Missing && c.Ambiguous+c.Conflicting+c.OutOfPeriod <= c.Unmatched
}

func (c Counts) categories() []int64 {
	return []int64{c.Matched, c.Missing, c.Ambiguous, c.Conflicting, c.OutOfPeriod, c.Unmatched - c.Ambiguous - c.Conflicting - c.OutOfPeriod}
}

var reasonCode = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,63}$")

// Parse accepts only the transport summary. Never persist free text from
// the owner, even in a negative replay receipt.
func Parse(raw []byte) (Summary, bool) {
	var s Summary
	var obj map[string]json.RawMessage
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &obj) != nil || json.Unmarshal(raw, &s) != nil || s.Contract != Contract ||
		strings.TrimSpace(s.Field) == "" || utf8.RuneCountInString(s.Field) > 256 ||
		!counts(obj["distinct"], s.Distinct) || !counts(obj["rows"], s.Rows) || s.Distinct.Total > 100000 {
		return Summary{}, false
	}
	if s.Meaning == "" || s.Route == "" || s.Explanation == "" || utf8.RuneCountInString(s.Meaning) > 256 || utf8.RuneCountInString(s.Route) > 256 || utf8.RuneCountInString(s.Explanation) > 512 {
		return Summary{}, false
	}
	for _, key := range []string{"contract", "status", "field", "route", "meaning", "explanation"} {
		if len(obj[key]) == 0 || obj[key][0] != '"' {
			return Summary{}, false
		}
	}
	rows := s.Rows.categories()
	for i, n := range s.Distinct.categories() {
		if n > rows[i] || (n == 0) != (rows[i] == 0) {
			return Summary{}, false
		}
	}
	switch s.Status {
	case "VERIFIED", "VERIFIED_PARTIAL":
		if len(obj) != 8 || s.Rows.Matched == 0 || (s.Status == "VERIFIED") != (s.Rows.Unmatched == 0) || s.Route == "" {
			return Summary{}, false
		}
	case "ABSTAINED", "UNVERIFIED":
		if len(obj) != 9 || !reasonCode.MatchString(s.Reason) || obj["reason"] == nil {
			return Summary{}, false
		}
		switch s.Reason {
		case "DIVERGENT_IRIS", "INSUFFICIENT_SUPPORT", "INCOMPATIBLE", "NO_MATCH", "AMBIGUOUS_SCHEME", "NO_EVIDENCE", "STALE", "LIMIT", "NO_COMPATIBLE_SCHEME", "UNVERIFIED":
		default:
			s.Reason = "OTHER"
		}
	default:
		return Summary{}, false
	}
	switch s.Route {
	case "LABEL", "etichetta", "nome", "per nome":
		s.Route = "LABEL"
	case "NOTATION", "codice principale", "codice", "per codice":
		s.Route = "NOTATION"
	case "IDENTIFIER", "identificativo del tipo previsto", "identificativo":
		s.Route = "IDENTIFIER"
	default:
		s.Route = "OTHER"
	}
	s.Meaning, s.Explanation = "Collegamento al vocabolario", "Esito aggregato."
	return s, true
}
