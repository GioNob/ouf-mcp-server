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

const ContractV3 = "ouf.codelist.summary.v3"

type CountsV3 struct {
	Total    int64 `json:"total"`
	Positive int64 `json:"positive"`
	Negative int64 `json:"negative"`
	Doubt    int64 `json:"doubt"`
	Missing  int64 `json:"missing"`
}

type Summary = Aggregate[Counts]
type SummaryV3 = Aggregate[CountsV3]

type Aggregate[C any] struct {
	Contract    string `json:"contract"`
	Field       string `json:"field"`
	Status      string `json:"status"`
	Reason      string `json:"reason,omitempty"`
	Distinct    C      `json:"distinct"`
	Rows        C      `json:"rows"`
	Route       string `json:"route"`
	Meaning     string `json:"meaning"`
	Explanation string `json:"explanation"`
}

func (c Counts) valid(raw json.RawMessage) bool {
	return validCounts(raw, "total", "matched", "unmatched", "missing", "ambiguous", "conflicting", "outOfPeriod") && c.Total == c.Matched+c.Unmatched+c.Missing && c.Ambiguous+c.Conflicting+c.OutOfPeriod <= c.Unmatched
}

func (c CountsV3) valid(raw json.RawMessage) bool {
	return validCounts(raw, "total", "positive", "negative", "doubt", "missing") && c.Total == c.Positive+c.Negative+c.Doubt+c.Missing
}

func (c CountsV3) categories() []int64 { return []int64{c.Positive, c.Negative, c.Doubt, c.Missing} }

func validCounts(raw json.RawMessage, keys ...string) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) != len(keys) {
		return false
	}
	for _, key := range keys {
		var n int64
		if string(obj[key]) == "null" || json.Unmarshal(obj[key], &n) != nil || n < 0 || n >= 1<<53 {
			return false
		}
	}
	return true
}

func (c Counts) categories() []int64 {
	return []int64{c.Matched, c.Missing, c.Ambiguous, c.Conflicting, c.OutOfPeriod, c.Unmatched - c.Ambiguous - c.Conflicting - c.OutOfPeriod}
}

var reasonCode = regexp.MustCompile("^[A-Z][A-Z0-9_]{0,63}$")

// Parse accepts only the transport summary. Never persist free text from
// the owner, even in a negative replay receipt.
func Parse(raw []byte) (Summary, bool) {
	return parse[Counts](raw, Contract)
}

func ParseV3(raw []byte) (SummaryV3, bool) { return parse[CountsV3](raw, ContractV3) }

func parse[C interface {
	valid(json.RawMessage) bool
	categories() []int64
	coverage() (int64, int64, int64)
}](raw []byte, contract string) (Aggregate[C], bool) {
	var s Aggregate[C]
	var obj map[string]json.RawMessage
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &obj) != nil || json.Unmarshal(raw, &s) != nil || s.Contract != contract ||
		strings.TrimSpace(s.Field) == "" || utf8.RuneCountInString(s.Field) > 256 ||
		!s.Distinct.valid(obj["distinct"]) || !s.Rows.valid(obj["rows"]) {
		return Aggregate[C]{}, false
	}
	if s.Meaning == "" || s.Route == "" || s.Explanation == "" || utf8.RuneCountInString(s.Meaning) > 256 || utf8.RuneCountInString(s.Route) > 256 || utf8.RuneCountInString(s.Explanation) > 512 {
		return Aggregate[C]{}, false
	}
	for _, key := range []string{"contract", "status", "field", "route", "meaning", "explanation"} {
		if len(obj[key]) == 0 || obj[key][0] != '"' {
			return Aggregate[C]{}, false
		}
	}
	total, _, _ := s.Distinct.coverage()
	if total > 100000 {
		return Aggregate[C]{}, false
	}
	rows := s.Rows.categories()
	for i, n := range s.Distinct.categories() {
		if n > rows[i] || (n == 0) != (rows[i] == 0) {
			return Aggregate[C]{}, false
		}
	}
	switch s.Status {
	case "VERIFIED", "VERIFIED_PARTIAL":
		_, positive, other := s.Rows.coverage()
		if len(obj) != 8 || positive == 0 || (s.Status == "VERIFIED") != (other == 0) || s.Route == "" {
			return Aggregate[C]{}, false
		}
	case "ABSTAINED", "UNVERIFIED":
		if len(obj) != 9 || !reasonCode.MatchString(s.Reason) || obj["reason"] == nil {
			return Aggregate[C]{}, false
		}
		switch s.Reason {
		case "DIVERGENT_IRIS", "INSUFFICIENT_SUPPORT", "INCOMPATIBLE", "NO_MATCH", "AMBIGUOUS_SCHEME", "NO_EVIDENCE", "STALE", "LIMIT", "NO_COMPATIBLE_SCHEME", "UNVERIFIED",
			"ORIGINAL_LIMIT", "DISTINCT_LIMIT", "EVIDENCE_LIMIT", "PAGE_LIMIT", "DATE_NOT_RECOGNIZED", "CODELIST_COVERAGE", "CODELIST_ABSTENTION":
		default:
			s.Reason = "OTHER"
		}
	default:
		return Aggregate[C]{}, false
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

func (c Counts) coverage() (int64, int64, int64)   { return c.Total, c.Matched, c.Unmatched }
func (c CountsV3) coverage() (int64, int64, int64) { return c.Total, c.Positive, c.Negative + c.Doubt }
