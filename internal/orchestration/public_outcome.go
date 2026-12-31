package orchestration

import (
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
	"slices"
	"strings"
)

type RowDecision struct {
	Status             string   `json:"status"`
	HasExcluded        bool     `json:"hasExcluded"`
	HasIdenticalCopies bool     `json:"hasIdenticalCopies"`
	HasMoreQuestions   bool     `json:"hasMoreQuestions"`
	Reasons            []string `json:"reasons"`
	KeyOrdinals        []int    `json:"keyOrdinals,omitzero"`
	// HeldRelations counts the links without a destination. Their rows are in.
	HeldRelations *int64        `json:"heldRelations,omitempty"`
	Questions     []RowQuestion `json:"questions"`
}

// LinksNotice tells the person what stays out although every row is in.
func (d RowDecision) LinksNotice() string {
	if d.HeldRelations == nil || *d.HeldRelations == 0 {
		return ""
	}
	if *d.HeldRelations == 1 {
		return "1 collegamento resta fuori perché la sua destinazione non si trova. La riga entra comunque: il motivo è nella scheda THS."
	}
	return fmt.Sprintf("%d collegamenti restano fuori perché la loro destinazione non si trova. Le righe entrano comunque: i motivi sono nella scheda THS.", *d.HeldRelations)
}

type RowQuestion struct {
	Code               string `json:"code"`
	AnsweredIn         string `json:"answeredIn"`
	Ordinals           []int  `json:"ordinals"`
	AlternativeOrdinal *int   `json:"alternativeOrdinal,omitempty"`
}
type LoadDecision struct {
	HasExcluded        bool  `json:"hasExcluded"`
	HasAnomalies       bool  `json:"hasAnomalies"`
	HasUnreadable      bool  `json:"hasUnreadable"`
	HasBlocks          bool  `json:"hasBlocks"`
	HasPending         *bool `json:"hasPending,omitempty"`
	AnomalyOrdinals    []int `json:"anomalyOrdinals,omitzero"`
	UnreadableOrdinals []int `json:"unreadableOrdinals,omitzero"`
	PendingOrdinals    []int `json:"pendingOrdinals,omitzero"`
}
type FailedRule struct {
	Code     string `json:"code"`
	Ordinals []int  `json:"ordinals"`
}

// Exact round trip rejects unlisted or mis-cased fields, missing booleans,
// null ordinals and invalid types at every depth.
func exactPublic(raw []byte, target any) bool {
	if !strictjson.Valid(raw) || json.Unmarshal(raw, target) != nil {
		return false
	}
	var obj any
	if json.Unmarshal(raw, &obj) != nil {
		return false
	}
	// Onboarding serializes an unknown pending flag as either null or absent.
	if _, load := target.(*LoadDecision); load {
		if fields, ok := obj.(map[string]any); ok && fields["hasPending"] == nil {
			delete(fields, "hasPending")
		}
	}
	expected, _ := json.Marshal(obj)
	data, _ := json.Marshal(target)
	var projection any
	if json.Unmarshal(data, &projection) != nil {
		return false
	}
	actual, _ := json.Marshal(projection)
	return string(actual) == string(expected)
}
func ordinalSet(list []int, n int) bool {
	last := -1
	for _, i := range list {
		if i <= last || i >= n {
			return false
		}
		last = i
	}
	return true
}

// A question follows the declared key order, unlike the sorted summary sets.
func questionOrdinals(list []int, n int) bool {
	if len(list) == 0 || len(list) > n {
		return false
	}
	seen := make(map[int]bool, len(list))
	for _, i := range list {
		if i < 0 || i >= n || seen[i] {
			return false
		}
		seen[i] = true
	}
	return true
}
func PublicRows(raw []byte, n int) *RowDecision {
	var d RowDecision
	if !exactPublic(raw, &d) || !slices.Contains([]string{"NONE", "PARTIAL", "ALL"}, d.Status) || d.Reasons == nil || d.Questions == nil || len(d.Questions) > 8 || !ordinalSet(d.KeyOrdinals, n) {
		return nil
	}
	if d.HeldRelations != nil && *d.HeldRelations < 0 {
		return nil
	}
	order := strings.Fields("COLUMN_COUNT HEADER_REPEATED NO_GROUP KEY_MISSING KEY_REPEATED NODE_KEY_MISSING")
	last := -1
	for _, s := range d.Reasons {
		p := slices.Index(order, s)
		if p <= last {
			return nil
		}
		last = p
	}
	for _, q := range d.Questions {
		if !questionOrdinals(q.Ordinals, n) {
			return nil
		}
		if q.Code == keyRepeated {
			if q.AnsweredIn != "CHAT" || q.AlternativeOrdinal == nil || *q.AlternativeOrdinal < 0 || *q.AlternativeOrdinal >= n {
				return nil
			}
		} else if q.AlternativeOrdinal != nil || !(q.Code == keyIncomplete && q.AnsweredIn == "CHAT" || q.Code == IdenticalRows && q.AnsweredIn == "THS") {
			return nil
		}
	}
	return &d
}
func PublicLoad(raw []byte, n int) *LoadDecision {
	var d LoadDecision
	if !exactPublic(raw, &d) || !ordinalSet(d.AnomalyOrdinals, n) || !ordinalSet(d.UnreadableOrdinals, n) || !ordinalSet(d.PendingOrdinals, n) || !d.HasAnomalies && len(d.AnomalyOrdinals) > 0 || !d.HasUnreadable && len(d.UnreadableOrdinals) > 0 || d.HasPending != nil && !*d.HasPending && len(d.PendingOrdinals) > 0 {
		return nil
	}
	return &d
}
func PublicRules(raw []byte, n int) []FailedRule {
	var rules []FailedRule
	if !exactPublic(raw, &rules) {
		return nil
	}
	codes := strings.Fields("CSV_MAPPING RECORD_CLASS SCHEMA_MAPPING GROUP_PARTITION READER_FORMAT TARGET_OWNER TARGET_VALUES_INVALID TERMINAL_RANGE KEY_COMPLETENESS_UNIQUENESS VALUE_COVERAGE INSTANCE_CARDINALITY GRAPH_RECONCILIATION RULE_FAILED")
	for _, rule := range rules {
		if !slices.Contains(codes, rule.Code) || rule.Ordinals == nil || !ordinalSet(rule.Ordinals, n) {
			return nil
		}
	}
	return rules
}

// CSVOutcomeFields projects only the versioned public outcome. The strict
// validators still see absent fields, nulls and type errors exactly as sent.
func CSVOutcomeFields(kind string, raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || !strictjson.Valid(raw) {
		return raw
	}
	var keys string
	switch kind {
	case "rowOutcome":
		keys = "status hasExcluded hasIdenticalCopies hasMoreQuestions reasons keyOrdinals heldRelations questions"
	case "loadOutcome":
		keys = "hasExcluded hasAnomalies hasUnreadable hasBlocks hasPending anomalyOrdinals unreadableOrdinals pendingOrdinals"
	case "rule":
		keys = "code ordinals"
	case "question":
		keys = "code answeredIn ordinals alternativeOrdinal"
	case "questions", "failedRules":
		var list []json.RawMessage
		if json.Unmarshal(raw, &list) != nil || list == nil {
			return raw
		}
		item := "question"
		if kind == "failedRules" {
			item = "rule"
		}
		for i, v := range list {
			list[i] = CSVOutcomeFields(item, v)
		}
		out, _ := json.Marshal(list)
		return out
	default:
		return raw
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return raw
	}
	if kind == "loadOutcome" && string(fields["hasPending"]) == "null" {
		delete(fields, "hasPending")
	}
	allowed := strings.Fields(keys)
	for k, v := range fields {
		if !slices.Contains(allowed, k) {
			delete(fields, k)
		} else if k == "questions" {
			fields[k] = CSVOutcomeFields(k, v)
		}
	}
	out, _ := json.Marshal(fields)
	return out
}
