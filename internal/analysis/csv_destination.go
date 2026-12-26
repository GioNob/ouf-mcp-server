package analysis

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type CSVDestination struct {
	Mode               string `json:"mode"`
	SourceID           string `json:"sourceId,omitempty"`
	BasePracticeRef    string `json:"basePracticeRef,omitempty"`
	BasePublicationRef string `json:"basePublicationRef,omitempty"`
}

func csvSourceID(s string) bool { return strings.HasPrefix(s, "csv-") && CanonicalUUID(s[4:]) }
func CSVPublicationRef(s string) bool {
	return s != "" && utf8.RuneCountInString(s) <= 512 && !strings.ContainsFunc(s, unicode.IsSpace)
}

func (d CSVDestination) valid() bool {
	return d == (CSVDestination{Mode: "NEW"}) || d.Mode == "REPLACE" && csvSourceID(d.SourceID) && CanonicalUUID(d.BasePracticeRef) && CSVPublicationRef(d.BasePublicationRef)
}

type CSVList struct {
	Name        string         `json:"name"`
	Destination CSVDestination `json:"destination"`
}

// Only the display name may reach a question. Never use a selector or
// truncate two long names to the same prefix to distinguish alternatives.
var technicalName = regexp.MustCompile("(?i)[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|[0-9a-f]{64}|https?://")

func displayListName(item CSVList) bool {
	name := item.Name
	return strings.TrimSpace(name) != "" && utf8.RuneCountInString(name) <= 256 && !technicalName.MatchString(name) && !strings.ContainsFunc(name, func(r rune) bool { return unicode.IsControl(r) || unicode.In(r, unicode.Cf) }) && name != item.Destination.BasePublicationRef
}

func readCSVLists(raw []byte) ([]CSVList, error) {
	var entries []json.RawMessage
	if len(raw) > 65536 || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &entries) != nil || entries == nil {
		return nil, ErrProfile
	}
	out := make([]CSVList, 0, len(entries))
	seen := map[string]bool{}
	for _, entry := range entries {
		var item CSVList
		fields, ok := closedFields(entry, "name", "destination")
		if !ok || json.Unmarshal(entry, &item) != nil || !displayListName(item) || !item.Destination.valid() || item.Destination.Mode != "REPLACE" || seen[item.Destination.SourceID] {
			return nil, ErrProfile
		}
		if _, ok = closedFields(fields["destination"], "mode", "sourceId", "basePracticeRef", "basePublicationRef"); !ok {
			return nil, ErrProfile
		}
		seen[item.Destination.SourceID] = true
		out = append(out, item)
	}
	return out, nil
}

// Kept inside the profile until the frozen source has replaced the opening.
// Revision fences both late reads and answers to superseded questions.
type CSVSelection struct {
	State         string
	Revision      int64
	Typed         bool
	Changed       bool
	Hint          *CSVDestination `json:",omitempty"`
	Lists         []CSVList       `json:",omitempty"`
	Selected      *CSVDestination `json:",omitempty"`
	Answer        string          `json:",omitempty"`
	Code          string          `json:",omitempty"`
	Attempts      int
	Deadline, Due time.Time
}
type CSVOption struct {
	Name, Token string
	More        bool
}
type CSVQuestion struct {
	State   string
	Options []CSVOption
}

func (q *CSVQuestion) Error() string { return q.State }

type CSVVersionRefusal struct{ Code string }

func (e *CSVVersionRefusal) Error() string { return e.Code }

func (s *CSVSelection) offer(lists []CSVList) {
	s.Lists, s.State, s.Due = lists, "DESTINATION_REQUIRED", time.Time{}
	if s.Hint != nil {
		index := slices.IndexFunc(lists, func(v CSVList) bool { return v.Destination == *s.Hint })
		if index < 0 {
			s.Changed = true
		} else {
			lists[0], lists[index] = lists[index], lists[0]
		}
		s.Hint = nil
	}
	if len(lists) == 0 && !s.Changed {
		s.selectList(CSVDestination{Mode: "NEW"}, "")
	}
}
func (s *CSVSelection) selectList(d CSVDestination, answer string) {
	s.State, s.Selected, s.Answer, s.Lists = "DESTINATION_SELECTED", &d, answer, nil
}
func (s CSVSelection) token(id string, d CSVDestination) string {
	return Digest([]any{"csv-destination", id, s.Revision, d})
}
func (s *CSVSelection) choose(id, answer string) bool {
	if s.State != "DESTINATION_REQUIRED" || answer == "" {
		return false
	}
	for _, item := range s.Lists {
		if answer == s.token(id, item.Destination) {
			s.selectList(item.Destination, answer)
			return true
		}
	}
	d := CSVDestination{Mode: "NEW"}
	if answer != s.token(id, d) {
		return false
	}
	s.selectList(d, answer)
	return true
}

// next permits four alternatives. A page cursor is never a choice.
func (s CSVSelection) question(id, cursor string) *CSVQuestion {
	q := &CSVQuestion{State: "DESTINATION_REQUIRED"}
	if s.Changed {
		q.State = "BASE_CHANGED"
	}
	page := func(i int) string { return Digest([]any{"csv-page", id, s.Revision, i}) }
	first := 0
	if cursor != "" {
		for n := 2; n < len(s.Lists); n += 2 {
			if cursor == page(n) {
				first = n
				break
			}
		}
	}
	end := min(first+2, len(s.Lists))
	for _, item := range s.Lists[first:end] {
		q.Options = append(q.Options, CSVOption{Name: item.Name, Token: s.token(id, item.Destination)})
	}
	q.Options = append(q.Options, CSVOption{Token: s.token(id, CSVDestination{Mode: "NEW"})})
	if len(s.Lists) > 2 {
		q.Options = append(q.Options, CSVOption{Token: page(end % len(s.Lists)), More: true})
	}
	return q
}
func (s *CSVSelection) pause(now, due time.Time) {
	s.Due = maxTime(now.Add(batchBackoff(s.Attempts)), due)
	s.State = "WAITING"
	if attemptBudget(func() time.Time { return s.Due }, s.Attempts, s.Deadline).Action() != orchestration.Proceed {
		s.State, s.Code = "BLOCKED", "BUDGET_EXHAUSTED"
	}
}
