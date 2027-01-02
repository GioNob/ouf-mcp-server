package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/displaytime"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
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
	return d == (CSVDestination{Mode: "NEW"}) || d.Mode == "REPLACE" && fileprivacy.ValidReplacement(d.SourceID, d.BasePracticeRef, d.BasePublicationRef)
}

type CSVList struct {
	ReasonCode   string         `json:"reasonCode,omitempty"`
	Destination  CSVDestination `json:"destination"`
	VisibleSince string         `json:"visibleSince"`
}

func (l CSVList) since() time.Time {
	at, err := time.Parse(time.RFC3339, l.VisibleSince)
	if err != nil || at.UTC().Format("2006-01-02T15:04:05Z") != l.VisibleSince {
		return time.Time{}
	}
	return at.UTC()
}

func readCSVLists(raw []byte) ([]CSVList, error) {
	var entries []json.RawMessage
	if len(raw) > fileprivacy.DestinationLimit || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &entries) != nil || entries == nil {
		return nil, ErrProfile
	}
	out := make([]CSVList, 0, len(entries))
	seen := map[string]bool{}
	var invalid error
	for _, entry := range entries {
		var item CSVList
		if json.Unmarshal(entry, &item) != nil {
			invalid = ErrProfile
			continue
		}
		if item.ReasonCode == "CSV_BEFORE_VERSIONS" && item.Destination == (CSVDestination{}) {
			out = append(out, CSVList{ReasonCode: item.ReasonCode})
			continue
		}
		if item.ReasonCode != "" || item.since().IsZero() || item.Destination.Mode != "REPLACE" || !item.Destination.valid() {
			invalid = ErrProfile
			continue
		}
		if seen[item.Destination.SourceID] {
			return nil, ErrProfile
		}
		seen[item.Destination.SourceID] = true
		out = append(out, item)
	}
	return out, invalid
}

// Kept inside the profile until the frozen source has replaced the opening.
// Revision fences both late reads and answers to superseded questions.
type CSVSelection struct {
	State         string
	Revision      int64
	Typed         bool
	Changed       bool
	Asked         bool              `json:",omitempty"` // An earlier opening of this file left a choice to the person.
	Hint          *CSVDestination   `json:",omitempty"`
	LegacyLists   bool              `json:",omitempty"`
	Page          *CSVSelectionPage `json:",omitempty"`
	Lists         []CSVList         `json:",omitempty"`
	Selected      *CSVDestination   `json:",omitempty"`
	Answer        string            `json:",omitempty"`
	Code          string            `json:",omitempty"`
	Attempts      int
	Deadline, Due time.Time
}
type CSVOption struct {
	Number int
	Token  string
	More   bool
	Since  time.Time
}
type CSVQuestion struct {
	PageToken    string
	SelectionRef string
	LegacyLists  bool
	State        string
	Options      []CSVOption
}

func (q *CSVQuestion) Error() string { return q.State }

const (
	CSVOpeningOver    = "CSV_OPENING_OVER"
	CSVOpeningResumed = "CSV_OPENING_RESUMED"
	openingExhausted  = "BUDGET_EXHAUSTED"
)

// CSVVersionRefusal ends an opening. Restart is the command that opens the
// same file again, with a new proof of the person and its own mandate.
type CSVVersionRefusal struct{ Code, Restart string }

func (e *CSVVersionRefusal) Error() string { return e.Code }

func (s *CSVSelection) offer(lists []CSVList) {
	s.LegacyLists = false
	lists = slices.DeleteFunc(slices.Clone(lists), func(item CSVList) bool {
		if item.ReasonCode == "" {
			return false
		}
		s.LegacyLists = true
		return true
	})
	s.Lists, s.State, s.Due = lists, "DESTINATION_REQUIRED", time.Time{}
	if s.Hint != nil && s.Hint.Mode == "NEW" {
		s.Hint = nil // A hint cannot authorize creation.
	}
	if s.Hint != nil {
		index := slices.IndexFunc(lists, func(v CSVList) bool { return v.Destination == *s.Hint })
		if index < 0 {
			s.Changed = true
		} else {
			lists[0], lists[index] = lists[index], lists[0]
		}
		s.Hint = nil
	}
	if len(lists) == 0 && s.Asked {
		s.Changed = true // The list of that choice is gone.
	}
}

// Compare the actual labels, including local time during a clock change.
func (s CSVSelection) needsPage() bool {
	if s.LegacyLists {
		return true
	}
	zone, err := displaytime.DisplayZone()
	if err != nil {
		return true
	}
	seen := make(map[string]bool, len(s.Lists))
	for _, item := range s.Lists {
		label := item.since().In(zone).Format(displaytime.CSVMinute)
		if seen[label] {
			return true
		}
		seen[label] = true
	}
	return false
}

func (s CSVSelection) pageToken(id string, offset int) string {
	return Digest([]any{"csv-page", id, s.Revision, offset})
}

// WasAsked reports that the person was offered a list, or chose one. From then on
// only the person may turn an update into a new list.
func (s CSVSelection) WasAsked() bool {
	return s.Asked || s.Changed || s.Hint != nil || len(s.Lists) > 0 || s.Answer != "" || s.Selected != nil && s.Selected.Mode == "REPLACE"
}
func (s *CSVSelection) selectList(d CSVDestination, answer string) {
	s.Code = ""
	s.LegacyLists = false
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
	q := &CSVQuestion{State: "DESTINATION_REQUIRED", LegacyLists: s.LegacyLists}
	if s.Changed {
		q.State = "BASE_CHANGED"
	}
	if s.Code == orchestration.CSVVersionInvalid {
		q.State = s.Code
	}
	// Reserve one alternative for the protected page. Negative offsets
	// cannot alias a saved local cursor or a destination token.
	q.PageToken = s.pageToken(id, -1)
	size := 2
	if len(s.Lists) > 2 {
		size = 1
	}
	first := 0
	if cursor != "" {
		for n := size; n < len(s.Lists); n += size {
			if cursor == s.pageToken(id, n) {
				first = n
				break
			}
		}
	}
	end := min(first+size, len(s.Lists))
	for n, item := range s.Lists[first:end] {
		q.Options = append(q.Options, CSVOption{Number: first + n + 1, Token: s.token(id, item.Destination), Since: item.since()})
	}
	q.Options = append(q.Options, CSVOption{Token: s.token(id, CSVDestination{Mode: "NEW"})})
	if len(s.Lists) > 2 {
		q.Options = append(q.Options, CSVOption{Token: s.pageToken(id, end%len(s.Lists)), More: true})
	}
	return q
}
func (s *CSVSelection) pause(now, due time.Time) {
	s.Due = maxTime(now.Add(batchBackoff(s.Attempts)), due)
	s.State = "WAITING"
}
