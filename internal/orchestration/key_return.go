package orchestration

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode"
)

const (
	keyRepeated   = "KEY_UNIQUENESS_OR_MINIMALITY"
	keyIncomplete = "KEY_INCOMPLETE"
	IdenticalRows = "IDENTICAL_ROWS"
)

// KeyReturn is a private projection. The frozen header and proposal must
// match it before anything can be shown or answered.
type KeyReturn struct {
	Copies    []CopyQuestion `json:"copies,omitempty"`
	Keys      []KeyCount     `json:"keys,omitempty"`
	Links     []LinkCount    `json:"links,omitempty"`
	Page      bool           `json:"page,omitempty"`
	Identical int64          `json:"identical,omitempty"`
	Groups    int64          `json:"groups,omitempty"`
	Rows      int64          `json:"rows,omitempty"`
}
type KeyCount struct {
	Key        string `json:"key"`
	Entered    int64  `json:"entered"`
	Rows       int64  `json:"rows"`
	Better     string `json:"better"`
	BetterRows int64  `json:"betterRows"`
	// Groups are the places in the saved plan that the question can be about.
	// The owner does not tell them.
	Groups []int `json:"groups,omitempty"`
}

// LinkCount counts the rows in which linked objects lack these columns. The
// owner puts together the whole keys of all the objects that a row lacks.
type LinkCount struct {
	Key  []string `json:"key"`
	Rows int64    `json:"rows"`
	// Elements name the linked objects of the saved plan that the question can
	// be about, by the way that reaches each one and its whole key. Through
	// tells the way when two questions have the same columns. Like Groups, they
	// are not from the owner.
	Elements []string `json:"elements,omitempty"`
	Through  string   `json:"through,omitempty"`
}

// Count is the number of questions to answer in chat, the keys first.
func (k KeyReturn) Count() int { return len(k.Keys) + len(k.Links) }

// Part keeps the questions at these places.
func (k KeyReturn) Part(places []int) KeyReturn {
	out := k
	out.Keys, out.Links = nil, nil
	for _, n := range places {
		if n < len(k.Keys) {
			out.Keys = append(out.Keys, k.Keys[n])
		} else {
			out.Links = append(out.Links, k.Links[n-len(k.Keys)])
		}
	}
	return out
}

// CopyQuestion retains only the fields needed to identify the page decision.
type CopyQuestion struct {
	Key                   []string
	Rows, Groups, Yes, No int64
}
type rowChoice struct {
	Effect  string
	Entered *int64
}
type rowQuestion struct {
	Confirmed        *bool
	Code, AnsweredIn string
	Key              []string
	Alternative      *string
	Rows, Groups     *int64
	Yes, No          rowChoice
}

func readKeyReturn(code string, body []byte) *KeyReturn {
	var reply struct{ RowOutcome json.RawMessage }
	if json.Unmarshal(body, &reply) != nil {
		return nil
	}
	counts, ok := ReadRowOutcome(reply.RowOutcome)
	var q struct {
		QuestionCount int
		Questions     []rowQuestion
	}
	if !ok || json.Unmarshal(reply.RowOutcome, &q) != nil || len(q.Questions) == 0 || len(q.Questions) > 8 {
		return nil
	}
	if q.QuestionCount > len(q.Questions) {
		return &KeyReturn{Page: true}
	}
	if q.QuestionCount != len(q.Questions) {
		return nil
	}
	var out KeyReturn
	validName := func(s string) bool {
		return len(s) > 0 && len(s) <= 1024 && !strings.Contains(s, "» e «") && !strings.ContainsFunc(s, unicode.IsControl)
	}
	for _, item := range q.Questions {
		if len(item.Key) == 0 || item.Rows == nil || *item.Rows <= 0 || *item.Rows > counts.Rows || item.Groups == nil || *item.Groups < 0 || *item.Groups > *item.Rows ||
			item.Yes.Entered == nil || item.No.Entered == nil {
			return nil
		}
		for _, name := range item.Key {
			if !validName(name) {
				return nil
			}
		}
		yes, no := *item.Yes.Entered, *item.No.Entered
		if yes < 0 || no < 0 || yes > counts.Rows || no > counts.Rows {
			return nil
		}
		switch item.Code {
		case keyRepeated:
			if item.AnsweredIn != "CHAT" || item.Yes.Effect != "SAME_PROPOSAL" || item.No.Effect != "ALTERNATIVE_KEY" || item.Alternative == nil || !validName(*item.Alternative) || yes >= no {
				return nil
			}
			out.Keys = append(out.Keys, KeyCount{Key: strings.Join(item.Key, "» e «"), Entered: yes, Rows: counts.Rows, Better: *item.Alternative, BetterRows: no})
		case keyIncomplete:
			if item.AnsweredIn != "CHAT" || item.Yes.Effect != "OPTIONAL_KEY" || item.No.Effect != "SAME_PROPOSAL" || item.Alternative != nil || *item.Groups != 0 || yes < no {
				return nil
			}
			out.Links, out.Rows = append(out.Links, LinkCount{Key: item.Key, Rows: *item.Rows}), counts.Rows
		case IdenticalRows:
			if item.AnsweredIn != "PAGE" || item.Yes.Effect != "ONE_ROW_PER_GROUP" || item.No.Effect != "ALL_HELD" || *item.Groups <= 0 || *item.Groups > *item.Rows/2 || yes < no {
				return nil
			}
			out.Page = true
			if item.Alternative != nil {
				return nil
			}
			out.Copies = append(out.Copies, CopyQuestion{item.Key, *item.Rows, *item.Groups, yes, no})
			out.Identical += *item.Rows
			out.Groups += *item.Groups
			out.Rows = counts.Rows
			if out.Identical > counts.Rows {
				return nil
			}
		default:
			return nil
		}
	}
	if out.Page || len(out.Keys) > 1 {
		out.Page, out.Rows = true, counts.Rows
		return &out
	}
	if code == keyRepeated && len(out.Keys) > 0 || code == keyIncomplete && len(out.Links) > 0 {
		return &out
	}
	return nil
}

// PendingCopies reports only a proved increment, never copies already counted.
func PendingCopies(body []byte) int64 {
	k := readKeyReturn(IdenticalRows, body)
	if k == nil || len(k.Copies) != 1 || len(k.Keys)+len(k.Links) != 0 {
		return 0
	}
	var reply struct {
		RowOutcome struct {
			Entered, Held int64
			Questions     []rowQuestion
		}
	}
	if json.Unmarshal(body, &reply) != nil || len(reply.RowOutcome.Questions) != 1 || reply.RowOutcome.Questions[0].Confirmed != nil {
		return 0
	}
	c := k.Copies[0]
	if c.No == reply.RowOutcome.Entered && c.Yes-c.No == c.Groups && c.Rows <= reply.RowOutcome.Held {
		return c.Groups
	}
	return 0
}

// CopiesConfirmed requires a complete answer to the same set of questions.
// Ordinary rows may have entered while all the copies are still undecided.
func (k KeyReturn) CopiesConfirmed(raw json.RawMessage) bool {
	var q struct {
		QuestionCount int
		Questions     []rowQuestion
	}
	if len(k.Copies) == 0 || json.Unmarshal(raw, &q) != nil || q.QuestionCount != len(q.Questions) || len(q.Questions) != len(k.Copies) {
		return false
	}
	pending := slices.Clone(k.Copies)
	for _, item := range q.Questions {
		if item.Code != IdenticalRows || item.AnsweredIn != "PAGE" || item.Confirmed == nil || !*item.Confirmed || item.Alternative != nil || item.Rows == nil || item.Groups == nil || item.Yes.Entered == nil || item.No.Entered == nil || item.Yes.Effect != "ONE_ROW_PER_GROUP" || item.No.Effect != "ALL_HELD" {
			return false
		}
		idx := slices.IndexFunc(pending, func(c CopyQuestion) bool {
			return slices.Equal(c.Key, item.Key) && c.Rows == *item.Rows && c.Groups == *item.Groups && c.Yes == *item.Yes.Entered && c.No == *item.No.Entered
		})
		if idx < 0 {
			return false
		}
		pending = slices.Delete(pending, idx, idx+1)
	}
	return true
}
