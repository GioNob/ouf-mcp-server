package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Onboarding counts the rows that a key lets in. When another column would let
// more in, or a linked object lacks its code, it sends the proposal back and
// records nothing. It does so once per practice for each reason. The person
// answers, and only the answer sends a proposal again.
//
//	SENT_UNCERTAIN -422 with the counts-----> REFUSED, KeyReturn set
//	SENT_UNCERTAIN -422, key confirmed before> REFUSED, KeyAgain set
//	REFUSED, KeyAgain -the next reading-----> same proposal, new command key
//	REFUSED -any plan with the same keys----> REFUSED, the question again
//	REFUSED -the person confirms------------> same proposal, new command key
//	REFUSED -the person changes the key-----> corrected proposal
//	SENT_UNCERTAIN -the same reason again---> REFUSED, an ordinary correction
//
// The confirmation has one command key, derived from the refused command and
// the draft. A chat or a process that starts again finds the same key, so a
// second confirmation replays the first. KeyAsked follows the practice: a
// reason that comes back is no longer this question, and never a cycle.

// keyReturned keeps the question of a refused proposal, when it is one. The
// person who has already confirmed the key is not asked again.
func (r *CSVRevision) keyReturned(code string, body []byte, confirmed []string) {
	if r.State != CSVRefused || r.Reading == nil || !ValidEvidenceJSON(body) || slices.Contains(r.KeyAsked, code) {
		return
	}
	var card struct {
		Code      string
		KeyReturn *orchestration.KeyReturn
	}
	if json.Unmarshal(body, &card) != nil || card.Code != code || card.KeyReturn == nil {
		return
	}
	for _, k := range card.KeyReturn.Keys {
		if r.Reading.groupOf(k.Key) < 0 || k.Better == "" || k.Entered >= k.BetterRows || k.BetterRows > k.Rows {
			return
		}
	}
	r.KeyReturn = card.KeyReturn
	// The owner can ask both at once, under the code of the first.
	asked := slices.Clone(r.KeyAsked)
	for reason, told := range map[string]bool{"KEY_INCOMPLETE": card.KeyReturn.Missing > 0, "KEY_UNIQUENESS_OR_MINIMALITY": len(card.KeyReturn.Keys) > 0} {
		if told && !slices.Contains(asked, reason) {
			asked = append(asked, reason)
		}
	}
	slices.Sort(asked)
	r.KeyAsked = asked
	if len(card.KeyReturn.Keys) == 1 && len(confirmed) > 0 && slices.Equal(r.Reading.wholeKey(), confirmed) {
		if card.KeyReturn.Missing == 0 {
			// With no row at all the practice would close: the person sees it first.
			r.KeyAgain = card.KeyReturn.Keys[0].Entered > 0
		} else {
			card.KeyReturn.Keys = nil // Only the linked object is still to ask.
		}
	}
}

// sameAgain is the refused proposal with the command key of its confirmation.
func (r CSVRevision) sameAgain(analysis string, draft int64) CSVCommand {
	return CSVCommand{Action: "PROPOSE", AnalysisID: analysis, CommandKey: r.KeyAnswer(analysis, draft), ExpectedRevision: draft, Reading: *r.Reading}
}

// repeatRefused tells an error of the plan from a wait or a lost race.
func repeatRefused(err error) bool {
	var key *CSVKeyPropertyError
	if errors.As(err, &key) {
		return true
	}
	for _, plan := range []error{ErrInvalid, ErrProfile, ErrCSVShape, ErrCSVVocabulary, ErrLocalKeyInvalid, ErrRecordPropertyRequired, ErrCSVProposalUnchanged} {
		if errors.Is(err, plan) {
			return true
		}
	}
	return false
}

// asksToRepeat reports a refusal whose answer can be the same proposal.
func (r CSVRevision) asksToRepeat() bool {
	return r.KeyReturn != nil || r.State == CSVRefused && slices.Equal(r.Reasons, []string{CSVUnexplained})
}

// keys lists the keys of the groups that enter, in the order of the plan.
func (r CSVReading) keys() [][]string {
	if len(r.Groups) == 0 {
		return [][]string{r.Key}
	}
	out := make([][]string, len(r.Groups))
	for n, g := range r.Groups {
		if g.Action != "EXCLUDE" {
			out[n] = g.Key
		}
	}
	return out
}

// groupOf finds the group whose key Onboarding has named.
func (r CSVReading) groupOf(named string) int {
	return slices.IndexFunc(r.keys(), func(key []string) bool { return len(key) > 0 && strings.Join(key, "» e «") == named })
}

// KeyAnswer is the command of the person who confirms the keys as they are.
func (r CSVRevision) KeyAnswer(analysis string, draft int64) string {
	return csvAnswerKey([]any{"CSV_KEY_RETURN", analysis, r.CommandKey, draft})
}

// keyUnanswered reports a proposal that repeats what the owner sent back
// without the answer of the person. Changing what the question names is one.
func (r CSVRevision) keyUnanswered(cmd CSVCommand) bool {
	k := r.KeyReturn
	if k == nil || r.State != CSVRefused || r.Reading == nil || cmd.CommandKey == r.KeyAnswer(cmd.AnalysisID, cmd.ExpectedRevision) {
		return false
	}
	same := func(a, b any) bool { return Digest(a) == Digest(b) }
	return (len(k.Keys) == 0 || same(cmd.Reading.keys(), r.Reading.keys())) &&
		(k.Missing == 0 || same(linkedNodes(cmd.Reading.Nodes), linkedNodes(r.Reading.Nodes)))
}

func linkedNodes(raw json.RawMessage) []csvObject {
	var nodes []csvObject
	_ = json.Unmarshal(raw, &nodes)
	return nodes
}

// CSVKeyOffer holds the plans that answer the question, on the current draft.
// A plan that cannot be built is absent, and the agent has to write it.
type CSVKeyOffer struct {
	Revision int64
	Other    *CSVReading // With the columns that let more rows in.
	Optional *CSVReading // With the only linked object as optional.
}

func (r CSVRevision) keyOffer(d TableDraft, items []TableReviewItem) *CSVKeyOffer {
	k := r.KeyReturn
	if !r.asksToRepeat() || r.State != CSVRefused || r.Reading == nil || d.Phase != "DRAFT" || d.AdoptionPending {
		return nil
	}
	out := &CSVKeyOffer{Revision: d.Revision}
	if k == nil {
		return out
	}
	usable := func(plan CSVReading) *CSVReading {
		if _, err := buildCSV(d, items, plan, &r, true); err != nil {
			return nil
		}
		return &plan
	}
	if len(k.Keys) > 0 {
		plan := *r.Reading
		plan.Groups = slices.Clone(plan.Groups)
		for _, count := range k.Keys {
			if n := r.Reading.groupOf(count.Key); len(plan.Groups) == 0 {
				plan.Key = []string{count.Better}
			} else {
				plan.Groups[n].Key = []string{count.Better}
			}
		}
		out.Other = usable(plan)
	}
	if k.Missing > 0 {
		out.Optional = r.Reading.optionalNode()
		if out.Optional != nil {
			out.Optional = usable(*out.Optional)
		}
	}
	return out
}

// optionalNode lets the only required linked object be absent. With more than
// one, the owner does not say which: the person does.
func (r CSVReading) optionalNode() *CSVReading {
	nodes := linkedNodes(r.Nodes)
	var only csvObject
	for _, node := range nodes {
		path, _ := node["path"].([]any)
		for _, raw := range path {
			step, _ := raw.(map[string]any)
			if key, _ := step["key"].([]any); len(key) == 0 || step["optionalKey"] == true {
				continue
			}
			if only != nil {
				return nil
			}
			only = step
		}
	}
	if only == nil {
		return nil
	}
	only["optionalKey"] = true
	r.Nodes, _ = json.Marshal(nodes)
	return &r
}
