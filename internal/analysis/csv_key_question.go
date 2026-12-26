package analysis

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The owner can send back several questions at once, and more with the next
// proposal. Its code only tells the kind of a question. The question itself is
// about some rows, their key and a better column, or about the linked objects
// that have a key. Its identity is made of that and nothing else:
//
//   - the same question never comes back, whatever the words of the plan;
//   - another group, key, column or linked object is another question;
//   - a plan answers a question when it changes what the question is about.
//
// A person who changes one thing and keeps the others has answered too. The
// plan cannot tell that from a question left open, so the command key does:
// the keys of KeyChoice are for a person who has answered everything.

// CSVKeyChoices names the plans that can answer all the questions.
var CSVKeyChoices = []string{"KEYS", "LINKS", "ALL", "MIXED"}

// KeyChoice is the command of a person who has answered every question, with a
// plan that can keep some of the things they are about.
func (r CSVRevision) KeyChoice(analysis string, draft int64, choice string) string {
	return csvAnswerKey([]any{"CSV_KEY_CHOICE", analysis, r.CommandKey, draft, choice})
}

func (r CSVRevision) keyChosen(cmd CSVCommand) bool {
	return r.KeyReturn != nil && slices.ContainsFunc(CSVKeyChoices, func(choice string) bool {
		return cmd.CommandKey == r.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, choice)
	})
}

// rowGroup is what decides which rows belong to a group and what tells them
// apart. The name of the group, its reason and any order are only words.
type rowGroup struct {
	Action string
	When   []string
	Key    []string
}

func (g CSVGroup) rows() rowGroup {
	out := rowGroup{Action: g.Action}
	for _, c := range g.When {
		in := slices.Clone(c.In)
		slices.Sort(in)
		out.When = append(out.When, Digest([]any{c.Field, slices.Compact(in)}))
	}
	slices.Sort(out.When)
	if g.Action != "EXCLUDE" {
		out.Key = slices.Sorted(slices.Values(g.Key))
	}
	return out
}

// rowGroups lists the groups in the order of the plan. A plan without groups
// has one, with every row.
func (r CSVReading) rowGroups() []rowGroup {
	if len(r.Groups) == 0 {
		return []rowGroup{CSVGroup{Action: "INCLUDE", Key: r.Key}.rows()}
	}
	out := make([]rowGroup, len(r.Groups))
	for n, g := range r.Groups {
		out[n] = g.rows()
	}
	return out
}

func sortedDigest[T any](list []T) string {
	all := make([]string, len(list))
	for n, v := range list {
		all[n] = Digest(v)
	}
	slices.Sort(all)
	return Digest(all)
}

// regrouped reports a plan that takes or identifies the rows in another way.
func (r CSVReading) regrouped(plan CSVReading) bool {
	return sortedDigest(plan.rowGroups()) != sortedDigest(r.rowGroups())
}

// place finds the groups that each question can be about. The owner names the
// key and not the group. It asks in the order of the plan, so as many
// questions as groups with that key are one for each. Otherwise only the
// person knows which group it is.
func (r CSVReading) place(questions []orchestration.KeyCount) {
	groups, asked := map[string][]int{}, map[string]int{}
	for n, key := range r.keys() {
		if len(key) > 0 {
			name := strings.Join(key, "» e «")
			groups[name] = append(groups[name], n)
		}
	}
	for _, q := range questions {
		asked[q.Key]++
	}
	seen := map[string]int{}
	for n := range questions {
		q := &questions[n]
		q.Groups = groups[q.Key]
		if len(q.Groups) == asked[q.Key] {
			q.Groups = []int{q.Groups[seen[q.Key]]}
			seen[q.Key]++
		}
	}
}

// keyQuestionID identifies a question placed on the groups of the plan.
func (r CSVReading) keyQuestionID(q orchestration.KeyCount) string {
	groups := r.rowGroups()
	var about []rowGroup
	for _, n := range q.Groups {
		about = append(about, groups[n])
	}
	for n := range groups {
		groups[n].Key = nil
	}
	return Digest([]any{"KEY", sortedDigest(groups), sortedDigest(about), q.Better})
}

// keyChanged tells whether the plan gives another key to the rows of the
// question. With more than one possible group, one of them is enough.
func (r CSVReading) keyChanged(q orchestration.KeyCount, plan CSVReading) bool {
	groups := r.rowGroups()
	var kept []string
	for _, g := range plan.rowGroups() {
		kept = append(kept, Digest(g))
	}
	return slices.ContainsFunc(q.Groups, func(n int) bool {
		return n >= len(groups) || !slices.Contains(kept, Digest(groups[n]))
	})
}

// requiredLinks finds the linked objects that must have one of these columns.
// When none has them, the question is about every one that must have a key.
func requiredLinks(nodes []csvObject, key []string) []csvObject {
	var all, named []csvObject
	for _, node := range nodes {
		path, _ := node["path"].([]any)
		for _, raw := range path {
			step, _ := raw.(map[string]any)
			names, _ := step["key"].([]any)
			if len(names) == 0 || step["optionalKey"] == true {
				continue
			}
			all = append(all, step)
			if slices.ContainsFunc(names, func(name any) bool {
				s, _ := name.(string)
				return slices.Contains(key, s)
			}) {
				named = append(named, step)
			}
		}
	}
	if len(named) == 0 {
		return all
	}
	return named
}

// linkState is what a question about linked objects is about: those that need
// one of its columns.
func (r CSVReading) linkState(key []string) string {
	var about [][]any
	for _, step := range requiredLinks(linkedNodes(r.Nodes), key) {
		var names []string
		for _, name := range step["key"].([]any) {
			text, _ := name.(string)
			names = append(names, text)
		}
		slices.Sort(names)
		about = append(about, []any{step["propertyIri"], step["direction"], step["classIri"], names})
	}
	return sortedDigest(about)
}

func (r CSVReading) linkQuestionID(q orchestration.LinkCount) string {
	return Digest([]any{"LINK", slices.Sorted(slices.Values(q.Key)), r.linkState(q.Key)})
}

// newQuestions drops the questions that the practice has already asked, and
// adds the others to its list.
func (r *CSVRevision) newQuestions(k *orchestration.KeyReturn) {
	r.Reading.place(k.Keys)
	asked := slices.Clone(r.KeyAsked)
	known := func(id string) bool {
		if slices.Contains(r.KeyAsked, id) {
			return true
		}
		asked = append(asked, id)
		return false
	}
	k.Keys = slices.DeleteFunc(k.Keys, func(q orchestration.KeyCount) bool { return known(r.Reading.keyQuestionID(q)) })
	k.Links = slices.DeleteFunc(k.Links, func(q orchestration.LinkCount) bool { return known(r.Reading.linkQuestionID(q)) })
	slices.Sort(asked)
	r.KeyAsked = slices.Compact(asked)
}

// keyUnanswered reports a proposal that repeats what the owner sent back
// without the answer of the person to each question.
func (r CSVRevision) keyUnanswered(cmd CSVCommand) bool {
	k := r.KeyReturn
	if r.State != CSVRefused || r.Reading == nil {
		return false
	}
	if slices.Equal(r.Reasons, []string{orchestration.IdenticalRows}) {
		// The page answers for this plan. With no usable page, a new command
		// key alone is not a correction either.
		return !r.Reading.regrouped(cmd.Reading)
	}
	if k == nil || cmd.CommandKey == r.KeyAnswer(cmd.AnalysisID, cmd.ExpectedRevision) || r.keyChosen(cmd) {
		return false
	}
	return slices.ContainsFunc(k.Keys, func(q orchestration.KeyCount) bool { return !r.Reading.keyChanged(q, cmd.Reading) }) ||
		slices.ContainsFunc(k.Links, func(q orchestration.LinkCount) bool {
			return r.Reading.linkState(q.Key) == cmd.Reading.linkState(q.Key)
		})
}

// otherKeys gives each key of the question the column that lets more rows in.
// A key of several groups is left to the person.
func (r CSVRevision) otherKeys() *CSVReading {
	plan := *r.Reading
	plan.Groups = slices.Clone(plan.Groups)
	for _, q := range r.KeyReturn.Keys {
		if len(q.Groups) != 1 {
			return nil
		}
		if len(plan.Groups) == 0 {
			plan.Key = []string{q.Better}
		} else {
			plan.Groups[q.Groups[0]].Key = []string{q.Better}
		}
	}
	return &plan
}

// optionalLinks lets the linked objects of the questions be absent. When the
// columns of a question belong to more than one, the person says which.
func (r CSVReading) optionalLinks(questions []orchestration.LinkCount) *CSVReading {
	nodes := linkedNodes(r.Nodes)
	var steps []csvObject
	for _, q := range questions {
		found := requiredLinks(nodes, q.Key)
		if len(found) != 1 {
			return nil
		}
		steps = append(steps, found[0])
	}
	for _, step := range steps {
		step["optionalKey"] = true
	}
	r.Nodes, _ = json.Marshal(nodes)
	return &r
}
