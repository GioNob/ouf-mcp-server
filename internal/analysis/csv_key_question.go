package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// The owner can send back several questions at once, and more with the next
// proposal. Its code only tells the kind of a question. The question itself is
// about some rows, their key and a better column, or about a linked object:
// its whole key and the way that reaches it. Its identity is made of that and
// nothing else:
//
//   - the same question never comes back, whatever the words of the plan;
//   - another group, key, column or linked object is another question;
//   - a plan answers a question when it changes what the question is about, and
//     one change answers one question.
//
// A person who changes one thing and keeps the others has answered too. The
// plan cannot tell that from a question left open, so the command key does.
// Only what the person has seen can be answered:
//
//	every question in one message -KeyAnswer, KeyChoice-> all answered
//	questions from..to in it ------PageAnswer-----------> the page after it, or
//	                                                      all answered
//	any other command, with a question still open-------> the first page
//
// The answers of the earlier pages are in the plan and in the key of the page.
// Nothing is saved between two pages: a plan that has lost one of them has
// another key, and starts again from the first page.

// CSVKeyChoices names the plans that can answer all the questions.
var CSVKeyChoices = []string{"KEYS", "LINKS", "ALL", "MIXED"}

// KeyChoice is the command of a person who has answered every question, with a
// plan that can keep some of the things they are about.
func (r CSVRevision) KeyChoice(analysis string, draft int64, choice string) string {
	return csvAnswerKey([]any{"CSV_KEY_CHOICE", analysis, r.CommandKey, draft, choice})
}

// csvPageChoices are the answers to one page: everything as it is, or not.
var csvPageChoices = []string{"SAME", "MIXED"}

// PageAnswer is the command of a person who has answered the questions from
// one place to another. It holds what the plan says about those before.
func (r CSVRevision) PageAnswer(analysis string, draft int64, choice string, from, to int, plan CSVReading) string {
	changed := r.changedIn(plan)
	omitted := changed
	if r.KeyOffer != nil {
		// Use precisely the selection that the message renderer used.
		omitted = r.KeyOffer.Answered
	}
	var skipped byte
	for n := from; n < to && n < len(omitted); n++ {
		if omitted[n] {
			skipped |= 1 << n
		}
	}
	return pageCommand(analysis, r.CommandKey, draft, choice, from, to, r.answersIn(plan, changed[:from]), skipped)
}

// The owner sends at most eight questions. Carry the omissions in one
// non-version byte of the UUID and bind them into the digest as well.
// New changes to displayed questions must not alter the original mask.
func pageCommand(analysis, refused string, draft int64, choice string, from, to int, previous []any, skipped byte) string {
	id := uuid.MustParse(csvAnswerKey([]any{"CSV_KEY_PAGE_V2", analysis, refused, draft, choice, from, to, previous, skipped}))
	id[0] = skipped
	return id.String()
}

// pageEnd finds the end of the page that the command answers.
func (r CSVRevision) pageEnd(cmd CSVCommand) (int, bool) {
	if r.KeyReturn == nil || r.Reading == nil {
		return 0, false
	}
	id, err := uuid.Parse(cmd.CommandKey)
	if err != nil || r.KeyReturn.Count() > 8 {
		return 0, false
	}
	skipped := id[0]
	changed := r.changedIn(cmd.Reading)
	answers := r.answersIn(cmd.Reading, changed)
	for to := r.KeyReturn.Count(); to > 0; to-- {
		for from := range to {
			for _, choice := range csvPageChoices {
				if cmd.CommandKey == pageCommand(cmd.AnalysisID, r.CommandKey, cmd.ExpectedRevision, choice, from, to, answers[:from], skipped) {
					for n := from; n < to; n++ {
						if skipped&(1<<n) != 0 && !changed[n] {
							return n, true
						}
					}
					return to, true
				}
			}
		}
	}
	return 0, false
}

// keyChosen reports a command of a person who has answered everything.
func (r CSVRevision) keyChosen(cmd CSVCommand) bool {
	if r.KeyReturn == nil || r.Reading == nil {
		return false
	}
	if slices.ContainsFunc(CSVKeyChoices, func(choice string) bool {
		return cmd.CommandKey == r.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, choice)
	}) {
		return true
	}
	end, ok := r.pageEnd(cmd)
	return ok && !slices.Contains(r.changedIn(cmd.Reading)[end:], false)
}

// rowGroup is what decides which rows belong to a group and what tells them
// apart. The name of the group, its reason and any order are only words.
type rowGroup struct {
	Action string
	When   []string
	Key    []string
	empty  bool // No row can meet its conditions.
}

func (g CSVGroup) rows() rowGroup {
	out := rowGroup{Action: g.Action}
	// All the conditions hold together: those on one column are one, with the
	// values that they share.
	columns := map[string][]string{}
	for _, c := range g.When {
		in := append([]string{}, slices.Compact(slices.Sorted(slices.Values(c.In)))...)
		if before, ok := columns[c.Field]; ok {
			in = slices.DeleteFunc(in, func(v string) bool { return !slices.Contains(before, v) })
		}
		columns[c.Field] = in
	}
	for name, in := range columns {
		out.When = append(out.When, Digest([]any{name, in}))
		out.empty = out.empty || len(in) == 0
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
	rows := func(r CSVReading) string {
		return sortedDigest(slices.DeleteFunc(r.rowGroups(), func(g rowGroup) bool { return g.empty }))
	}
	return rows(plan) != rows(r)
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

// changedGroups lists the groups of the question whose rows have another key
// in the plan.
func (r CSVReading) changedGroups(q orchestration.KeyCount, plan CSVReading) (out []string) {
	groups := r.rowGroups()
	var kept []string
	for _, g := range plan.rowGroups() {
		kept = append(kept, Digest(g))
	}
	for _, n := range q.Groups {
		if n >= len(groups) || !slices.Contains(kept, Digest(groups[n])) {
			out = append(out, fmt.Sprint("group ", n))
		}
	}
	return out
}

// linkedElement is a linked object that must have a key. Nodes that pass
// through the same object share it, and so do their steps.
type linkedElement struct {
	id    string
	key   []string // In order: the whole key, never one of its columns.
	way   []string // The names of the properties, from the row.
	steps []csvObject
}

// requiredElements lists them in the order of the plan.
func requiredElements(nodes []csvObject) []linkedElement {
	byID := map[any]csvObject{}
	for _, node := range nodes {
		byID[node["id"]] = node
	}
	steps := func(node csvObject) []any { list, _ := node["path"].([]any); return list }
	hop := func(step csvObject) any { return []any{step["propertyIri"], step["direction"], step["classIri"]} }
	var out []linkedElement
	for _, node := range nodes {
		// The way to the node goes through its parents, up to the row.
		var before []csvObject
		for at, left := byID[node["parent"]], len(nodes); at != nil && left > 0; at, left = byID[at["parent"]], left-1 {
			var path []csvObject
			for _, raw := range steps(at) {
				step, _ := raw.(csvObject)
				path = append(path, step)
			}
			before = slices.Concat(path, before)
		}
		var way []any
		var names []string
		add := func(step csvObject) {
			way = append(way, hop(step))
			iri, _ := step["propertyIri"].(string)
			names = append(names, iri[strings.LastIndexAny(iri, "/#:")+1:])
		}
		for _, step := range before {
			add(step)
		}
		for _, raw := range steps(node) {
			step, _ := raw.(csvObject)
			add(step)
			var key []string
			columns, _ := step["key"].([]any)
			for _, column := range columns {
				name, _ := column.(string)
				key = append(key, name)
			}
			if len(key) == 0 || step["optionalKey"] == true {
				continue
			}
			slices.Sort(key)
			id := Digest([]any{way, key})
			if n := slices.IndexFunc(out, func(e linkedElement) bool { return e.id == id }); n >= 0 {
				out[n].steps = append(out[n].steps, step)
			} else {
				out = append(out, linkedElement{id, key, slices.Clone(names), []csvObject{step}})
			}
		}
	}
	return out
}

// placeLinks finds the linked objects that each question can be about. The
// owner puts their whole keys together, so an object with a column that the
// question does not name is not one of them. Neither is an object that has a
// question of its own. As many questions as objects with the same columns are
// one for each, in the order of the plan. Otherwise only the person knows.
func (r CSVReading) placeLinks(questions []orchestration.LinkCount) {
	all := requiredElements(linkedNodes(r.Nodes))
	name := func(key []string) string { return Digest(slices.Sorted(slices.Values(key))) }
	asked := map[string][]int{}
	for n, q := range questions {
		asked[name(q.Key)] = append(asked[name(q.Key)], n)
	}
	for own, places := range asked {
		about := slices.DeleteFunc(slices.Clone(all), func(e linkedElement) bool {
			return slices.ContainsFunc(e.key, func(c string) bool { return !slices.Contains(questions[places[0]].Key, c) })
		})
		if other := slices.DeleteFunc(slices.Clone(about), func(e linkedElement) bool {
			return name(e.key) != own && asked[name(e.key)] != nil
		}); len(other) > 0 {
			about = other
		}
		for k, n := range places {
			mine := about
			if len(about) == len(places) {
				mine = about[k : k+1]
			}
			questions[n].Elements, questions[n].Through = nil, ""
			for _, e := range mine {
				questions[n].Elements = append(questions[n].Elements, e.id)
			}
			if len(places) > 1 && len(mine) == 1 {
				questions[n].Through = strings.Join(mine[0].way, " › ")
			}
		}
	}
}

// HasLinkQuestion also resolves questions saved without element IDs.
func (r CSVReading) HasLinkQuestion(q orchestration.LinkCount) bool {
	return len(r.about(q)) > 0
}

// about gives the objects of a question, also when nobody has placed it.
func (r CSVReading) about(q orchestration.LinkCount) []string {
	// Recheck placements saved by older versions, retaining disambiguation
	// between elements that have the same complete key.
	one := []orchestration.LinkCount{q}
	r.placeLinks(one)
	if len(q.Elements) == 0 {
		return one[0].Elements
	}
	return slices.DeleteFunc(one[0].Elements, func(id string) bool {
		return !slices.Contains(q.Elements, id)
	})
}

// changedElements lists the objects of the question that the plan does not
// require any more in the same way.
func (r CSVReading) changedElements(q orchestration.LinkCount, plan CSVReading) []string {
	required := requiredElements(linkedNodes(plan.Nodes))
	return slices.DeleteFunc(slices.Clone(r.about(q)), func(id string) bool {
		return slices.ContainsFunc(required, func(e linkedElement) bool { return e.id == id })
	})
}

// changedIn tells which questions the plan answers by changing what they are
// about. Each change is the answer to one question only.
func (r CSVRevision) changedIn(plan CSVReading) []bool {
	var changes [][]string
	for _, q := range r.KeyReturn.Keys {
		changes = append(changes, r.Reading.changedGroups(q, plan))
	}
	for _, q := range r.KeyReturn.Links {
		changes = append(changes, r.Reading.changedElements(q, plan))
	}
	owner := map[string]int{}
	var give func(n int, tried map[string]bool) bool
	give = func(n int, tried map[string]bool) bool {
		for _, change := range changes[n] {
			if tried[change] {
				continue
			}
			tried[change] = true
			if other, taken := owner[change]; !taken || give(other, tried) {
				owner[change] = n
				return true
			}
		}
		return false
	}
	out := make([]bool, len(changes))
	for n := range changes {
		out[n] = give(n, map[string]bool{})
	}
	return out
}

// answersIn is what the plan says about the first questions.
func (r CSVRevision) answersIn(plan CSVReading, changes []bool) []any {
	old, now, out := r.Reading.rowGroups(), plan.rowGroups(), []any{}
	for n, changed := range changes {
		var keys []string
		if n < len(r.KeyReturn.Keys) {
			for _, place := range r.KeyReturn.Keys[n].Groups {
				for _, g := range now {
					if place < len(old) && g.Action == old[place].Action && slices.Equal(g.When, old[place].When) {
						keys = append(keys, Digest(g.Key))
					}
				}
			}
		}
		out = append(out, []any{changed, keys})
	}
	return out
}

func (r CSVReading) linkQuestionID(q orchestration.LinkCount) string {
	return Digest([]any{"LINK", slices.Sorted(slices.Values(q.Key)), slices.Sorted(slices.Values(r.about(q)))})
}

// newQuestions drops the questions that the practice has already asked, and
// adds the others to its list.
func (r *CSVRevision) newQuestions(k *orchestration.KeyReturn) {
	r.Reading.place(k.Keys)
	r.Reading.placeLinks(k.Links)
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
	return slices.Contains(r.changedIn(cmd.Reading), false)
}

// AskNext moves the offer to the page after the one that the command answers.
// Its plan goes on: it has the answers given so far.
func (r CSVRevision) AskNext(offer *CSVKeyOffer, cmd CSVCommand) {
	if offer == nil {
		return
	}
	if end, ok := r.pageEnd(cmd); ok {
		plan := cmd.Reading
		offer.From, offer.Plan, offer.Answered = end, &plan, r.changedIn(plan)
	}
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

// optionalLinks lets the linked objects of the questions be absent. When a
// question can be about more than one, the person says which.
func (r CSVReading) optionalLinks(questions []orchestration.LinkCount) *CSVReading {
	nodes := linkedNodes(r.Nodes)
	all := requiredElements(nodes)
	for _, q := range questions {
		about := r.about(q)
		if len(about) != 1 {
			return nil
		}
		for _, e := range all {
			if e.id == about[0] {
				for _, step := range e.steps {
					step["optionalKey"] = true
				}
			}
		}
	}
	r.Nodes, _ = json.Marshal(nodes)
	return &r
}
