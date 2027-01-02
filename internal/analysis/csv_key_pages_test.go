package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// linkedBy gives the linked objects of the plan their whole keys, in order.
func (o *keyOwner) linkedBy(keys ...[]string) {
	plan := &o.run.store.draft.Terms.Command.Reading
	nodes := linkedNodes(plan.Nodes)
	for n, key := range keys {
		nodes[n]["path"].([]any)[0].(csvObject)["key"] = key
	}
	plan.Nodes, _ = json.Marshal(nodes)
}

func (o *keyOwner) command(plan CSVReading) CSVCommand {
	return CSVCommand{Action: "PROPOSE", AnalysisID: o.run.cmd.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: o.run.store.draft.Revision, Reading: plan}
}

func TestUnmatchedLinkHasNoAlternative(t *testing.T) {
	for width := 1; width <= 8; width++ {
		var key []string
		for i := range width {
			key = append(key, string(rune('a'+i)))
		}
		raw, _ := json.Marshal([]csvObject{{"path": []csvObject{{"key": key}}}})
		plan := CSVReading{Nodes: raw}
		for n := range key {
			q := []orchestration.LinkCount{{Key: append(slices.Clone(key[:n]), "other")}}
			plan.placeLinks(q)
			if len(q[0].Elements) != 0 || plan.optionalLinks(q) != nil {
				t.Fatalf("assigned %v to %v", q, key)
			}
			// A persisted question may carry a placement from before the fix.
			q[0].Elements = []string{requiredElements(linkedNodes(raw))[0].id}
			if plan.optionalLinks(q) != nil || plan.HasLinkQuestion(q[0]) {
				t.Fatal("stale placement was trusted")
			}
		}
	}
}

func TestLostOmissionCannotConfirmPage(t *testing.T) {
	for count := 3; count <= 8; count++ {
		var nodes []csvObject
		k := &orchestration.KeyReturn{}
		for n := range count {
			key := []string{string(rune('a' + n))}
			nodes = append(nodes, csvObject{"path": []csvObject{{"key": key}}})
			k.Links = append(k.Links, orchestration.LinkCount{Key: key})
		}
		raw, _ := json.Marshal(nodes)
		base := CSVReading{Nodes: raw}
		base.placeLinks(k.Links)
		r := CSVRevision{Reading: &base, KeyReturn: k, State: CSVRefused}
		for skip := 1; skip < count; skip++ {
			for _, choice := range csvPageChoices {
				plan := optional(base, skip)
				cmd := CSVCommand{Reading: plan, CommandKey: r.PageAnswer("", 0, choice, 1, count, plan)}
				if r.keyUnanswered(cmd) {
					t.Fatal("valid omission refused")
				}
				cmd.Reading = base
				if !r.keyUnanswered(cmd) {
					t.Fatalf("%s confirmed unseen question %d of %d", choice, skip, count)
				}
				offer := &CSVKeyOffer{}
				r.AskNext(offer, cmd)
				if offer.From != skip {
					t.Fatalf("expected question %d, resumed at %d", skip, offer.From)
				}
			}
		}
	}
}

// Two linked objects share a column. Each question is about its own object:
// what happens to the other one answers nothing.
func TestOneChangeAnswersOneQuestion(t *testing.T) {
	o := newKeyOwner(t)
	o.linkedBy([]string{"via", "lat"}, []string{"via", "codice"})
	o.asks(asked{key: "via+lat", rows: 2, now: 1}, asked{key: "via+codice", rows: 1, now: 1})
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || len(r.KeyReturn.Links) != 2 {
		t.Fatal("no questions", r.KeyReturn)
	}
	o.restart(t)
	rev := *o.run.store.rev
	for name, c := range map[string]struct {
		plan CSVReading
		open bool
	}{
		"the first": {optional(*rev.Reading, 0), true}, "the second": {optional(*rev.Reading, 1), true}, "both": {optional(optional(*rev.Reading, 0), 1), false},
	} {
		if rev.keyUnanswered(o.command(c.plan)) != c.open {
			t.Error(name, "open:", !c.open)
		}
	}
	offer := rev.keyOffer(o.run.store.draft, o.run.store.items)
	if offer == nil || offer.Optional == nil || strings.Count(string(offer.Optional.Nodes), `"optionalKey":true`) != 2 {
		t.Fatal("the plan with both is not offered", offer)
	}
}

// The person changes the key and lets the linked object be absent. A wide plan
// is only cited, and its citation leads back to that very plan.
func TestAnswerToBothQuestionsIsCited(t *testing.T) {
	o := newKeyOwner(t)
	o.linked("via", "lat")
	o.run.store.draft.Terms.Command.Reading.Reason = strings.Repeat("Il codice distingue le righe. ", 30)
	o.asks(asked{"codice", "via", 3, 1}, asked{key: "lat", rows: 2, now: 1})
	o.until(t, state(CSVRefused))
	o.restart(t)
	// The column «via» describes the row itself, so it can be its key.
	rev := o.run.store.rev
	raw, _ := json.Marshal(o.run.store.items[0].Disposition)
	o.run.store.items[1].Disposition = TableDisposition{}
	if err := json.Unmarshal([]byte(strings.ReplaceAll(string(raw), "urn:l:codice", "urn:l:nome")), &o.run.store.items[1].Disposition); err != nil {
		t.Fatal(err)
	}
	rev.Reading.Nodes, _ = json.Marshal(linkedNodes(rev.Reading.Nodes)[1:])
	delete(rev.Reading.Fields, "via")
	rev.KeyBinding = rev.returnBinding()
	r := *rev
	if r.KeyOffer = r.keyOffer(o.run.store.draft, o.run.store.items); r.KeyOffer == nil || r.KeyOffer.Both == nil {
		t.Fatal(r.KeyReturn, r.KeyOffer)
	}
	cmd := o.command(o.run.store.draft.PlanOffer(*r.KeyOffer.Both))
	if cmd.Reading.Grain != csvCitedGrain {
		t.Fatal("the plan is not wide")
	}
	cmd.CommandKey = r.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, "ALL")
	if _, err := o.run.step(&cmd); err != nil {
		t.Fatal("an offered plan is refused", err)
	}
	j := o.run.store.draft.Terms
	if j == nil || len(j.Command.Reading.Key) != 1 || j.Command.Reading.Key[0] != "via" || !strings.Contains(string(j.Command.Reading.Nodes), `"optionalKey":true`) {
		t.Fatal("another plan", j)
	}
}

// The same rows written in another way are the same rows.
func TestEquivalentConditionsAreTheSameRows(t *testing.T) {
	when := func(sets ...[]string) CSVReading {
		g := CSVGroup{ID: "uno", Action: "INCLUDE", Key: []string{"codice"}}
		for _, in := range sets {
			g.When = append(g.When, CSVCondition{Field: "tipo", In: in})
		}
		return CSVReading{Groups: []CSVGroup{g, {ID: "due", Action: "INCLUDE", Key: []string{"via"}}}}
	}
	plan := when([]string{"A", "B"})
	for name, c := range map[string]struct {
		plan  CSVReading
		other bool
	}{
		"order":        {when([]string{"B", "A", "A"}), false},
		"twice":        {when([]string{"A", "B"}, []string{"B", "A"}), false},
		"wider too":    {when([]string{"C", "A", "B"}, []string{"B", "A"}), false},
		"intersection": {when([]string{"C", "A", "B"}, []string{"B", "A", "D"}), false},
		"fewer":        {when([]string{"A", "B"}, []string{"A"}), true},
		"none":         {when([]string{"A", "B"}, []string{"C"}), true},
	} {
		if plan.regrouped(c.plan) != c.other {
			t.Error(name, "other rows:", !c.other)
		}
	}
	// A group that no row can enter changes nothing.
	empty := when([]string{"A", "B"})
	empty.Groups = append(empty.Groups, CSVGroup{ID: "tre", Action: "INCLUDE", Key: []string{"lat"}, When: []CSVCondition{{Field: "tipo", In: []string{"X"}}, {Field: "tipo", In: []string{"Y"}}}})
	if plan.regrouped(empty) {
		t.Error("an empty group is taken for a change")
	}
}

// Each page is answered on its own, also with a plan that is only cited. The
// owner receives nothing until the last one, and a restart loses nothing that
// the person must know.
func TestPagesOfQuestionsReachTheOwnerOnce(t *testing.T) {
	o := newKeyOwner(t)
	o.linked("via", "lat")
	o.run.store.draft.Terms.Command.Reading.Reason = strings.Repeat("Il codice distingue le righe. ", 30)
	o.asks(asked{key: "via", rows: 2, now: 1}, asked{key: "lat", rows: 1, now: 1})
	o.until(t, state(CSVRefused))
	r := *o.run.store.rev
	page := func(choice string, from, to int, plan CSVReading) CSVRevision {
		t.Helper()
		o.restart(t)
		cmd := o.command(plan)
		if choice == "SAME" {
			cmd.Reading = o.run.store.draft.PlanOffer(plan)
		}
		cmd.CommandKey = r.PageAnswer(cmd.AnalysisID, cmd.ExpectedRevision, choice, from, to, plan)
		got, err := o.run.step(&cmd)
		if err != nil {
			t.Fatal(choice, from, to, err)
		}
		return got
	}
	for _, choice := range csvPageChoices {
		got := page(choice, 0, 1, *r.Reading)
		if k := got.KeyOffer; got.State != CSVRefused || k == nil || k.From != 1 || k.Plan == nil || Digest(*k.Plan) != Digest(*r.Reading) || o.run.store.draft.Terms != nil {
			t.Fatal(choice, "the next page is missing", got.State, k)
		}
	}
	// The first object may be absent: the next page knows it.
	changed := optional(*r.Reading, 0)
	if k := page("MIXED", 0, 1, changed).KeyOffer; k == nil || k.From != 1 || len(k.Answered) != 2 || !k.Answered[0] || k.Answered[1] {
		t.Fatal("the answer is lost", k)
	}
	// The last page with a plan that has lost it starts again.
	o.restart(t)
	lost := o.command(*r.Reading)
	lost.CommandKey = r.PageAnswer(lost.AnalysisID, lost.ExpectedRevision, "MIXED", 1, 2, changed)
	if got, err := o.run.step(&lost); err != nil || got.KeyOffer == nil || got.KeyOffer.From != 0 || o.run.store.draft.Terms != nil {
		t.Fatal("a lost answer went on", err, got.KeyOffer)
	}
	page("MIXED", 1, 2, changed)
	if j := o.run.store.draft.Terms; j == nil || strings.Count(string(j.Command.Reading.Nodes), `"optionalKey":true`) != 1 {
		t.Fatal("the answers did not reach the plan", j)
	}
}

// The owner can ask twice about the same columns without saying which object:
// one of them made optional answers one of the questions, and not both.
func TestOneObjectNeverAnswersTwoQuestions(t *testing.T) {
	nodes := func(optional ...bool) CSVReading {
		var list []csvObject
		for n, key := range [][]string{{"via"}, {"lat"}, {"lat", "via"}} {
			list = append(list, csvObject{"id": n, "parent": "record", "path": []csvObject{{"propertyIri": "urn:l:p", "classIri": "urn:l:c", "direction": "FORWARD", "key": key, "optionalKey": optional[n]}}})
		}
		raw, _ := json.Marshal(list)
		return CSVReading{Nodes: raw}
	}
	plan := nodes(false, false, false)
	r := CSVRevision{Reading: &plan, KeyReturn: &orchestration.KeyReturn{Links: []orchestration.LinkCount{{Key: []string{"via", "lat"}, Rows: 2}, {Key: []string{"lat", "via"}, Rows: 1}}}}
	r.Reading.placeLinks(r.KeyReturn.Links)
	for _, c := range []struct {
		plan CSVReading
		want int
	}{{plan, 0}, {nodes(true, false, false), 1}, {nodes(false, false, true), 1}, {nodes(true, true, false), 2}, {nodes(true, true, true), 2}} {
		answered := 0
		for _, changed := range r.changedIn(c.plan) {
			if changed {
				answered++
			}
		}
		if answered != c.want {
			t.Error(string(c.plan.Nodes), "answers", answered, "want", c.want)
		}
	}
	// An object with a question of its own is not in the other one.
	other := []orchestration.LinkCount{{Key: []string{"via", "lat"}, Rows: 2}, {Key: []string{"via"}, Rows: 1}}
	if plan.placeLinks(other); len(other[0].Elements) != 2 || len(other[1].Elements) != 1 || slices.Contains(other[0].Elements, other[1].Elements[0]) {
		t.Error(other)
	}
}
