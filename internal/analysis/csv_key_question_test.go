package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// asked is one question of the owner about a key or a linked object.
type asked struct {
	key, better string // No better column: the code of a linked object is missing.
	rows, now   int
}

// questionBody is the refusal of the owner with these questions.
func questionBody(questions ...asked) (string, []byte) {
	list := []csvObject{}
	code := keyAbsent
	for _, q := range questions {
		one := csvObject{"code": keyAbsent, "answeredIn": "CHAT", "key": strings.Split(q.key, "+"), "alternative": nil, "rows": q.rows, "groups": 0, "confirmed": nil,
			"yes": csvObject{"effect": "OPTIONAL_KEY", "entered": 4}, "no": csvObject{"effect": "SAME_PROPOSAL", "entered": q.now}}
		if q.better != "" {
			code = keyRepeats
			one["code"], one["alternative"], one["groups"] = keyRepeats, q.better, 1
			one["yes"], one["no"] = csvObject{"effect": "SAME_PROPOSAL", "entered": q.now}, csvObject{"effect": "ALTERNATIVE_KEY", "entered": 4}
		}
		list = append(list, one)
	}
	raw, _ := json.Marshal(csvObject{"code": code, "rowOutcome": csvObject{"contract": "ouf.csv-row-outcome.v1", "rows": 4, "entered": 1, "held": 3, "identicalCopies": 0, "notRecords": 0, "excluded": 0,
		"reasons": []csvObject{{"code": "KEY_REPEATED", "count": 3}}, "questionCount": len(list), "questions": list}})
	return code, orchestration.RefusalCard(orchestration.RowPropose, 422, code, raw)
}

// asks makes the owner send the next proposal back with these questions.
func (o *keyOwner) asks(questions ...asked) {
	code, body := questionBody(questions...)
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		r := semanticProblem(422, code)
		r.Body = body
		return r
	})
}

// sentBack is a proposal of the practice that the owner refused. Earlier is
// what the practice has already asked.
func (o *keyOwner) sentBack(reading CSVReading, earlier []string, questions ...asked) CSVRevision {
	code, body := questionBody(questions...)
	r := CSVRevision{State: CSVRefused, CommandKey: uuid.NewString(), Reasons: []string{code}, Reading: &reading, KeyAsked: earlier}
	r.keyReturned(code, body, nil, o.run.store.draft.Start.CSV)
	return r
}

func (o *keyOwner) inGroups(keys ...string) {
	plan := &o.run.store.draft.Terms.Command.Reading
	plan.Key, plan.Groups = nil, twoGroups(o)
	for n, key := range keys {
		plan.Groups[n].Key = []string{key}
	}
}

func (o *keyOwner) grouped(keys ...[]string) CSVReading {
	groups := twoGroups(o)
	for n, key := range keys {
		groups[n].Key = key
	}
	return CSVReading{Grain: "Riga", Reason: "Codici", Groups: groups}
}

// The owner names a key and not its group. With the same key in two groups
// nobody knows which one has the better column, and OUF does not guess.
func TestKeyOfTwoGroupsIsNotGuessed(t *testing.T) {
	o := newKeyOwner(t)
	plan := o.grouped([]string{"codice"}, []string{"codice"})
	r := o.sentBack(plan, nil, asked{"codice", "via", 3, 1})
	if r.KeyReturn == nil {
		t.Fatal("no question")
	}
	if other := r.otherKeys(); other != nil {
		t.Fatal("the first group was changed", other.keys())
	}
	// One question for each group: the owner follows the order of the plan.
	r = o.sentBack(plan, nil, asked{"codice", "via", 3, 1}, asked{"codice", "via", 2, 1})
	if other := r.otherKeys(); other == nil || Digest(other.keys()) != Digest([][]string{{"via"}, {"via"}}) {
		t.Fatal(r.KeyReturn, other)
	}
}

// The question on the key of the second group comes after the answer on the
// first. It has the same code and it is another question.
func TestKeyQuestionOfAnotherGroupIsAsked(t *testing.T) {
	o := newKeyOwner(t)
	first := o.sentBack(o.grouped([]string{"codice"}, []string{"via"}), nil, asked{"codice", "via", 3, 1})
	plan := o.grouped([]string{"codice", "via"}, []string{"via"})
	second := o.sentBack(plan, first.KeyAsked, asked{"via", "codice", 2, 1})
	if first.KeyReturn == nil || second.KeyReturn == nil || second.KeyReturn.Keys[0].Key != "via" {
		t.Fatal("a new question was taken for the old one", first.KeyReturn, second.KeyReturn)
	}
	// The same question does not come back, whatever the words around it.
	plan.Groups[1].Reason, plan.Grain = "Altre parole", "Altro titolo"
	if again := o.sentBack(plan, second.KeyAsked, asked{"via", "codice", 2, 1}); again.KeyReturn != nil {
		t.Fatal("asked twice", again.KeyReturn)
	}
	// An answered question does not hide the one that comes with it.
	both := o.sentBack(o.grouped([]string{"codice"}, []string{"via"}), first.KeyAsked, asked{"codice", "via", 3, 1}, asked{"via", "codice", 2, 1})
	if both.KeyReturn == nil || len(both.KeyReturn.Keys) != 1 || both.KeyReturn.Keys[0].Key != "via" {
		t.Fatal(both.KeyReturn)
	}
}

// Words that change no row do not answer for the page.
func TestIdenticalRowsNeedMoreThanOtherWords(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	o := newKeyOwner(t)
	o.inGroups("codice", "codice")
	url := "https://review.invalid/trusted-human/onboarding/?practice=" + o.run.store.draft.Start.CSV.Pin.PracticeRef
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		r := semanticProblem(422, orchestration.IdenticalRows)
		raw := []byte(`{"code":"IDENTICAL_ROWS","reviewUrl":"` + url + `","rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":4,"entered":0,"held":4,"identicalCopies":0,"notRecords":0,"excluded":0,"reasons":[{"code":"KEY_REPEATED","count":4}],"questionCount":1,"questions":[{"code":"IDENTICAL_ROWS","answeredIn":"PAGE","key":["codice"],"alternative":null,"rows":4,"groups":2,"confirmed":false,"yes":{"effect":"ONE_ROW_PER_GROUP","entered":2},"no":{"effect":"ALL_HELD","entered":0}}]}}`)
		r.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, orchestration.IdenticalRows, raw)
		return r
	})
	if r := o.until(t, state(CSVRefused)); !r.identicalQuestion() {
		t.Fatal(r.KeyReturn, r.Reasons)
	}
	for name, change := range map[string]func([]CSVGroup) []CSVGroup{
		"reason": func(g []CSVGroup) []CSVGroup { g[0].Reason = "Altre parole"; return g },
		"name":   func(g []CSVGroup) []CSVGroup { g[0].ID = "altro"; return g },
		"order":  func(g []CSVGroup) []CSVGroup { slices.Reverse(g); return g },
	} {
		cmd := o.confirmation()
		cmd.CommandKey = uuid.NewString()
		cmd.Reading.Groups = change(slices.Clone(cmd.Reading.Groups))
		if !o.run.store.rev.keyUnanswered(*cmd) {
			t.Error(name, "the page was bypassed")
		}
		if name == "reason" {
			if _, err := o.run.step(cmd); !errors.Is(err, ErrConflict) || len(o.keys) != 1 {
				t.Error(name, "accepted", err)
			}
		}
	}
	cmd := o.confirmation()
	cmd.CommandKey = uuid.NewString()
	cmd.Reading.Groups = slices.Clone(cmd.Reading.Groups)
	cmd.Reading.Groups[0].When = []CSVCondition{{Field: "via", In: []string{"tre"}}}
	if o.run.store.rev.keyUnanswered(*cmd) {
		t.Error("other rows in the group are another plan")
	}
}

// optional makes one linked object of the plan optional.
func optional(plan CSVReading, n int) CSVReading {
	nodes := linkedNodes(plan.Nodes)
	nodes[n]["path"].([]any)[0].(csvObject)["optionalKey"] = true
	plan.Nodes, _ = json.Marshal(nodes)
	return plan
}

// Two linked objects lack their code. Each question waits for its own answer,
// and a person who says "only the first can be absent" has given both.
func TestEveryLinkedObjectIsAnswered(t *testing.T) {
	start := func() *keyOwner {
		o := newKeyOwner(t)
		o.linked("via", "lat")
		o.asks(asked{key: "via", rows: 2, now: 1}, asked{key: "lat", rows: 1, now: 1})
		r := o.until(t, state(CSVRefused))
		if r.KeyReturn == nil || len(r.KeyReturn.Links) != 2 || r.KeyReturn.Page || r.KeyOffer == nil || r.KeyOffer.Optional == nil || len(r.KeyAsked) != 2 {
			t.Fatal("no questions", r.KeyReturn, r.KeyOffer, r.KeyAsked)
		}
		o.restart(t)
		return o
	}
	o := start()
	rev := *o.run.store.rev
	answer := func(plan CSVReading) CSVCommand {
		return CSVCommand{Action: "PROPOSE", AnalysisID: o.run.cmd.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: o.run.store.draft.Revision, Reading: plan}
	}
	words := *rev.Reading
	words.Nodes = json.RawMessage(strings.ReplaceAll(string(words.Nodes), "Oggetto collegato.", "Altre parole."))
	for name, c := range map[string]struct {
		plan CSVReading
		open bool
	}{
		"only words": {words, true}, "the first": {optional(*rev.Reading, 0), true}, "the second": {optional(*rev.Reading, 1), true},
		"both": {optional(optional(*rev.Reading, 0), 1), false}, "the offer": {*rev.keyOffer(o.run.store.draft, o.run.store.items).Optional, false},
	} {
		if rev.keyUnanswered(answer(c.plan)) != c.open {
			t.Error(name, "open:", !c.open)
		}
	}
	// One answer is missing: nothing is sent and both questions come back.
	cmd := answer(optional(*rev.Reading, 0))
	if r := o.answer(t, &cmd); r.State != CSVRefused || r.KeyOffer == nil || len(o.keys) != 1 {
		t.Fatal("sent without an answer", r.State, len(o.keys))
	}
	cmd.CommandKey = rev.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, "MIXED")
	o.answer(t, &cmd)
	if r := o.until(t, state("VERIFYING")); len(o.keys) != 2 || r.KeyReturn != nil || Digest(linkedNodes(r.Reading.Nodes)) != Digest(linkedNodes(cmd.Reading.Nodes)) {
		t.Fatal("not sent", len(o.keys), r.KeyReturn)
	}
	if o.run.store.draft.ConfirmedKey != nil {
		t.Fatal("nobody asked about the key of the rows")
	}
}

// The answer about the key is kept with the answer about the linked object.
func TestKeyChosenWithALinkedObjectIsConfirmed(t *testing.T) {
	o := newKeyOwner(t)
	o.linked("via")
	o.asks(asked{"codice", "lat", 3, 1}, asked{key: "via", rows: 2, now: 1})
	r := o.until(t, state(CSVRefused))
	if r.KeyOffer == nil || len(r.KeyReturn.Keys) != 1 || len(r.KeyReturn.Links) != 1 {
		t.Fatal(r.KeyReturn, r.KeyOffer)
	}
	cmd := o.confirmation()
	cmd.Reading.Key = []string{"lat"}
	cmd.CommandKey = cmd.KeyConfirmation(cmd.Reading.Key)
	if r = o.answer(t, cmd); r.State != CSVRefused || r.KeyOffer == nil || len(o.keys) != 1 {
		t.Fatal("the linked object has no answer", r.State)
	}
	cmd.CommandKey = r.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, "KEYS")
	if _, err := o.run.step(cmd); err != nil && errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if !slices.Equal(o.run.store.draft.ConfirmedKey, []string{"lat"}) {
		t.Fatal("the key is asked again", o.run.store.draft.ConfirmedKey)
	}
}

// A list without a code has no key to ask about. A linked object can still
// lack its own.
func TestNumberedRowsHaveNoKeyQuestion(t *testing.T) {
	o := newKeyOwner(t)
	o.linked("via")
	plan := o.run.store.draft.Terms.Command.Reading
	plan.Key, plan.RowNumbers = nil, true
	for _, q := range []asked{{"codice", "via", 3, 1}, {"via", "codice", 3, 1}} {
		if r := o.sentBack(plan, nil, q); r.KeyReturn != nil || r.KeyAsked != nil {
			t.Fatal("a question about a key", r.KeyReturn)
		}
	}
	r := o.sentBack(plan, nil, asked{key: "via", rows: 2, now: 1})
	if r.KeyReturn == nil || len(r.KeyReturn.Keys) != 0 || len(r.KeyReturn.Links) != 1 {
		t.Fatal(r.KeyReturn)
	}
	cmd := CSVCommand{AnalysisID: "id", ExpectedRevision: 3, CommandKey: r.KeyAnswer("id", 3), Reading: plan}
	if r.keyUnanswered(cmd) {
		t.Fatal("the confirmation is not an answer")
	}
}
