package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// groupOwner proposes two groups of rows with the same key. The owner answers
// that another column would let more rows of each one in.
func groupOwner(t *testing.T) *keyOwner {
	t.Helper()
	o := newKeyOwner(t)
	plan := &o.run.store.draft.Terms.Command.Reading
	plan.Key, plan.Groups = nil, twoGroups(o)
	body := previewObject(onboardingAnswer(t, "key-first"))
	rows := body["rowOutcome"].(csvObject)
	first := rows["questions"].([]any)[0].(csvObject)
	raw, _ := json.Marshal(first)
	second := previewObject(raw)
	second["no"].(csvObject)["entered"] = json.Number("3")
	rows["questionCount"], rows["questions"] = 2, []any{first, second}
	raw, _ = json.Marshal(body)
	o.answersRowQuestions(raw, keyRepeats)
	return o
}

func twoGroups(o *keyOwner) []CSVGroup {
	root := o.run.store.draft.RowClass.ClassRef
	return []CSVGroup{
		{ID: "a", Action: "INCLUDE", When: []CSVCondition{{Field: "via", In: []string{"uno"}}}, Key: []string{"codice"}, Scope: "LOT", ClassIRI: root, Reason: "Righe del primo tipo."},
		{ID: "b", Action: "INCLUDE", When: []CSVCondition{{Field: "via", In: []string{"due"}}}, Key: []string{"codice"}, Scope: "LOT", ClassIRI: root, Reason: "Righe del secondo tipo."},
	}
}

// Whether the source assigns the present key is known only to the person, and
// "yes, it does" is an answer also when the plan has more than one group.
func TestGroupKeysCanBeConfirmed(t *testing.T) {
	o := groupOwner(t)
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || len(r.KeyReturn.Keys) != 2 || r.KeyOffer == nil || !slices.Equal(r.KeyAsked, []string{keyRepeats}) {
		t.Fatal("no question", r.KeyReturn, r.KeyOffer, r.KeyAsked)
	}
	o.restart(t)
	again := o.confirmation()
	again.CommandKey = uuid.NewString()
	if r := o.answer(t, again); r.State != CSVRefused || r.KeyOffer == nil || len(o.keys) != 1 {
		t.Fatal("repeated without an answer", r.State, len(o.keys))
	}
	cmd := o.confirmation()
	o.answer(t, cmd)
	r = o.until(t, state("VERIFYING"))
	if len(o.keys) != 2 || o.keys[0] == o.keys[1] || groupsSent(o, 0) != groupsSent(o, 1) || r.KeyReturn != nil {
		t.Fatal(o.keys, r.KeyReturn)
	}
	// The same reason once more is an ordinary correction, never a cycle.
	o = groupOwner(t)
	o.propose = append(o.propose, o.propose[0])
	o.until(t, state(CSVRefused))
	o.answer(t, o.confirmation())
	r = o.until(t, func(r CSVRevision) bool { return r.State == CSVRefused && len(o.keys) == 2 })
	if r.KeyReturn != nil || r.Reasons[0] != keyRepeats {
		t.Fatal(r.KeyReturn, r.Reasons)
	}
}

// Every key that the question names can be changed, alone or with the others,
// to the proposed column or to another one.
func TestGroupKeyAnswers(t *testing.T) {
	groups := func(keys ...[]string) CSVReading {
		var out CSVReading
		for n, key := range keys {
			out.Groups = append(out.Groups, CSVGroup{ID: string(rune('a' + n)), Key: key})
		}
		return out
	}
	old := groups([]string{"x"}, []string{"x"}, []string{"z"})
	r := CSVRevision{State: CSVRefused, CommandKey: "refused", Reasons: []string{keyRepeats}, Reading: &old,
		KeyReturn: &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: "x", Better: "u"}, {Key: "x", Better: "v"}}}}
	for name, c := range map[string]struct {
		plan CSVReading
		want bool
	}{
		"all the alternatives": {groups([]string{"u"}, []string{"v"}, []string{"z"}), true},
		"one alternative":      {groups([]string{"u"}, []string{"x"}, []string{"z"}), true},
		"another column":       {groups([]string{"x"}, []string{"w"}, []string{"z"}), true},
		"more columns":         {groups([]string{"x", "u"}, []string{"x"}, []string{"z"}), true},
		"the same keys":        {groups([]string{"x"}, []string{"x"}, []string{"z"}), false},
		"a key nobody named":   {groups([]string{"x"}, []string{"x"}, []string{"w"}), false},
		"without the groups":   {CSVReading{Key: []string{"x"}}, true},
	} {
		cmd := CSVCommand{AnalysisID: "id", ExpectedRevision: 3, CommandKey: "another", Reading: c.plan}
		if r.keyUnanswered(cmd) == c.want {
			t.Error(name, "answered:", !c.want)
		}
		slices.Reverse(cmd.Reading.Groups)
		if r.keyUnanswered(cmd) == c.want {
			t.Error(name, "in another order, answered:", !c.want)
		}
	}
	cmd := CSVCommand{AnalysisID: "id", ExpectedRevision: 3, CommandKey: r.KeyAnswer("id", 3), Reading: old}
	if r.keyUnanswered(cmd) {
		t.Error("the confirmation is not an answer")
	}
	if plan := r.otherKeys(); plan == nil || Digest(plan.keys()) != Digest([][]string{{"u"}, {"v"}, {"z"}}) || Digest(old.keys()) != Digest([][]string{{"x"}, {"x"}, {"z"}}) {
		t.Error("the alternatives", plan)
	}
}

// The page can be left: a plan with other keys or groups is a new proposal. The same
// plan still waits for the page.
func TestIdenticalRowsLetThePlanChange(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	o := newKeyOwner(t)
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
	o.restart(t)
	same := o.confirmation()
	same.CommandKey = uuid.NewString()
	for _, cmd := range []*CSVCommand{o.confirmation(), same} {
		if _, err := o.run.step(cmd); !errors.Is(err, ErrConflict) || len(o.keys) != 1 {
			t.Fatal("the page was bypassed", err)
		}
	}
	other := o.confirmation()
	other.CommandKey, other.Reading.Key, other.Reading.Groups = uuid.NewString(), nil, twoGroups(o)
	r, err := o.run.step(other)
	if err != nil || r.identicalQuestion() || len(o.keys) != 1 {
		t.Fatal("no way to change the plan", err, r.State)
	}
	o.restart(t)
	if r = o.until(t, state("VERIFYING")); len(o.keys) != 2 || groupsSent(o, 0) == groupsSent(o, 1) || r.KeyReturn != nil {
		t.Fatal("not sent", o.keys, r.KeyReturn)
	}
}

func groupsSent(o *keyOwner, n int) string {
	return Digest(o.sent[n]["basis"].(csvObject)["plan"].(csvObject)["groups"])
}
