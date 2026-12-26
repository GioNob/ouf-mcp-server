package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// countedRun is a file without a code: its first column tells most of the
// rows apart, the others repeat.
func countedRun(t *testing.T, rows int64, counts ...int64) *linkedRun {
	t.Helper()
	r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
		observed["rowCount"] = json.Number(fmt.Sprint(rows))
		for n, count := range counts {
			observed["columns"].(csvObject)[items[n].Name].(csvObject)["distinctCount"] = json.Number(fmt.Sprint(count))
		}
	})
	r.cmd.Reading.Key, r.cmd.Reading.RowNumbers = nil, true
	return r
}

// asksForCode sends the command and reports the question on the code.
func (r *linkedRun) asksForCode(t *testing.T) *CSVKeyPropertyError {
	t.Helper()
	_, err := r.step(r.cmd)
	var stop *CSVKeyPropertyError
	if errors.As(err, &stop) && stop.RowKey != nil && stop.RowKey.Question != nil && stop.RowKey.Question.NoCode {
		return stop
	}
	if err != nil {
		t.Fatal(err)
	}
	return nil
}

func (r *linkedRun) requireNumbered(t *testing.T) {
	t.Helper()
	plan := previewObject(r.store.rev.Basis)["plan"].(csvObject)
	for _, raw := range plan["groups"].([]any) {
		g := raw.(csvObject)
		if g["action"] == "EXCLUDE" {
			continue
		}
		if key, ok := g["key"].([]any); !ok || len(key) != 0 || g["scope"] != "LOT" || g["classIri"] == "" {
			t.Fatal("wrong group", g)
		}
	}
	for _, raw := range plan["leaves"].([]any) {
		if target, _ := raw.(csvObject)["target"].(csvObject); target["role"] == "IDENTITY" || target["role"] == "LOCAL_KEY" {
			t.Fatal("a column is still a code", raw)
		}
	}
	if !r.store.rev.numbered() {
		t.Fatal("the proposal is not numbered")
	}
}

// The person answers once. The proposal has an empty key, and a later plan
// with another title is not a new question.
func TestCSVRowNumbersAreConfirmedOnce(t *testing.T) {
	r := countedRun(t, 100, 98, 40, 3)
	question := r.asksForCode(t)
	if question == nil || r.store.draft.ConfirmedKey != nil || r.store.draft.Terms != nil || r.proposals != 0 {
		t.Fatal("nobody was asked")
	}
	if q := question.RowKey.Question; q.Other != r.store.items[0].Name || q.OtherDistinct != 98 || q.Rows != 100 {
		t.Fatal(q)
	}
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
	r.requireNumbered(t)

	// The owner sends it back. The corrected plan has the same rows.
	r.store.rev.State, r.store.rev.Delivery, r.store.rev.Reasons = CSVRefused, DeliveryRefused, []string{"LEAF_COVERAGE"}
	r.store.draft.Terms = nil
	r.cmd.ExpectedRevision, r.cmd.CommandKey = r.store.draft.Revision, uuid.NewString()
	r.cmd.Reading.Grain = "Un titolo corretto"
	if r.asksForCode(t) != nil {
		t.Fatal("asked again after a correction")
	}
}

// The answer is saved with the draft before the rest of the plan is checked.
func TestCSVRowNumbersAnswerSurvivesACorrection(t *testing.T) {
	r := countedRun(t, 100, 98)
	good := r.store.items[1].Disposition
	r.store.items[1].Disposition = r.store.items[2].Disposition
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	if _, err := r.step(r.cmd); err == nil || r.store.draft.Terms != nil {
		t.Fatal("the plan did not stop for its own reason", err)
	}
	r.store.items[1].Disposition = good
	r.store.draft.Revision++
	r.cmd.ExpectedRevision, r.cmd.CommandKey = r.store.draft.Revision, uuid.NewString()
	if r.asksForCode(t) != nil || r.store.draft.Terms == nil {
		t.Fatal("the answer was lost")
	}
}

// A confirmation belongs to one draft at one revision.
func TestCSVRowNumbersConfirmationIsBound(t *testing.T) {
	for name, change := range map[string]func(*CSVCommand){
		"another revision": func(c *CSVCommand) { c.ExpectedRevision-- },
		"another draft":    func(c *CSVCommand) { c.AnalysisID = strings.Repeat("c", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			r := countedRun(t, 100, 98)
			other := *r.cmd
			change(&other)
			r.cmd.CommandKey = other.NoCodeConfirmation()
			if r.asksForCode(t) == nil || r.store.draft.ConfirmedKey != nil {
				t.Fatal("somebody else's answer was used")
			}
		})
	}
	// The answer to another question is not this one.
	r := countedRun(t, 100, 98)
	r.cmd.CommandKey = r.cmd.KeyConfirmation([]string{r.store.items[0].Name})
	if r.asksForCode(t) == nil {
		t.Fatal("a confirmed code became a list without one")
	}
	// Nor does a list without a code confirm a doubtful key.
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	r.cmd.Reading.RowNumbers, r.cmd.Reading.Key = false, []string{r.store.items[0].Name}
	_, err := r.step(r.cmd)
	var stop *CSVKeyPropertyError
	if !errors.As(err, &stop) || stop.RowKey == nil || stop.RowKey.Question == nil || stop.RowKey.Question.NoCode {
		t.Fatal("the key was not asked", err)
	}
}

// The person says that the nearest column is the code after all.
func TestCSVRowNumbersCanBecomeAKey(t *testing.T) {
	r := countedRun(t, 100, 98)
	question := r.asksForCode(t)
	code := []string{question.RowKey.Question.Other}
	r.cmd.Reading.RowNumbers, r.cmd.Reading.Key = false, code
	r.cmd.CommandKey = r.cmd.KeyConfirmation(code)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
	if r.store.rev.numbered() || !slices.Equal(r.store.rev.Reading.Key, code) {
		t.Fatal("the code was ignored")
	}
}

// Several groups without a code are one list without a code.
func TestCSVRowNumbersInEveryGroup(t *testing.T) {
	groups := func(r *linkedRun) []CSVGroup {
		note, class := r.store.items[2].Name, r.store.draft.RowClass.ClassRef
		return []CSVGroup{
			{ID: "prima", Action: "INCLUDE", When: []CSVCondition{{Field: note, In: []string{"A"}}}, Scope: "LOT", ClassIRI: class, Reason: "Prima parte"},
			{ID: "fuori", Action: "EXCLUDE", When: []CSVCondition{{Field: note, In: []string{"B"}}}, Reason: "Non sono dati"},
			{ID: "resto", Action: "INCLUDE", When: []CSVCondition{}, Scope: "LOT", ClassIRI: class, Reason: "Le altre"},
		}
	}
	r := countedRun(t, 100, 98)
	r.cmd.Reading.Groups = groups(r)
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
	r.requireNumbered(t)

	// A group with a key makes two ways to tell the rows apart.
	r = countedRun(t, 100, 98)
	r.cmd.Reading.Groups = groups(r)
	r.cmd.Reading.Groups[2].Key = []string{r.store.items[0].Name}
	if _, err := r.step(r.cmd); !errors.Is(err, ErrRowNumberMixed) {
		t.Fatal(err)
	}
}

// Each use that needs a code is refused with its reason, before the question.
func TestCSVRowNumbersFaults(t *testing.T) {
	node := func(step string) json.RawMessage {
		return json.RawMessage(`[{"id":"n","parent":"record","portion":"","reason":"Altro","evidenceRefs":["file"],"path":[{"propertyIri":"urn:l:p","classIri":"urn:l:c","direction":"FORWARD","optionalKey":false,` + step + `}]}]`)
	}
	for name, c := range map[string]struct {
		change func(*linkedRun)
		want   error
	}{
		"key":         {func(r *linkedRun) { r.cmd.Reading.Key = []string{r.store.items[0].Name} }, ErrRowNumberMixed},
		"another row": {func(r *linkedRun) { r.cmd.Reading.Nodes = node(`"key":["codice"],"recordGroup":"all"`) }, ErrRowNumberUsage},
		"local key": {func(r *linkedRun) {
			r.cmd.Reading.Fields = map[string]CSVField{r.store.items[0].Name: {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
		}, ErrRowNumberUsage},
	} {
		t.Run(name, func(t *testing.T) {
			r := countedRun(t, 100, 98)
			c.change(r)
			r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
			if _, err := r.step(r.cmd); !errors.Is(err, c.want) || SafeError(err) != c.want.Error() {
				t.Fatal(err)
			}
			if r.store.draft.ConfirmedKey != nil {
				t.Fatal("a wrong plan has recorded an answer")
			}
		})
	}
}

// With no column that says something of the row there is nothing to load.
func TestCSVRowNumbersNeedAProperty(t *testing.T) {
	r := countedRun(t, 100, 98)
	for n := range r.store.items {
		r.store.items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Non serve"}
	}
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	_, err := r.step(r.cmd)
	var stop *CSVKeyPropertyError
	if !errors.As(err, &stop) || !errors.Is(stop.Cause, ErrRecordPropertyRequired) {
		t.Fatal(err)
	}
}

// What belongs to a linked object says nothing of the row.
func TestCSVRowNumbersNeedMoreThanALinkedObject(t *testing.T) {
	d, items, p := repeatedDraft(t)
	p.Key, p.RowNumbers = nil, true
	if _, err := BuildCSV(d, items, p, nil); err != nil {
		t.Fatal(err)
	}
	items[0].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Non serve"}
	if _, err := BuildCSV(d, items, p, nil); err != ErrRecordPropertyRequired {
		t.Fatal(err)
	}
}

// The nearest column has most different values. With none that tells two rows
// apart there is no name to say.
func TestCSVCodeQuestion(t *testing.T) {
	var s csvSource
	if err := json.Unmarshal([]byte(`{"observed":{"rowCount":10,"columns":{"a":{"distinctCount":1},"b":{"distinctCount":7,"nullCount":3},"c":{"distinctCount":7},"d":{"distinctCount":10}}}}`), &s); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		columns []string
		other   string
		count   int64
	}{{[]string{"a", "b", "c"}, "b", 7}, {[]string{"a", "b", "d"}, "d", 10}, {[]string{"a"}, "", 0}, {nil, "", 0}} {
		var items []TableReviewItem
		for _, name := range c.columns {
			items = append(items, TableReviewItem{Name: name})
		}
		if q := s.codeQuestion(items).Question; !q.NoCode || q.Rows != 10 || q.Other != c.other || q.OtherDistinct != c.count {
			t.Error(c.columns, *q)
		}
	}
}

// A missing key is not an empty one, also after a restart.
func TestCSVNumberedRows(t *testing.T) {
	in, out := CSVGroup{Action: "INCLUDE", Key: noCode()}, CSVGroup{Action: "EXCLUDE"}
	keyed, forgotten := CSVGroup{Action: "INCLUDE", Key: []string{"a"}}, CSVGroup{Action: "INCLUDE"}
	for n, c := range []struct {
		groups []CSVGroup
		want   bool
	}{{nil, false}, {[]CSVGroup{out}, false}, {[]CSVGroup{in}, true}, {[]CSVGroup{out, in, in}, true}, {[]CSVGroup{keyed}, false}, {[]CSVGroup{in, keyed}, false}, {[]CSVGroup{forgotten}, false}, {[]CSVGroup{in, forgotten}, false}} {
		raw, _ := json.Marshal(c.groups)
		var saved []CSVGroup
		if err := json.Unmarshal(raw, &saved); err != nil || numberedRows(c.groups) != c.want || numberedRows(saved) != c.want {
			t.Error(n, string(raw), err)
		}
	}
	if raw, _ := json.Marshal(TableWorkState{ConfirmedKey: noCode()}); !strings.Contains(string(raw), `"confirmedKey":[]`) {
		t.Error("a new class search loses the answer", string(raw))
	}
	if raw, _ := json.Marshal(TableWorkState{}); strings.Contains(string(raw), "confirmedKey") {
		t.Error("an answer that nobody gave", string(raw))
	}
}

// The key of an earlier plan is being searched. A list without a code takes
// its place: the search ends there, whether the person has answered or not.
func TestCSVRowNumbersEndTheSearchOfTheKey(t *testing.T) {
	for name, answered := range map[string]bool{"asked now": false, "already answered": true} {
		for state, search := range map[string]bool{"searching": false, "just found": true} {
			t.Run(name+"/"+state, func(t *testing.T) {
				r := newKeyRun(t, 5, map[string][][]string{keyIntent: {{keyCode}}, "c4": {{keyValue}}})
				if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
					t.Fatal(err)
				}
				if search {
					r.search()
				}
				asked := len(r.asked)
				reading := r.reading()
				reading.RowNumbers = true
				cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: r.draft.AnalysisID, ExpectedRevision: r.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
				if answered {
					cmd.CommandKey = cmd.NoCodeConfirmation()
				}
				send := func() error {
					_, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd)
					r.restart()
					return err
				}
				err := send()
				if !answered {
					var stop *CSVKeyPropertyError
					if !errors.As(err, &stop) || stop.RowKey == nil || stop.RowKey.Question == nil || !stop.RowKey.Question.NoCode || stop.Revision != r.draft.Revision {
						t.Fatal(err)
					}
					cmd.ExpectedRevision = stop.Revision
					cmd.CommandKey = cmd.NoCodeConfirmation()
					err = send()
				}
				if err != nil {
					t.Fatal(err)
				}
				if p := r.draft.RowClass.Pipeline; p.Pending() || p.Plan != nil {
					t.Fatal("the earlier plan is still waiting")
				}
				if r.draft.Terms == nil || !r.draft.Terms.Command.Reading.RowNumbers || len(r.asked) != asked {
					t.Fatal("the list was not proposed", r.asked)
				}
				if r.draft.Terms.Command.ExpectedRevision != r.draft.Revision {
					t.Fatal("the list belongs to the draft of before")
				}
				if r.c.ResumeCSVPlan(r.draft) != nil {
					t.Fatal("the earlier plan came back")
				}
				// The same command twice is one command.
				serial := r.draft.Terms.Serial
				if err = send(); err != nil || r.draft.Terms.Serial != serial {
					t.Fatal("the replay did more work", err)
				}
			})
		}
	}
}

// A search that was dropped can be asked again by a later plan.
func TestCSVDroppedKeySearchIsNotSpent(t *testing.T) {
	r := newKeyRun(t, 5, map[string][][]string{keyIntent: {{keyCode}}, "c4": {{keyValue}}})
	if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	numbers := r.reading()
	numbers.RowNumbers = true
	var stop *CSVKeyPropertyError
	if err := r.step(numbers); !errors.As(err, &stop) {
		t.Fatal(err)
	}
	if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal("the key is not searched any more", err)
	}
	r.search()
	if len(r.asked) != 1 {
		t.Fatal(r.asked)
	}
}

// A practice sent while the switch was on goes on when it is turned off.
func TestCSVRowNumbersOutliveTheSwitch(t *testing.T) {
	r := countedRun(t, 100, 98)
	r.cmd.CommandKey = r.cmd.NoCodeConfirmation()
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	t.Setenv("OUF_ANALYSIS_CSV_ROW_NUMBER_ENABLED", "false")
	requireMeaningDelivery(t, r, 1)
	r.requireNumbered(t)
}
