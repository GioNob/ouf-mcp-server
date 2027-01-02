package analysis

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestCSVRowKeyIsCheckedWithThePlan(t *testing.T) {
	for name, w := range linkedWorlds() {
		t.Run(name, func(t *testing.T) {
			r := newLinkedRun(t, w, true)
			r.cmd.Reading = linkedPlan(w, r.store.items, "[]")
			r.cmd.Reading.Key = []string{r.store.items[0].Name, r.store.items[1].Name}
			_, err := r.step(r.cmd)
			var key *CSVKeyPropertyError
			if !errors.As(err, &key) || key.Error() != "CSV_KEY_NOT_UNIQUE" || key.RowKey == nil || key.RowKey.Fault != RowKeyRedundant || len(key.RowKey.Columns) != 2 {
				t.Fatal(err)
			}
			if u := key.RowKey.Unique; len(u) != 1 || u[0].Name != r.store.items[0].Name {
				t.Fatal(u)
			}
			if r.store.draft.Terms != nil || len(r.paths) != 0 || r.proposals != 0 {
				t.Fatal("work started with a redundant key")
			}
			r.cmd.Reading = linkedPlan(w, r.store.items, "[]")
			if j := r.assess(t, r.cmd); j.Stage != "READY" {
				t.Fatal(j.Stage, j.Reason)
			}
		})
	}
}

// flatRun is a file whose columns all describe the row.
func flatRun(t *testing.T) *linkedRun { return flatProfile(t, nil) }
func flatProfile(t *testing.T, profile func(csvObject, []TableReviewItem)) *linkedRun {
	t.Helper()
	const root = "urn:l:Luogo"
	r := linkedProfile(t, profile, linkedWorld{root, "urn:l:codice", []linkedColumn{
		{"nome", "urn:l:nome", root, []string{"urn:l:nome"}, []string{"urn:l:nome"}},
		{"nota", "urn:l:nota", root, []string{"urn:l:nota"}, []string{"urn:l:nota"}},
	}}, true, "codice")
	r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	return r
}

func TestCSVKeyConfirmationReachesOwner(t *testing.T) {
	r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
		observed["rowCount"] = json.Number("301")
		col := observed["columns"].(csvObject)[items[0].Name].(csvObject)
		col["nullCount"], col["distinctCount"] = json.Number("1"), json.Number("299")
	})
	key := r.cmd.Reading.Key
	_, err := r.step(r.cmd)
	var choice *CSVKeyPropertyError
	if !errors.As(err, &choice) || choice.RowKey == nil || choice.RowKey.Question == nil || choice.RowKey.Question.Missing != 1 || !choice.RowKey.Question.Repeated || r.proposals != 0 {
		t.Fatal(err)
	}
	r.cmd.CommandKey = r.cmd.KeyConfirmation(key)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
}

func TestCSVCompoundConfirmationReachesOwner(t *testing.T) {
	for _, single := range []bool{false, true} {
		r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
			observed["rowCount"] = json.Number("1000")
			observed["columns"].(csvObject)[items[0].Name].(csvObject)["distinctCount"] = json.Number("998")
		})
		r.cmd.Reading.Key = []string{r.store.items[0].Name, r.store.items[1].Name}
		_, err := r.step(r.cmd)
		var choice *CSVKeyPropertyError
		if !errors.As(err, &choice) || choice.RowKey == nil || choice.RowKey.Question == nil || choice.RowKey.Question.OtherDistinct != 998 || r.proposals != 0 {
			t.Fatal(err)
		}
		if single {
			r.cmd.Reading.Key = r.cmd.Reading.Key[:1]
		}
		r.cmd.CommandKey = r.cmd.KeyConfirmation(r.cmd.Reading.Key)
		if j := r.assess(t, r.cmd); j.Stage != "READY" {
			t.Fatal(j.Stage, j.Reason)
		}
		requireMeaningDelivery(t, r, 1)
	}
}

func TestCSVKeyCountsAreHints(t *testing.T) {
	var s csvSource
	if err := json.Unmarshal([]byte(`{"observed":{"rowCount":1000,"columns":{"a":{"distinctCount":600},"b":{"distinctCount":650}}}}`), &s); err != nil {
		t.Fatal(err)
	}
	items := []TableReviewItem{{Name: "a"}, {Name: "b"}}
	row := s.keyQuestion(items, CSVReading{Key: []string{"a"}})
	if row.Question.Distinct != 600 || row.Question.Other != "b" || row.Question.OtherDistinct != 650 {
		t.Fatal(row)
	}
	row = s.keyQuestion(items, CSVReading{Key: []string{"a", "b"}})
	if row.Question.Other != "b" || row.Question.OtherDistinct != 650 {
		t.Fatal(row)
	}
}

// A practice that an earlier release left at READY is released, and accepts
// another key without a new analysis.
func TestCSVRowKeyReleasesAReadyPlan(t *testing.T) {
	r := flatRun(t)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason, j.Index)
	}
	// An earlier release saved this plan without a word on its key.
	r.store.draft.Terms.Command.Reading.Key = []string{r.store.items[0].Name, r.store.items[1].Name}
	if _, err := r.step(nil); err != nil {
		t.Fatal(err)
	}
	j := r.store.draft.Terms
	if j.Stage != "CHANGE" || j.Reason != "CSV_KEY_NOT_UNIQUE" || r.proposals != 0 {
		t.Fatal(j.Stage, j.Reason)
	}
	d := r.store.draft.CSVCorrection(r.store.items, nil)
	if d.Terms == nil || d.Terms.RowKey == nil || d.Terms.RowKey.RowKey.Fault != RowKeyRedundant {
		t.Fatal(d.Terms)
	}
	if edit := *j; edit.transitionTerms(changePlan) != recollect {
		t.Fatal("another key is refused")
	}
}

func TestRowKeyFault(t *testing.T) {
	var s csvSource
	if err := json.Unmarshal([]byte(`{"observed":{"rowCount":10,"columns":{"id":{"distinctCount":10},"part":{"nullCount":1,"distinctCount":9},"a":{"distinctCount":3},"b":{"distinctCount":4},"c":{"distinctCount":2}}}}`), &s); err != nil {
		t.Fatal(err)
	}
	when := []CSVGroup{{Action: "INCLUDE", When: []CSVCondition{{Field: "a"}}}}
	for _, c := range []struct {
		groups []CSVGroup
		key    []string
		want   rowKeyFault
	}{
		{nil, []string{"id"}, 0},
		{nil, []string{"a"}, 0},
		{nil, []string{"part"}, 0},
		{nil, []string{"a", "part"}, 0},
		{nil, []string{"id", "a"}, RowKeyRedundant},
		{nil, []string{"id", "part"}, 0},
		// 3 × 2 combinations cannot cover 10 rows. 3 × 4 might.
		{nil, []string{"a", "c"}, 0},
		{nil, []string{"a", "b"}, 0},
		// Whole-file counts prove nothing about some of the rows.
		{when, []string{"a"}, 0},
		{[]CSVGroup{{Action: "INCLUDE"}, {Action: "EXCLUDE"}}, []string{"a"}, 0},
		{nil, []string{"assente"}, 0},
		{nil, nil, 0},
	} {
		if got := s.rowKeyFault(c.groups, c.key); got != c.want {
			t.Error(c.key, got, c.want)
		}
	}
}

// The person chooses the key, then the plan stops for another reason. The
// corrected plan with the same key must not ask again. Another key must.
func TestCSVConfirmedKeyIsAskedOnce(t *testing.T) {
	for name, wrong := range map[string]func([]TableReviewItem) TableDisposition{
		"same property": func(items []TableReviewItem) TableDisposition { return items[2].Disposition },
		"excluded":      func([]TableReviewItem) TableDisposition { return TableDisposition{Kind: "EXCLUDE", Reason: "x"} },
	} {
		t.Run(name, func(t *testing.T) {
			r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
				observed["rowCount"] = json.Number("1000")
				for n, count := range []json.Number{"600", "650"} {
					observed["columns"].(csvObject)[items[n].Name].(csvObject)["distinctCount"] = count
				}
			})
			first, chosen := []string{r.store.items[0].Name}, []string{r.store.items[1].Name}
			asks := func(key []string, command string) (question bool) {
				t.Helper()
				r.cmd.Reading.Key, r.cmd.CommandKey = key, command
				_, err := r.step(r.cmd)
				var stop *CSVKeyPropertyError
				return errors.As(err, &stop) && stop.RowKey != nil && stop.RowKey.Question != nil
			}
			if !asks(first, uuid.NewString()) || r.store.draft.ConfirmedKey != nil {
				t.Fatal("the key was not asked")
			}
			good := r.store.items[1].Disposition
			r.store.items[1].Disposition = wrong(r.store.items)
			if asks(chosen, r.cmd.KeyConfirmation(chosen)) || r.store.draft.Terms != nil {
				t.Fatal("the plan did not stop for its own reason")
			}
			r.store.items[1].Disposition = good
			// The correction can change the revision too.
			r.store.draft.Revision++
			r.cmd.ExpectedRevision = r.store.draft.Revision
			if !asks(first, uuid.NewString()) {
				t.Fatal("another key was not asked")
			}
			if asks(chosen, uuid.NewString()) || r.store.draft.Terms == nil {
				t.Fatal("the confirmed key was asked again")
			}
		})
	}
}

// A command key bound to other columns confirms nothing.
func TestCSVKeyConfirmationBelongsToItsColumns(t *testing.T) {
	r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
		observed["rowCount"] = json.Number("1000")
		observed["columns"].(csvObject)[items[0].Name].(csvObject)["distinctCount"] = json.Number("600")
	})
	r.cmd.CommandKey = r.cmd.KeyConfirmation([]string{r.store.items[1].Name})
	_, err := r.step(r.cmd)
	var stop *CSVKeyPropertyError
	if !errors.As(err, &stop) || stop.RowKey == nil || stop.RowKey.Question == nil || r.store.draft.ConfirmedKey != nil {
		t.Fatal(err, r.store.draft.ConfirmedKey)
	}
}
