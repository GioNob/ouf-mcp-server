package analysis

import (
	"encoding/json"
	"errors"
	"testing"
)

// Two rows with the same key. Without local keys the plan went on until READY
// and then stopped with ANALYSIS_PROFILE_CHANGED, although the file was the
// same. The reason arrives with the plan, before any search or review.
func TestCSVRowKeyIsCheckedWithThePlan(t *testing.T) {
	for name, w := range linkedWorlds() {
		t.Run(name, func(t *testing.T) {
			r := newLinkedRun(t, w, true)
			first, second := r.store.items[1].Name, r.store.items[2].Name
			for _, c := range []struct {
				key   []string
				fault rowKeyFault
			}{
				{[]string{first}, RowKeyRepeats},
				{[]string{"codice", first}, RowKeyRedundant},
				{[]string{first, second}, RowKeyRepeats},
			} {
				r.cmd.Reading = linkedPlan(w, r.store.items, "[]")
				r.cmd.Reading.Key = c.key
				_, err := r.step(r.cmd)
				var key *CSVKeyPropertyError
				if !errors.As(err, &key) || key.Error() != "CSV_KEY_NOT_UNIQUE" || key.RowKey == nil || key.RowKey.Fault != c.fault || len(key.RowKey.Columns) != len(c.key) {
					t.Fatal(c.key, err)
				}
				if u := key.RowKey.Unique; len(u) != 1 || u[0].Name != "codice" {
					t.Fatal(u)
				}
				if r.store.draft.Terms != nil || len(r.paths) != 0 || r.proposals != 0 {
					t.Fatal("work started with a key that cannot work")
				}
			}
			r.cmd.Reading = linkedPlan(w, r.store.items, "[]")
			if j := r.assess(t, r.cmd); j.Stage != "READY" {
				t.Fatal(j.Stage, j.Reason)
			}
		})
	}
}

// flatRun is a file whose columns all describe the row.
func flatRun(t *testing.T) *linkedRun {
	t.Helper()
	const root = "urn:l:Luogo"
	r := newLinkedRun(t, linkedWorld{root, "urn:l:codice", []linkedColumn{
		{"nome", "urn:l:nome", root, []string{"urn:l:nome"}, []string{"urn:l:nome"}},
		{"nota", "urn:l:nota", root, []string{"urn:l:nota"}, []string{"urn:l:nota"}},
	}}, true)
	r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	return r
}

// The published key without linked objects, as in the practice that stopped.
func TestCSVRepeatedKeyNeverLooksLikeAChangedFile(t *testing.T) {
	r := flatRun(t)
	r.cmd.Reading.Key = []string{"nome"}
	_, err := r.step(r.cmd)
	for n := 0; err == nil && n < 40; n++ {
		if confirmation := r.store.confirmOffers(t, 1); confirmation != nil {
			_, err = r.step(confirmation)
			continue
		}
		_, err = r.step(nil)
	}
	var key *CSVKeyPropertyError
	if !errors.As(err, &key) || key.RowKey == nil || key.OtherPlan == nil || key.OtherPlan.Key[0] != "codice" {
		stage := ""
		if j := r.store.draft.Terms; j != nil {
			stage = j.Stage
		}
		t.Fatal(stage, err)
	}
	if r.store.draft.Terms != nil {
		t.Fatal("the reason came after the work")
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
	r.store.draft.Terms.Command.Reading.Key = []string{r.store.items[1].Name}
	if _, err := r.step(nil); err != nil {
		t.Fatal(err)
	}
	j := r.store.draft.Terms
	if j.Stage != "CHANGE" || j.Reason != "CSV_KEY_NOT_UNIQUE" || r.proposals != 0 {
		t.Fatal(j.Stage, j.Reason)
	}
	d := r.store.draft.CSVCorrection(r.store.items, nil)
	if d.Terms == nil || d.Terms.RowKey == nil || d.Terms.RowKey.RowKey.Fault != RowKeyRepeats {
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
		{nil, []string{"a"}, RowKeyRepeats},
		{nil, []string{"part"}, RowKeyMissing},
		{nil, []string{"a", "part"}, RowKeyMissing},
		{nil, []string{"id", "a"}, RowKeyRedundant},
		// 3 × 2 combinations cannot cover 10 rows. 3 × 4 might.
		{nil, []string{"a", "c"}, RowKeyRepeats},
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
