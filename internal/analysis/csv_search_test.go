package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCSVSearchEffectiveProperty(t *testing.T) {
	d, items, r := csvFixture(t)
	pub := items[0].Disposition.Publication
	option := &TableCandidate{TermRef: pub.SemanticID}
	option.Codelist = &TableCodelist{Property: pub}
	items[0].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: option}
	items[1].Disposition = TableDisposition{Kind: "OPEN"}
	for n := range items {
		items[n].Search.Reformulations = MaxColumnReformulations
	}
	if _, err := BuildCSV(d, items, r, nil); err != nil {
		t.Fatal(err)
	}
	var key CSVKeyPropertyError
	key.searchOptions(d, items)
	if !key.Search.HasProperty || len(key.Search.Open) != 0 {
		t.Fatal(key.Search)
	}
}

// Joint uniqueness needs two usable columns with enough distinct pairs.
func TestCSVKeyCombinationIsPossible(t *testing.T) {
	for _, c := range []struct {
		distinct [2]int64
		nulls    int64
		open     bool
		want     bool
	}{{[2]int64{2, 2}, 0, false, true}, {[2]int64{1, 2}, 0, false, false}, {[2]int64{2, 2}, 1, false, false}, {[2]int64{2, 2}, 0, true, false}} {
		d, items, _ := csvFixture(t)
		src := d.Start.CSV.snapshot()
		src.Observed.RowCount = 4
		for n := range 2 {
			col := src.Observed.Columns[items[n].Name]
			col.DistinctCount, col.NullCount = c.distinct[n], 0
			if n == 1 {
				col.NullCount = c.nulls
			}
			src.Observed.Columns[items[n].Name] = col
		}
		pub := items[0].Disposition.Publication
		for n := range items {
			items[n].Disposition = TableDisposition{Kind: "OPEN"}
			if n < 2 && !(n == 1 && c.open) {
				items[n].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: pub}
			}
		}
		if got := d.Start.CSV.combinable(src, items); got != c.want {
			t.Errorf("%+v: %t", c, got)
		}
	}
}

func TestCSVSearchLocalFailure(t *testing.T) {
	t.Setenv(localSetting, "true")
	d, items, r := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
	r.Fields = nil
	for i := range items {
		items[i].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	}
	_, err := BuildCSV(d, items, r, nil)
	key := err.(*CSVKeyPropertyError)
	key.alternatives(d, items, r, nil)
	if !errors.Is(key, ErrRecordPropertyRequired) || SafeError(key) != ErrRecordPropertyRequired.Error() {
		t.Fatal("local fallback hid the cause", key)
	}
	items[0].AccessLabel = "invalid"
	key.alternatives(d, items, r, nil)
	if !errors.Is(key, ErrLocalKeyInvalid) || SafeError(key) != ErrLocalKeyInvalid.Error() {
		t.Fatal("unexpected fallback diagnosis", key)
	}
}

func TestCSVSearchHistory(t *testing.T) {
	var s TableWorkState
	if err := json.Unmarshal([]byte(`{"intent":"identifier","searchedIntents":["id sede","codice identificativo"],"reformulations":2}`), &s); err != nil {
		t.Fatal(err)
	}
	for _, term := range []string{" ID   sede ", "codice IDENTIFICATIVO", " identifier "} {
		if s.CanReformulate(term, time.Now()) {
			t.Error("repeated", term)
		}
	}
	if !s.CanReformulate("numero sede", time.Now()) {
		t.Error("new search rejected")
	}
}

func TestCSVSearchPublishedBeforeDiscovery(t *testing.T) {
	d, items, reading := csvFixture(t)
	pub := items[0].Disposition.Publication
	now := time.Now().UTC()
	state := TableWorkState{PublishedSearch: true, Attempts: 4, Started: now.Add(-time.Hour)}
	for _, term := range []string{"riferimento breve", "abbreviazione"} {
		out := TableChangeOutcome{Status: "RECORDED"}
		state = state.CSVReformulate(items[0].Name, term, now, &out)
		if out.Status != "RECORDED" || state.Intent != term || state.Stage != BatchPublished || state.PublishedSearch || state.Attempts != 4 || state.RemainingSearches(now) != MaxColumnReformulations-state.Reformulations {
			t.Fatal(out, state)
		}
		raw, _ := json.Marshal(state)
		state = TableWorkState{}
		if err := json.Unmarshal(raw, &state); err != nil {
			t.Fatal(err)
		}
	}
	for _, term := range []string{" RIFERIMENTO   breve ", items[0].Name, "Abbreviazione"} {
		out := TableChangeOutcome{}
		got := state.CSVReformulate(items[0].Name, term, now, &out)
		if got.Reformulations != 2 || out.Status != "REJECTED" || out.ReasonCode != "CSV_SEARCH_REPEATED" || !slices.Equal(out.SearchedIntents, []string{items[0].Name, "riferimento breve", "abbreviazione"}) {
			t.Fatal(out, got)
		}
	}
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, Columns: []TableWorkItem{{Ordinal: 0, State: state}}}
	found := tablePublishedResults(job, map[int][]PublishedMatch{0: {*pub}}, now)[0]
	if found.State.Stage != TableAssess || !found.State.PublishedSearch {
		t.Fatal(found)
	}
	job.Columns[0].State = found.State
	fit, _ := json.Marshal(TableAssessment{Verdict: "FIT", AssessRef: "urn:assessment:0", BindingHash: strings.Repeat("c", 64), ExpiresAt: now.Add(time.Hour), Evidence: []json.RawMessage{json.RawMessage(`"verified-range"`)}})
	checked := tableAssessResult(job, job.Columns[0], fit, now)
	items[0].Disposition, items[0].Search = checked.Disposition, checked.State
	if _, err := BuildCSV(d, items, reading, nil); err != nil {
		t.Fatal("new result cannot be proposed", err)
	}
	if state.RemainingSearches(now.Add(24*time.Hour)) != 0 {
		t.Fatal("expired budget")
	}
}

func TestCSVSearchKeyDoesNotRecycleWords(t *testing.T) {
	t.Setenv(localSetting, "false")
	d, items, r := csvFixture(t)
	items[0].Disposition = TableDisposition{Kind: "OPEN"}
	items[0].Search = TableWorkState{SearchedIntents: []string{"IDENTIFICATIVO", "codice  identificativo"}, Intent: "identifier", Reformulations: 3}
	_, err := BuildCSV(d, items, r, nil)
	key := err.(*CSVKeyPropertyError)
	key.alternatives(d, items, r, nil)
	if key.Intent != "" || !slices.Equal(key.Search.Open, []int{0, 2}) {
		t.Fatal("old synonym offered or free search lost", key)
	}
}

func TestCSVSearchUnmatchedReason(t *testing.T) {
	item := TableReviewItem{Name: "recapito", Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}}
	b := CSVBinding{Pin: CSVPin{AccessPolicyRef: testPolicy}}
	leaf, err := b.csvLeaf(item, CSVField{}, false)
	if err != nil || leaf["reason"] == "" || strings.Contains(leaf["reason"].(string), "NO_FIT") {
		t.Fatal("unreadable reason on card", leaf, err)
	}
}
