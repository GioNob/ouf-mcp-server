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
	option.AssessRef = "urn:fit"
	fixtureMeaning(&items[0])
	items[1].Disposition = TableDisposition{Kind: "OPEN"}
	for n := range items {
		items[n].Search.Reformulations = MaxColumnReformulations
	}
	if _, err := BuildCSV(d, items, r, nil); err != nil {
		t.Fatal(err)
	}
	var key CSVKeyPropertyError
	key.searchOptions(d, items, nil)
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
	if err := json.Unmarshal([]byte(`{"intent":"identifier","searchedIntents":["id sede","codice identificativo","identifier"],"reformulations":2}`), &s); err != nil {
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
		job := TableWork{Start: d.Start, Columns: []TableWorkItem{{State: state}}}
		state = tablePublishedResults(job, map[int][]PublishedMatch{0: nil}, now)[0].State
	}
	for _, term := range []string{" RIFERIMENTO   breve ", "Abbreviazione"} {
		out := TableChangeOutcome{}
		got := state.CSVReformulate(items[0].Name, term, now, &out)
		if got.Reformulations != 2 || out.Status != "REJECTED" || out.ReasonCode != "CSV_SEARCH_REPEATED" || !slices.Equal(out.SearchedIntents, []string{"riferimento breve", "abbreviazione"}) {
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
	items[0].Disposition, items[0].Search = matchingLabel(t, d, items[0].Name, checked.Disposition, checked.State.Sources), checked.State
	if _, err := BuildCSV(d, items, reading, nil); err != nil {
		t.Fatal("new result cannot be proposed", err)
	}
	if state.RemainingSearches(now.Add(48*time.Hour)) != MaxColumnReformulations-state.Reformulations {
		t.Fatal("outage consumed reformulations")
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

func TestCSVSearchIsScopedToPublication(t *testing.T) {
	now := time.Now()
	state := TableWorkState{Intent: "descrizione", SearchedIntents: []string{"descrizione", "testo breve"}, Attempts: 6, Reformulations: 2, Started: now.Add(-time.Hour)}
	initial := CSVPin{Generation: "initial", Catalog: RowCatalog{PublicationSetID: "initial-set"}}
	state = state.onCSVCatalog(initial)
	state.SearchedIntents = []string{"descrizione", "testo breve"}
	var outcome TableChangeOutcome
	state.CSVReformulate("testo", "testo breve", now, &outcome)
	if outcome.ReasonCode != "CSV_SEARCH_REPEATED" {
		t.Fatal("lo stesso catalogo deve fermare la ricerca ripetuta")
	}
	item := TableReviewItem{Name: "testo", Disposition: TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}, Search: state}
	state = state.RepinCSV(item, CSVPin{Generation: "successor", Catalog: RowCatalog{PublicationSetID: "new-set"}})
	if state.Stage != BatchPublished || state.Intent != "descrizione" || state.Attempts != 6 || state.Reformulations != 2 || !state.Started.Equal(item.Search.Started) {
		t.Fatalf("ricerca non ripresa: %+v", state)
	}
	if !state.CanReformulate("testo breve", now) {
		t.Fatal("il catalogo nuovo conserva un rifiuto della ricerca precedente")
	}
}

func TestCSVRowClassNeedsEvidenceBeyondOneColumn(t *testing.T) {
	column := json.RawMessage(`{"code":"COLUMN_CLASS_LABEL","ordinal":0}`)
	other := json.RawMessage(`{"code":"COLUMN_CLASS_LABEL_CONTAINED","ordinal":1}`)
	hint := json.RawMessage(`{"code":"HINT_CLASS_LABEL","details":{"match":"EXACT"}}`)
	for _, v := range []struct {
		name     string
		evidence []json.RawMessage
		want     bool
	}{
		{"solo una colonna", []json.RawMessage{column}, false},
		{"due colonne", []json.RawMessage{column, other}, true},
		{"significato della riga", []json.RawMessage{column, hint}, true},
	} {
		t.Run(v.name, func(t *testing.T) {
			candidate := TableClassCandidate{ClassRef: "urn:test:Classe", Evidence: v.evidence}
			if candidate.describesCSVRow("Una cosa distinta") != v.want {
				t.Fatalf("classe offerta: %t", !v.want)
			}
		})
	}
}
