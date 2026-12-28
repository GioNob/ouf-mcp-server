package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// answerWords plays the store and the worker for one command of the agent.
func answerWords(t *testing.T, store pipelineStore, words map[int]string) []TableChangeOutcome {
	t.Helper()
	now := time.Now()
	var changes []TableChange
	for n := range store.items {
		if w, ok := words[n]; ok {
			changes = append(changes, TableChange{Ordinal: new(n), Action: "REFORMULATE", Intent: w})
		}
	}
	store.draft.AskedOtherWords(store.items, changes, now)
	var out []TableChangeOutcome
	for _, c := range changes {
		item := &store.items[*c.Ordinal]
		o := TableChangeOutcome{Ordinal: *c.Ordinal, Status: "RECORDED"}
		state := item.Search.CSVReformulate(item.Name, c.Intent, now, &o)
		if out = append(out, o); o.Status != "RECORDED" {
			continue
		}
		done := columnHandoff(TableWork{ClassRef: store.draft.RowClass.ClassRef, Start: store.draft.Start, Columns: []TableWorkItem{{Ordinal: item.Ordinal, Name: item.Name, State: state}}})
		item.Search, item.Disposition = done[0].State, done[0].Disposition
	}
	store.draft.Revision++
	store.draft.RowClass.Pipeline = restartPipeline(t, store.draft.RowClass.Pipeline)
	return out
}

func wordsRun(t *testing.T, count int, found func(title string) bool) (pipelineStore, func(), *[]string) {
	t.Helper()
	store, search, asked, _ := refusalRun(t, count, found)
	return store, search, asked
}

// refusalRun also returns the owner, whose verdicts a test can change.
func refusalRun(t *testing.T, count int, found func(title string) bool) (pipelineStore, func(), *[]string, *columnBridge) {
	t.Helper()
	c, store, i, ctx, b := columnRun(t, count)
	store.draft.Start.CSV.MeaningReview = true
	d := store.draft
	pub := PublishedMatch{SemanticID: "urn:test:p", RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	var asked []string
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID == "ouf.semantic.search" {
			return liveResponse([]csvCatalogTerm{}), nil
		}
		if r.CapabilityID != "ouf.semantic.search.batch" {
			return liveResponse(liveAssessment(d.RowClass.ClassRef, pub.SemanticID, map[string]PublishedMatch{pub.SemanticID: pub})), nil
		}
		var q columnRequest
		if err := json.Unmarshal(r.Arguments, &q); err != nil {
			return orchestration.GatewayResponse{}, err
		}
		rows := make([]columnResult, len(q.Intents))
		for n, in := range q.Intents {
			asked = append(asked, in.Title)
			rows[n] = columnResult{ID: in.ID, Complete: true, State: "NONE", Hits: []columnHit{}}
			if found(in.Title) {
				rows[n].State = "PROPOSALS"
				rows[n].Hits = []columnHit{{SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: "1", Path: []string{pub.SemanticID}, Score: 100, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL", "TYPE_COMPATIBLE"}, Reader: textReader}}
			}
		}
		return columnReply(q, rows), nil
	}
	search := func() {
		t.Helper()
		for range 40 {
			if _, err := c.AdvanceCSVSearch(ctx, i, "sum", store.draft); err != nil {
				t.Fatal(err)
			}
			store.draft.RowClass.Pipeline = restartPipeline(t, store.draft.RowClass.Pipeline)
			if p := store.draft.RowClass.Pipeline; p != nil && !p.planPending(store.items) {
				return
			}
		}
		t.Fatal("search never ends", asked)
	}
	return store, search, &asked, b
}

func TestOtherWordsFindProposal(t *testing.T) {
	store, search, asked := wordsRun(t, 4, func(title string) bool { return title != "c3" })
	if store.draft.OtherWords(store.items, time.Now()) != nil {
		t.Fatal("asked before the search")
	}
	search()
	list := store.draft.OtherWords(store.items, time.Now())
	if len(list) != 1 || list[0].Ordinal != 3 || list[0].Name != "c3" {
		t.Fatal(list)
	}
	*asked = nil
	if out := answerWords(t, store, map[int]string{3: "capienza"}); out[0].Status != "RECORDED" {
		t.Fatal(out)
	}
	search()
	// Only the reworded column is searched again, on the same path.
	if !slices.Equal(*asked, []string{"capienza"}) || store.draft.RowClass.Pipeline.Columns[3].Asked != 1 {
		t.Fatal(*asked)
	}
	item := store.items[3]
	if item.Disposition.ReasonCode != CSVMeaningRequired || len(item.Disposition.MeaningOptions) != 1 || store.draft.OtherWords(store.items, time.Now()) != nil {
		t.Fatal(item.Disposition)
	}
	reasons := store.draft.RowClass.Pipeline.explanation(3, item.Disposition.Preferred).Reasons
	o := meaningOption{Reasons: slices.Clone(reasons)}
	o.foundByOtherWords(item.Search)
	if o.Definition != "Trovato cercando «capienza»." || !slices.Equal(o.Reasons, []string{"TYPE_COMPATIBLE"}) {
		t.Fatal(o)
	}
}

func TestOtherWordsAlwaysEnd(t *testing.T) {
	for name, answers := range map[string][]string{
		"nothing found": {"capienza", "capacity"},
		"repeated":      {"c3", "c3"},
		"too long":      {"una frase troppo lunga", "un’altra frase troppo lunga"},
		"mixed":         {"c3", "capacity"},
	} {
		t.Run(name, func(t *testing.T) {
			store, search, _ := wordsRun(t, 4, func(title string) bool { return title == store3(title) })
			search()
			for _, w := range answers {
				if list := store.draft.OtherWords(store.items, time.Now()); len(list) != 1 {
					t.Fatal(w, list)
				}
				answerWords(t, store, map[int]string{3: w})
				search()
			}
			if list := store.draft.OtherWords(store.items, time.Now()); list != nil || store.draft.RowClass.Pipeline.Pending() || store.items[3].Disposition.Kind != "OPEN" {
				t.Fatal("no exit", list)
			}
		})
	}
}

// Every title finds a proposal, except the fourth column and its other words.
func store3(title string) string {
	if title == "c3" || title == "capienza" || title == "capacity" {
		return ""
	}
	return title
}

func TestOtherWordsSixtyColumns(t *testing.T) {
	store, search, asked := wordsRun(t, 60, func(string) bool { return false })
	search()
	words := map[int]string{}
	for _, c := range store.draft.OtherWords(store.items, time.Now()) {
		words[c.Ordinal] = fmt.Sprintf("altro nome%d", c.Ordinal)
	}
	if len(words) != 60 {
		t.Fatal(len(words))
	}
	// The agent leaves one column out: it has no other words.
	delete(words, 7)
	*asked = nil
	answerWords(t, store, words)
	search()
	if len(*asked) != 59 || slices.ContainsFunc(*asked, func(s string) bool { return !strings.HasPrefix(s, "altro ") }) {
		t.Fatal(*asked)
	}
	for n, s := range store.draft.RowClass.Pipeline.Columns {
		if s.Asked != 1 {
			t.Fatal("round not consumed", n)
		}
	}
	// A partial answer consumes only the columns up to the last answered.
	answerWords(t, store, map[int]string{9: "terzo nome"})
	search()
	if list := store.draft.OtherWords(store.items, time.Now()); len(list) != 50 || list[0].Ordinal != 10 {
		t.Fatal(list)
	}
}

func TestOtherWordsOnlyBeforeTheCard(t *testing.T) {
	store, search, _ := wordsRun(t, 4, func(string) bool { return false })
	search()
	all := len(store.draft.OtherWords(store.items, time.Now()))
	if all != 4 {
		t.Fatal(all)
	}
	for name, change := range map[string]func(*TableDraft, []TableReviewItem){
		"card":       func(d *TableDraft, _ []TableReviewItem) { d.CSVState = "CHANGES_REQUESTED" },
		"old mode":   func(d *TableDraft, _ []TableReviewItem) { b := *d.Start.CSV; b.MeaningReview = false; d.Start.CSV = &b },
		"plan ready": func(d *TableDraft, _ []TableReviewItem) { d.CSVPlan = &CSVReading{} },
	} {
		d := store.draft
		items := slices.Clone(store.items)
		change(&d, items)
		if d.OtherWords(items, time.Now()) != nil {
			t.Error(name)
		}
	}
	items := slices.Clone(store.items)
	items[0].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Esclusa"}
	items[1].Disposition = TableDisposition{Kind: "NATIVE_KEY"}
	items[2].Name = "42"
	if list := store.draft.OtherWords(items, time.Now()); len(list) != 1 || list[0].Ordinal != 3 {
		t.Fatal(list)
	}
}

func TestOtherWordsReachTheCard(t *testing.T) {
	d, items, r := reviewFixture(t)
	items[1].Search.Intent, items[1].Search.Reformulations = "capienza", 1
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil || !rev.validOffers() {
		t.Fatal(err)
	}
	for _, o := range rev.MeaningOffers.Columns[1].Options {
		if !strings.HasPrefix(o.Definition, "Trovato cercando «capienza».") {
			t.Fatal(o.Definition)
		}
	}
	if strings.Contains(rev.MeaningOffers.Columns[2].Options[0].Definition, "Trovato") {
		t.Fatal("wrong column")
	}
}

func TestOtherWordsCommandWidth(t *testing.T) {
	wide := func(count int, action string) TableCommand {
		c := TableCommand{}
		for n := range count {
			c.Changes = append(c.Changes, TableChange{Ordinal: new(n), Action: action})
		}
		return c
	}
	review := &CSVBinding{MeaningReview: true}
	for _, v := range []struct {
		c    TableCommand
		b    *CSVBinding
		want bool
	}{{wide(8, "EXCLUDE"), nil, true}, {wide(9, "REFORMULATE"), nil, false}, {wide(9, "REFORMULATE"), &CSVBinding{}, false}, {wide(60, "REFORMULATE"), review, true}, {wide(65, "REFORMULATE"), review, false}, {wide(9, "EXCLUDE"), review, false}} {
		if v.c.ValidWidth(v.b) != v.want {
			t.Error(len(v.c.Changes), v.b)
		}
	}
}

func TestGenericReadingCounts(t *testing.T) {
	for _, tc := range []struct {
		c    readerColumn
		want bool
	}{
		{readerColumn{}, false},
		{readerColumn{NonNullCount: 10, Date: readerCounts{ValidCount: 5}, Dash: readerCounts{ValidCount: 4}}, true},
		{readerColumn{NonNullCount: 100, Date: readerCounts{ValidCount: 89}}, false},
		{readerColumn{NonNullCount: 100, Slash: readerCounts{ValidCount: 90}}, true},
		{readerColumn{NonNullCount: 10, Integer: readerCounts{ValidCount: 10}}, true},
		{readerColumn{NonNullCount: 10, Integer: readerCounts{ValidCount: 10, LeadingZeroCount: 1}}, false},
	} {
		if tc.c.mostlyTyped(allReaders) != tc.want {
			t.Errorf("unexpected classification for %+v", tc.c)
		}
	}
}

func TestOtherWordsGenericOnly(t *testing.T) {
	store, search, _ := wordsRun(t, 3, func(title string) bool { return title == "voce" || title == "categoria" })
	search()
	for n := range store.items[:2] {
		s := store.draft.RowClass.Pipeline.Columns[n]
		c := pipelineName("urn:root", "", "nome")
		s.Fits = []csvCatalogFit{{Candidate: c, Label: "nome", Generic: true}}
		store.items[n].Disposition = s.disposition(store.items[n])
	}
	for round, word := range []string{"tipo", "categoria"} {
		if got := store.draft.OtherWords(store.items, time.Now()); len(got) != 2 || !got[0].GenericOnly || !got[1].GenericOnly {
			t.Fatalf("round %d: %v", round, got)
		}
		for _, result := range answerWords(t, store, map[int]string{0: word, 1: word + " senza esito"}) {
			if result.Status != "RECORDED" {
				t.Fatal(result)
			}
		}
		search()
		for n := range store.items[:2] {
			s := store.draft.RowClass.Pipeline.Columns[n]
			options := store.items[n].Disposition.MeaningOptions
			want := 1
			if n == 0 && word == "categoria" {
				want = 2
			}
			if s.Asked != round+1 || len(options) != want || !strings.Contains(options[len(options)-1].Label, "generica") {
				t.Fatal(n, s.Asked, options)
			}
		}
	}
	if got := store.draft.OtherWords(store.items, time.Now()); len(got) != 0 {
		t.Fatal(got)
	}
}
