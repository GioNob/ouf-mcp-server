package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestColumnMeaningPartialWave(t *testing.T) {
	_, store, _, ctx, _ := columnRun(t, 3)
	d := store.draft
	items := store.items
	p := newPipeline(d, time.Now())
	q, err := d.Start.CSV.columnInputs(p.Root, items, []string{"it"})
	if err != nil {
		t.Fatal(err)
	}
	p.prepareColumns(q, items, d.Revision)
	ord := []int{0, 1, 2}
	if p.receiveColumns(ord, nil, errSplitColumns) != nil {
		t.Fatal("split")
	}
	search, _ := p.nextColumns(items, 8)
	if len(search) != 1 {
		t.Fatal("size not reduced")
	}
	copy := restartPipeline(t, p)
	if err := copy.receiveColumns(search, nil, errSplitColumns); err != nil || copy.Columns[0].Stage != 8 || copy.Columns[0].Cause != "Risposta troppo grande" || copy.Columns[1].Stage == 8 {
		t.Fatal("oversized single column", err)
	}
	rows := make([]columnResult, 3)
	for n, in := range q.Intents {
		rows[n] = columnResult{ID: in.ID, Complete: true, State: "PROPOSALS", Hits: []columnHit{{Path: []string{"urn:test:p"}, Revision: uuid.NewString(), SemanticID: "urn:test:p", Version: "1", Reader: textReader, Label: "Proposta", Reasons: []string{"PROPERTY_LABEL"}}}}
	}
	if err = p.receiveColumns(ord, rows, nil); err != nil {
		t.Fatal(err)
	}
	errs := p.assessColumns(ctx, d, items, ord, func(_ context.Context, item TableReviewItem, opt TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		if item.Ordinal == 1 {
			return TableCandidate{}, ErrUnavailable
		}
		return TableCandidate{TableAssessment: TableAssessment{Verdict: "INCOMPATIBLE"}}, nil
	})
	if !p.columnFailures(time.Now(), errs) {
		t.Fatal("expected wait")
	}
	p = restartPipeline(t, p)
	search, check := p.nextColumns(items, 8)
	if len(search) != 0 || !slices.Equal(check, []int{1}) || p.Journal.CatalogChecks != 2 {
		t.Fatal("successful siblings replayed")
	}
	items[1].Search.Intent = "nuovo titolo"
	q, err = d.Start.CSV.columnInputs(p.Root, items, []string{"it"})
	if err != nil || !p.prepareColumns(q, items, d.Revision+2) {
		t.Fatal("reformulation")
	}
	search, check = p.nextColumns(items, 8)
	if len(check) != 0 || !slices.Equal(search, []int{1}) {
		t.Fatal("wrong reformulation scope")
	}
}

// Whatever a file contains, a broken answer costs one column its proposals and never stops the others.
func TestUnreadableAnswerCostsOneColumn(t *testing.T) {
	_, store, _, _, _ := columnRun(t, 5)
	d, items := store.draft, store.items
	p := newPipeline(d, time.Now())
	q, err := d.Start.CSV.columnInputs(p.Root, items, []string{"it"})
	if err != nil {
		t.Fatal(err)
	}
	p.prepareColumns(q, items, d.Revision)
	const broken = 3
	for calls := 0; ; calls++ {
		if calls > 2*len(items) {
			t.Fatal("the search does not end")
		}
		search, _ := p.nextColumns(items, 8)
		if len(search) == 0 {
			break
		}
		if slices.Contains(search, broken) {
			err = p.receiveColumns(search, nil, errUnreadableColumns)
		} else {
			rows := make([]columnResult, len(search))
			for k, n := range search {
				rows[k] = columnResult{ID: q.Intents[n].ID, Complete: true, State: "PROPOSALS", Hits: []columnHit{{Path: []string{"urn:test:p"}}}}
			}
			err = p.receiveColumns(search, rows, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		p = restartPipeline(t, p)
	}
	for n := range items {
		if s := p.Columns[n]; (s.Stage == 8) != (n == broken) || (len(s.Batch.Result.Hits) == 0) != (n == broken) {
			t.Fatalf("column %d: stage %d", n, s.Stage)
		}
	}
}

func TestColumnMeaningVocabulary(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	run := cityRun(t, "urn:test:root")
	draft := run.store.draft
	b := draft.Start.CSV
	b.ColumnMeaningRule = columnRule
	item := run.store.items[3]
	pub := run.active[cityProperty]
	h := columnHit{Path: []string{addressLink, cityProperty}, Reader: textReader, Label: "Proposta", SemanticID: pub.SemanticID, Revision: pub.RevisionID, Version: pub.SemanticVersion, Reasons: []string{"LINK_LABEL"}}
	option, err := h.option(b, item, draft.RowClass.ClassRef)
	if err != nil {
		t.Fatal(err)
	}
	a := TableCandidate{Origin: TableCandidateRef{TermRef: pub.RevisionID}, TermRef: pub.SemanticID, SubjectRef: draft.RowClass.ClassRef, Path: h.Path, Transform: option.Target.Transform}
	raw, _ := json.Marshal(cityProof(a.SubjectRef, run.active))
	if !a.decodeAssessment(raw, b, 3, item.Name, option.Publication, time.Now()) {
		t.Fatal("conditional evidence")
	}
	s := csvColumnSearch{Batch: &columnProgress{}, Stage: 8, Reached: 4}
	if err = s.record(item, h, a); err != nil || len(s.Fits) != 1 || !s.Fits[0].Candidate.requiresCodelist() {
		t.Fatal("lost vocabulary", err)
	}
	p := CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{3: &s}}
	if !p.Reject(3, &item.Search, s.disposition(item)) || p.Pending() || len(s.Fits) > 0 {
		t.Fatal("rejection opened old search")
	}
}
