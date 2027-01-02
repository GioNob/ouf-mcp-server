package analysis

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Only catalog metadata from viva-11/12. The second subject also exposes
// the same property, as in the alternative returned by viva-12.
func TestRowOptionAfterRewording(t *testing.T) {
	const base = "https://w3id.org/italia/onto/"
	const root = base + "POI/PointOfInterest"
	const prop = base + "POI/POIdescription"
	const link = base + "AtlasOfPaths/isNearbyPointOfInterestOf"
	const other = base + "AtlasOfPaths/PathStage"
	d, _, _ := csvFixture(t)
	d.RowClass.ClassRef = root
	item := TableReviewItem{Ordinal: 6, Name: "osservazioni", Search: TableWorkState{Intent: "descrizione", SearchedIntents: []string{"osservazioni", "descrizione"}}}
	p := newPipeline(d, time.Now())
	p.Columns[6] = &csvColumnSearch{Stage: 8, Intent: item.Name}
	p.Review = &meaningReopen{Rejected: map[int][]string{6: nil}}
	p.restartReworded(append(make([]TableReviewItem, 6), item))
	p.startColumn(d, item)
	leaf := testCSVTermDetail(PublishedMatch{SemanticID: prop}, "PROPERTY", "descrizione del punto di interesse")
	leaf.Definition.DomainRefs = []string{root, other}
	edge := testCSVTermDetail(PublishedMatch{SemanticID: link}, "RELATIONSHIP", "è punto di interesse nelle vicinanze di")
	edge.Definition.RangeRefs = []string{other}
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		if a["domain"] == root && a["type"] == nil {
			return []csvCatalogTerm{edge, leaf}, nil
		}
		if a["q"] == item.Search.Intent || a["domain"] == other {
			return []csvCatalogTerm{leaf}, nil
		}
		return nil, nil
	}
	for range 3 {
		if err := p.local(item, search); err != nil {
			t.Fatal(err)
		}
		p = restartPipeline(t, p)
	}
	p.Journal.orderCatalogOptions()
	opts := p.Journal.Frontier.Options
	if len(opts) != 2 || len(opts[0].Path) != 0 || opts[0].Property.TermRef != prop || len(opts[1].Path) != 1 {
		t.Fatalf("expected direct before linked, got %v", opts)
	}
	item.Search.RejectedMeanings = []string{meaningPathKey(prop, []string{link, prop})}
	for range opts {
		err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			if len(in.Target.Path) != 1 {
				t.Fatal("repeated rejected path")
			}
			return TableCandidate{TermRef: prop, Path: in.Target.Path, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "direct", Terms: []CSVTerm{{Role: "ROW_CLASS"}, {Role: "COLUMN"}}}}, nil
		}, d)
		if err != nil {
			t.Fatal(err)
		}
	}
	v := p.Columns[6].disposition(item)
	if len(v.MeaningOptions) != 1 || v.MeaningOptions[0].AssessRef != "direct" {
		t.Fatal("missing row FIT")
	}
}

func TestGenericRowOptions(t *testing.T) {
	d, items, _ := csvFixture(t)
	d.Start.CSV.MeaningReview = true
	p := newPipeline(d, time.Now())
	reads, checks := 0, 0
	for _, item := range items[:2] {
		if !strings.EqualFold(d.Start.CSV.snapshot().Projection.Columns[item.Name].Type, "STRING") {
			t.Fatal("text fixture required")
		}
		n := item.Ordinal
		s := &csvColumnSearch{Intent: "annotazioni", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
		p.Columns[n] = s
		for i := range columnHits {
			s.addFit(pipelineName(p.Root, "urn:link:"+string(rune('a'+i)), "linked"), "specifica", nil)
		}
		for range 12 {
			if p.Columns[n].RowChecked {
				break
			}
			err := p.batchRowStep(d, item, func(args csvObject) ([]csvCatalogTerm, error) {
				if args["domain"] != p.Root || args["type"] != "PROPERTY" {
					t.Fatal("wrong scope")
				}
				q := args["q"].(string)
				if q == "annotazioni" {
					return nil, nil
				}
				reads++
				term := testCSVTermDetail(PublishedMatch{SemanticID: "urn:generic:" + q}, "PROPERTY", q)
				term.ApplicableVia = owlThing
				return []csvCatalogTerm{term, term}, nil
			}, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				checks++
				c := pipelineName(p.Root, "", o.TermRef)
				c.TermRef, c.Path = o.TermRef, in.Target.Path
				if strings.HasSuffix(o.TermRef, "codice") {
					c.Verdict = "INCOMPATIBLE"
				}
				return c, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			p = restartPipeline(t, p)
		}
		v := p.Columns[n].disposition(item)
		if !p.Columns[n].RowChecked || len(v.MeaningOptions) != 7 || v.MeaningOptions[4].Label != "specifica" || v.MeaningOptions[5].Label != "Proposta generica · nome" || v.MeaningOptions[6].Label != "Proposta generica · descrizione" {
			t.Fatal(v.MeaningOptions)
		}
	}
	if reads != 3 || checks != 6 {
		t.Fatal(reads, checks)
	}
}

func TestRowOptionCardLimitAndRefusal(t *testing.T) {
	d, items, reading := reviewFixture(t)
	p := d.RowClass.Pipeline
	s := p.Columns[1]
	direct, linked := s.Fits[0], s.Fits[1]
	s.Fits = nil
	for i := range columnHits {
		c := pipelineName(p.Root, "urn:place:"+string(rune('a'+i)), uuid.NewString())
		c.Origin, c.Published = linked.Candidate.Origin, linked.Candidate.Published
		s.addFit(c, linked.Label, nil)
	}
	hidden := s.Fits[columnHits-1].Candidate
	s.Fits = append(s.Fits, direct)
	items[1].Disposition = s.disposition(items[1])
	prev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	col := prev.MeaningOffers.Columns[1]
	if col.Complete || len(col.Options) != columnHits || len(col.Options[0].Nodes) != 0 {
		t.Fatal("direct lost at card limit")
	}
	prev.State, prev.OwnerVersion, prev.Reading = "CHANGES_REQUESTED", 9, &reading
	prev.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[1].Name, Comment: "Controlla."}}
	reopened, done, err := p.reopenMeanings(items, &prev)
	if err != nil || done {
		t.Fatal(err)
	}
	rejected := reopened[1].Search.RejectedMeanings
	if !rejectedMeaning(rejected, hidden.TermRef, nil) || !rejectedMeaning(rejected, hidden.TermRef, []string{"urn:place:a", hidden.TermRef}) || rejectedMeaning(rejected, hidden.TermRef, hidden.Path) {
		t.Fatal("refusal must match exactly the displayed paths")
	}
}

func TestRowOptionFromLinkedBatch(t *testing.T) {
	// Only the linked path matches the title in the ranked batch.
	// The catalog can also verify the leaf on the row.
	const prop = "urn:atlas:detail"
	r := newKeyRun(t, 4, map[string][][]string{
		"c3":           {{"urn:atlas:near", prop}},
		"altre parole": {{prop}},
	})
	v := r.items[3].Disposition
	if len(v.MeaningOptions) != 2 || v.Preferred.TermRef != prop || len(v.Preferred.Path) != 1 || len(v.Alternatives[0].Path) != 2 {
		t.Fatal("expected a separately verified row property before the batch link")
	}
}

func TestRowOptionBudget(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	p.Journal.CatalogReads = csvCatalogReadLimit
	s := &csvColumnSearch{Intent: "annotazioni", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
	p.Columns[0] = s
	for range 6 {
		if s.RowChecked {
			break
		}
		if err := p.batchRowStep(d, items[0], nil, nil); err != nil {
			t.Fatal(err)
		}
		p = restartPipeline(t, p)
		s = p.Columns[0]
	}
	if !s.RowChecked || !s.Truncated || p.Journal.CatalogReads != csvCatalogReadLimit || p.Journal.CatalogChecks != 0 {
		t.Fatal("exhausted read budget was not preserved")
	}
}

func TestRowCheckLimitKeepsLinkedOfferIncomplete(t *testing.T) {
	d, items, reading := reviewFixture(t)
	p := d.RowClass.Pipeline
	s := p.Columns[1]
	s.Fits = s.Fits[1:]
	s.Batch = &columnProgress{Result: &columnResult{}}
	p.Journal.CatalogChecks = csvCatalogCheckLimit
	if err := p.batchRowStep(d, items[1], nil, nil); err != nil {
		t.Fatal(err)
	}
	d.RowClass.Pipeline = restartPipeline(t, p)
	items[1].Disposition = s.disposition(items[1])
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	if col := rev.MeaningOffers.Columns[1]; col.Complete || len(col.Options) != 1 || len(col.Options[0].Nodes) == 0 {
		t.Fatal("card lost the linked offer or hid the exhausted check budget")
	}
}

// The first card crosses the per-advance call limit. The same two linked
// hits must leave room for both verified row properties before and after it.
func TestFirstCardLinkedText(t *testing.T) {
	const name, description = "urn:atlas:name", "urn:atlas:description"
	links := [][]string{
		{"urn:test:calculation", "urn:test:source", "urn:test:provider", name},
		{"urn:test:calculation", "urn:test:source", "urn:test:provider", "urn:atlas:identifier"},
	}
	r := newColumnRun(t, 7, map[string][][]string{"c3": links, "c4": links[1:], "c5": {{name}}, "c6": links},
		map[string]string{"nome": name, "descrizione": description})
	cols, err := r.offers(r.reading())
	if err != nil {
		t.Fatal(err)
	}
	if col := cols[5]; len(col.Options) != 2 || col.Options[1].Label != "Proposta generica · descrizione" {
		t.Errorf("generic batch hit stopped row search: %v", r.items[5].Disposition.MeaningOptions)
	}
	for _, n := range []int{3, 4, 6} {
		col := cols[n]
		if len(col.Options) != 2+len(r.paths[r.items[n].Name]) || len(col.Options[0].Nodes) != 0 || len(col.Options[1].Nodes) != 0 ||
			col.Options[0].Label != "Proposta generica · nome" || col.Options[1].Label != "Proposta generica · descrizione" {
			t.Errorf("column %d: %v", n, r.items[n].Disposition.MeaningOptions)
		}
	}
}

func TestCorrectionGenericSeed(t *testing.T) {
	d, items, _ := csvFixture(t)
	d.Start.CSV.MeaningReview = true
	p := newPipeline(d, time.Now())
	item := items[0]
	p.Review = &meaningReopen{Rejected: map[int][]string{0: nil}}
	s := &csvColumnSearch{Stage: 5, Intent: "osservazioni"}
	p.Columns[0] = s
	p.startColumn(d, item)
	search := func(args csvObject) ([]csvCatalogTerm, error) {
		q, _ := args["q"].(string)
		if q == "osservazioni" {
			q = "nome"
		}
		if q != "nome" && q != "descrizione" {
			return nil, nil
		}
		term := testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:" + q}, "PROPERTY", q)
		term.Definition.DomainRefs = []string{owlThing}
		return []csvCatalogTerm{term}, nil
	}
	for range 2 {
		if err := p.local(item, search); err != nil {
			t.Fatal(err)
		}
	}
	f := p.Journal.Frontier
	for range 12 {
		if s.RowChecked {
			break
		}
		var err error
		if f.Checked < len(f.Options) {
			err = p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				c := pipelineName(p.Root, "", o.TermRef)
				c.TermRef, c.Path = o.TermRef, in.Target.Path
				return c, nil
			}, d)
		} else {
			err = p.rowProbe(d.Start.CSV, item, search)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if !s.RowChecked || len(s.Fits) != 2 || !s.Fits[0].Generic || !s.Fits[1].Generic {
		t.Fatal(s.disposition(item).MeaningOptions)
	}
}

func TestRowStaleLimit(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	p.Columns[0] = &csvColumnSearch{Intent: "test", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
	for range maxStaleProofs + 2 {
		err := p.batchRowStep(d, items[0], func(csvObject) ([]csvCatalogTerm, error) {
			return []csvCatalogTerm{testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:p"}, "PROPERTY", "test")}, nil
		}, func(TableWorkOption, TableAssessInput) (TableCandidate, error) {
			return TableCandidate{}, ErrTableAssessBindingStale
		})
		if err != nil && err != ErrTableAssessBindingStale {
			t.Fatal(err)
		}
		p = restartPipeline(t, p)
	}
	if s := p.Columns[0]; !s.RowChecked || !s.Truncated {
		t.Fatal("stale proposal still pending")
	}
}

func TestRowTitleLimit(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	s := &csvColumnSearch{Intent: "test", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
	p.Columns[0] = s
	checks := 0
	for range 16 {
		if s.RowChecked {
			break
		}
		err := p.batchRowStep(d, items[0], func(args csvObject) ([]csvCatalogTerm, error) {
			var out []csvCatalogTerm
			if args["q"] == "test" {
				for range 100 {
					out = append(out, testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:" + uuid.NewString()}, "PROPERTY", "test"))
				}
			}
			return out, nil
		}, func(TableWorkOption, TableAssessInput) (TableCandidate, error) {
			checks++
			return TableCandidate{TableAssessment: TableAssessment{Verdict: "INCOMPATIBLE"}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checks != 5 || !s.Truncated || !s.RowChecked {
		t.Fatal(checks, s.Truncated)
	}
}

func TestGenericKeyFallback(t *testing.T) {
	for _, q := range genericRowWords {
		for _, specific := range []bool{false, true} {
			paths := map[string][][]string{}
			want := ""
			if q == "codice" {
				want = keyOther
			}
			if specific {
				paths[keyIntent] = [][]string{{keyCode}}
				want = keyCode
			}
			r := newColumnRun(t, 4, paths, map[string]string{q: keyOther})
			if q == "codice" {
				// The catalog adds the definition to the displayed label.
				r.draft.RowClass.Pipeline.Columns[3].Fits[0].Label = "codice (sequenza alfanumerica)"
			}
			if err := r.step(r.reading(3)); err != ErrCSVKeySearch {
				t.Errorf("%s skipped search: %v", q, err)
				continue
			}
			r.search()
			cols, err := r.offers(r.reading(3))
			if want == "" {
				if err == nil || SafeError(err) != CSVKeyPropertyRequired {
					t.Fatalf("%s: expected missing key, got %v", q, err)
				}
			} else if err != nil || offeredIRI(cols[3]) != want {
				t.Errorf("%s want %s: %v %v", q, want, cols[3], err)
			}
		}
	}
}

func TestRowWavesShareBudget(t *testing.T) { runRowBudget(t, 6, 67) }
func TestRowExactLimit(t *testing.T)       { runRowBudget(t, 5, 67) }
func TestRowAttemptCeiling(t *testing.T)   { runRowBudget(t, 5, 256) }

func runRowBudget(t *testing.T, proposals, wantReads int) {
	_, store, _, _, _ := columnRun(t, 64)
	d, items := store.draft, store.items
	p := newPipeline(d, time.Now())
	stale := make(map[string]*atomic.Int32)
	for n, item := range items {
		p.Columns[n] = &csvColumnSearch{Intent: item.Name, Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
		// 63 titles expire three times each before the 67 ordinary reads.
		if wantReads == 256 && n < 63 {
			stale[item.Name] = new(atomic.Int32)
		}
	}
	var reads, active, peak atomic.Int32
	checks := make([]int, 64)
	search := func(args csvObject) ([]csvCatalogTerm, error) {
		reads.Add(1)
		q := args["q"].(string)
		if attempts := stale[q]; attempts != nil && attempts.Add(1) <= 3 {
			return nil, ErrTableAssessBindingStale
		}
		if genericRowLabel(q) {
			return []csvCatalogTerm{testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:" + q}, "PROPERTY", q)}, nil
		}
		var terms []csvCatalogTerm
		for range proposals {
			terms = append(terms, testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:" + uuid.NewString()}, "PROPERTY", q))
		}
		return terms, nil
	}
	assess := func(item TableReviewItem, o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		checks[item.Ordinal]++
		count := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); count > old; old = peak.Load() {
			if peak.CompareAndSwap(old, count) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		return TableCandidate{TableAssessment: TableAssessment{Verdict: "INCOMPATIBLE"}}, nil
	}
	// With one read left the scheduler may run one column per wave.
	for round := 0; round < 768; round++ {
		rows := p.rowWave(items, columnWidth)
		if len(rows) == 0 {
			break
		}
		for _, err := range p.checkRows(d, items, rows, search, assess) {
			if err != nil && err != ErrTableAssessBindingStale {
				t.Fatal(err)
			}
		}
		if round%7 == 0 {
			p = restartPipeline(t, p)
		}
		if p.Journal.CatalogChecks == 192 {
			for n, c := range checks {
				if c != 3 {
					t.Fatalf("column %d got %d checks", n, c)
				}
			}
		}
	}
	for n, c := range checks {
		if p.Columns[n].Truncated != (proposals > columnHits) {
			t.Fatalf("column %d truncated=%v after %d checks", n, p.Columns[n].Truncated, c)
		}
		if c != 8 || !p.Columns[n].RowChecked {
			t.Errorf("column %d got %d checks", n, c)
		}
	}
	if int(reads.Load()) != wantReads || p.Journal.CatalogReads != wantReads || p.Journal.CatalogChecks != 512 || peak.Load() < 2 || peak.Load() > columnWidth {
		t.Fatal(reads.Load(), p.Journal.CatalogReads, p.Journal.CatalogChecks, peak.Load())
	}
}

func TestRowStaleRead(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	p.Columns[0] = &csvColumnSearch{Intent: "test", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
	for i := 0; i <= maxStaleProofs; i++ {
		err := p.checkRows(d, items, []int{0}, func(csvObject) ([]csvCatalogTerm, error) {
			return nil, ErrTableAssessBindingStale
		}, nil)[0]
		if i < maxStaleProofs && err != ErrTableAssessBindingStale {
			t.Fatal(i, err)
		}
		p = restartPipeline(t, p)
	}
	if s := p.Columns[0]; !s.RowChecked || !s.Truncated || s.Frontier != nil {
		t.Fatal("stale title still pending")
	}
	if p.Journal.CatalogReads != maxStaleProofs+1 {
		t.Fatal("read attempts", p.Journal.CatalogReads)
	}
}

func TestRowAttemptLimit(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	p.Columns[0] = &csvColumnSearch{Intent: "test", Stage: 8, Batch: &columnProgress{Result: &columnResult{}}}
	calls := 0
	for i := 0; i < 30 && !p.Columns[0].RowChecked; i++ {
		err := p.batchRowStep(d, items[0], func(args csvObject) ([]csvCatalogTerm, error) {
			q := args["q"].(string)
			return []csvCatalogTerm{testCSVTermDetail(PublishedMatch{SemanticID: "urn:test:" + q}, "PROPERTY", q)}, nil
		}, func(TableWorkOption, TableAssessInput) (TableCandidate, error) {
			calls++
			if calls <= maxStaleProofs {
				return TableCandidate{}, ErrTableAssessBindingStale
			}
			return TableCandidate{TableAssessment: TableAssessment{Verdict: "INCOMPATIBLE"}}, nil
		})
		if err != nil && err != ErrTableAssessBindingStale {
			t.Fatal(err)
		}
		p = restartPipeline(t, p)
	}
	if calls > 8 || p.Journal.CatalogChecks != calls || !p.Columns[0].Truncated || !p.Columns[0].RowChecked {
		t.Fatal("calls", calls, "charged", p.Journal.CatalogChecks)
	}
}

func TestGenericKeyIncomplete(t *testing.T) {
	r := newColumnRun(t, 4, nil, map[string]string{"codice": keyOther})
	if err := r.step(r.reading(3)); err != ErrCSVKeySearch {
		t.Fatal(err)
	}
	r.search()
	s := r.draft.RowClass.Pipeline.Columns[3]
	for _, result := range []columnResult{{State: "INCOMPLETE"}, {Complete: true, More: true}, {Complete: true, Hits: []columnHit{{}}}} {
		s.Batch.Result = &result
		s.Batch.Checked = len(result.Hits)
		s.Truncated = len(result.Hits) > 0
		if choices, _, err := r.draft.meaningChoices(r.items[3], true, nil); err != nil || len(choices) != 0 {
			t.Errorf("generic key authorized for %+v: %v", result, err)
		}
	}
}

func TestRowRankAfterRewording(t *testing.T) {
	s := csvColumnSearch{}
	for n, length := range []int{3, 1, 2, 1} {
		s.Fits = append(s.Fits, csvCatalogFit{Generic: n == 1, Candidate: TableCandidate{Path: make([]string, length)}})
	}
	for _, asked := range []int{0, 1} {
		s.Asked = asked
		fits := s.orderedFits("")
		if len(fits[0].Candidate.Path) != 1 || fits[0].Generic || len(fits[1].Candidate.Path) != 2 || !fits[2].Generic || len(fits[3].Candidate.Path) != 3 {
			t.Fatal(s.Asked, fits)
		}
	}
}

func TestGenericKeyNeedsAnswer(t *testing.T) {
	r := newColumnRun(t, 4, nil, map[string]string{"codice": keyOther})
	if err := r.step(r.reading(3)); err != ErrCSVKeySearch {
		t.Fatal(err)
	}
	p := r.draft.RowClass.Pipeline
	p.endKeySearch("Ricerca non riuscita")
	if cols, err := r.offers(r.reading(3)); err == nil || offeredIRI(cols[3]) != "" {
		t.Fatal("failed search authorized a generic key")
	}
}
