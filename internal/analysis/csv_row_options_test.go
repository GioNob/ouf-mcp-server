package analysis

import (
	"strings"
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
		if !p.Columns[n].RowChecked || len(v.MeaningOptions) != 7 || v.MeaningOptions[0].Label != "specifica" || v.MeaningOptions[3].Label != "Proposta generica · nome" || v.MeaningOptions[4].Label != "Proposta generica · descrizione" {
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
