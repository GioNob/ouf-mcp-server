package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"testing"
	"time"
)

func restartPipeline(t *testing.T, p *CSVPipeline) *CSVPipeline {
	t.Helper()
	raw, e := json.Marshal(p)
	if e != nil {
		t.Fatal(e)
	}
	var restored CSVPipeline
	if e = json.Unmarshal(raw, &restored); e != nil {
		t.Fatal(e)
	}
	return &restored
}

func TestD179SharedReads(t *testing.T) {
	d, _, _ := csvFixture(t)
	d.RowClass.ClassRef = "urn:music:Concert"
	p := newPipeline(d, time.Now())
	reads, seeds := 0, 0
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		if a["domain"] == nil {
			seeds++
			return nil, nil
		}
		reads++
		if a["domain"] != d.RowClass.ClassRef {
			return nil, nil
		}
		edge := csvCatalogTerm{SemanticID: "urn:music:venue", ArtifactType: "RELATIONSHIP", Label: map[string]string{"it": "si svolge in"}}
		edge.Definition.RangeRefs = []string{"urn:music:Hall"}
		return []csvCatalogTerm{edge}, nil
	}
	for n := range 60 {
		item := TableReviewItem{Ordinal: n, Name: fmt.Sprintf("campo %d", n)}
		p.Columns[n] = &csvColumnSearch{Intent: item.Name, Stage: 5}
		p.startColumn(d, item)
		for k := range 3 {
			if err := p.local(item, search); err != nil {
				t.Fatal(k, err)
			}
			p = restartPipeline(t, p)
		}
		if len(p.Journal.Frontier.Queue) != 2 {
			t.Fatal("missing edge")
		}
		p.Journal.discardFrontier()
	}
	if reads != 2 || seeds != 60 {
		t.Fatal(reads, seeds)
	}
}

func TestD179NoMatchRestart(t *testing.T) {
	d, items, _ := csvFixture(t)
	p := newPipeline(d, time.Now())
	item := items[0]
	item.Disposition = TableDisposition{Kind: "OPEN"}
	p.Columns[0] = &csvColumnSearch{Intent: "fuori catalogo", Stage: 5}
	p.startColumn(d, item)
	if err := p.local(item, func(csvObject) ([]csvCatalogTerm, error) { return nil, ErrUnavailable }); err != ErrUnavailable {
		t.Fatal(err)
	}
	p = restartPipeline(t, p)
	if p.Journal.Frontier.Seed != 0 || p.Journal.CatalogReads != 0 {
		t.Fatal("outage consumed result")
	}
	for range 2 {
		if e := p.local(item, func(csvObject) ([]csvCatalogTerm, error) { return nil, nil }); e != nil {
			t.Fatal(e)
		}
	}
	cols := []TableReviewItem{item}
	for turn := range 8 {
		p = restartPipeline(t, p)
		_, err := p.step(context.Background(), BatchWorker{}, orchestration.Identity{}, "", d, cols)
		if err != nil {
			t.Fatal(turn, err)
		}
		if len(p.Dispatch) > 0 {
			cols[0].Search.RequestID = "national"
		}
		if !p.Pending() {
			break
		}
	}
	if stage, cause := p.Outcome(0); stage != 7 || cause == "" || p.Pending() || cols[0].Disposition.Kind != "OPEN" {
		t.Fatal(stage, cause, p.Stage)
	}
}

func TestD179TwoFieldsOneObject(t *testing.T) {
	d, items, r := csvFixture(t)
	items = items[:2]
	d.RowClass.ClassRef = "urn:marine:Voyage"
	for n, item := range items {
		p := newPipeline(d, time.Now())
		p.Columns[n] = &csvColumnSearch{Intent: item.Name, Stage: 7}
		p.startColumn(d, item)
		j := &p.Journal
		j.CatalogLabels["urn:marine:arrivesAt"] = "arriva al porto"
		term := fmt.Sprintf("urn:marine:field%d", n)
		j.CatalogLabels[term] = item.Name
		j.addCatalogOption([]csvCatalogHop{{"urn:marine:arrivesAt", "urn:marine:Port"}}, TableWorkOption{TermRef: term, RequestID: "source", CandidateID: "candidate"}, 0)
		assess := func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			if len(in.Target.Path) != 2 || in.Target.Path[0] != "urn:marine:arrivesAt" {
				t.Fatal(in)
			}
			return TableCandidate{SubjectRef: d.RowClass.ClassRef, TermRef: o.TermRef, Path: in.Target.Path, Origin: in.Candidate, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "proof", Terms: []CSVTerm{{Role: "ROW_CLASS"}, {Role: "LINK", SemanticID: in.Target.Path[0]}, {Role: "RANGE_CLASS", SemanticID: "urn:marine:Port"}, {Role: "COLUMN"}}}}, nil
		}
		if e := p.assess(item, assess, d); e != nil {
			t.Fatal(e)
		}
		p = restartPipeline(t, p)
		v := p.Columns[n].disposition(item)
		if len(v.MeaningOptions) != 1 || v.MeaningOptions[0].Label != "arriva al porto → "+item.Name {
			t.Fatal(v)
		}
		v, ok := v.ChooseMeaning(TableWorkState{}, nil, TableChange{Action: "ADOPT", AssessRef: "proof", Reason: "confermato"}, time.Now())
		if !ok {
			t.Fatal("selection")
		}
		items[n].Disposition = v
	}
	if e := r.applyCSVPaths(items); e != nil {
		t.Fatal(e)
	}
	model, e := r.catalogModel(d.RowClass.ClassRef)
	if e != nil || len(model.Plan.Nodes) != 1 || r.Fields[items[0].Name].Node != r.Fields[items[1].Name].Node {
		t.Fatal(model.Plan.Nodes, e)
	}
}

func TestD179CollectSharedRelation(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, r := csvFixture(t)
	items = items[:2]
	root := d.RowClass.ClassRef
	pub := PublishedMatch{SemanticID: root, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
	d.RowClass.Candidates = []TableClassCandidate{{ClassRef: root, Published: publicationJSON(pub), Publication: &pub, Definition: json.RawMessage(`{"text":"Viaggio"}`)}}
	d.RowClass.Pipeline = &CSVPipeline{Stage: 8}
	for n := range items {
		leaf := fmt.Sprintf("urn:marine:field%d", n)
		a := liveAssessment(root, leaf, map[string]PublishedMatch{root: pub})
		hop := CSVTerm{Role: "LINK", ArtifactType: "RELATIONSHIP", SemanticID: "urn:marine:arrivesAt", Published: json.RawMessage("null"), AssessRef: uuid.NewString(), BindingHash: Digest("arrives")}
		cl := CSVTerm{Role: "RANGE_CLASS", ArtifactType: "CLASS", SemanticID: "urn:marine:Port", Published: json.RawMessage("null"), AssessRef: uuid.NewString(), BindingHash: Digest("port")}
		a.Terms = []CSVTerm{a.Terms[0], hop, cl, a.Terms[1]}
		c := TableCandidate{TermRef: leaf, SubjectRef: root, Path: []string{hop.SemanticID, leaf}, Origin: TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash), TableAssessment: a}
		items[n].Disposition = csvChoice(c, nil, nil, meaningText(items[n].Name, ""), CSVMeaningChosen, "confermato")
	}
	if e := r.applyCSVPaths(items); e != nil {
		t.Fatal(e)
	}
	j, e := collectCSVTerms(d, items, CSVCommand{Reading: r})
	if e != nil || j.Batches() != 1 || len(j.Missing) != 4 || j.ClassReview {
		t.Fatal(e, j)
	}
	for _, term := range j.Missing {
		if term.Role != "COLUMN" && len(term.Ordinals) != 2 {
			t.Fatal(term)
		}
	}
}

func TestD179SeparateReviews(t *testing.T) {
	d, _, _ := csvFixture(t)
	d.RowClass.Pipeline = &CSVPipeline{Stage: 8}
	class := CSVTermUse{CSVTerm: CSVTerm{Role: "ROW_CLASS", SemanticID: d.RowClass.ClassRef}}
	field := CSVTermUse{CSVTerm: CSVTerm{Role: "COLUMN", SemanticID: "urn:test:p"}}
	link := CSVTermUse{CSVTerm: CSVTerm{Role: "LINK", SemanticID: "urn:test:link"}}
	j := CSVTerms{Stage: "REVIEW", Limit: 100, Missing: []CSVTermUse{field, class, link}, Added: 1}
	j.partitionReview(d)
	if !j.ClassReview || len(j.Missing) != 1 || j.Missing[0].Role != "ROW_CLASS" {
		t.Fatal(j.Missing)
	}
	j = reloadTerms(t, j)
	j.Missing[0].Approved = true
	j.transitionTerms(approvedBatch)
	if j.Stage != "PIN" || !j.AwaitPin || !j.Renew || len(j.PreviousApprovals) != 1 || j.Added != 0 || j.Submitted != 0 {
		t.Fatal(j)
	}
	j.Missing = []CSVTermUse{field, link}
	j.partitionReview(d)
	if j.ClassReview || len(j.Missing) != 2 || j.Batches() != 1 {
		t.Fatal(j)
	}
}

func TestD179RejectionAndAlternatives(t *testing.T) {
	p := &CSVPipeline{Stage: 8, Columns: map[int]*csvColumnSearch{}}
	for n := range 2 {
		s := &csvColumnSearch{Stage: 8, Reached: 4}
		p.Columns[n] = s
		c := TableCandidate{TermRef: "urn:music:title", Path: []string{"urn:music:title"}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "proof"}}
		s.addFit(c, "titolo", nil)
		v := s.disposition(TableReviewItem{})
		state := TableWorkState{}
		if !p.Reject(n, &state, v) || s.Stage != 5 || len(s.Fits) != 0 || len(state.RejectedMeanings) != 1 {
			t.Fatal(s, state)
		}
	}
	p = restartPipeline(t, p)
	if p.Stage != 5 {
		t.Fatal(p.Stage)
	}
	s := p.Columns[0]
	for _, rel := range []string{"urn:music:debut", "urn:music:encore"} {
		s.addFit(TableCandidate{TermRef: "urn:music:venue", Path: []string{rel, "urn:music:venue"}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: rel}}, rel, nil)
	}
	s.addFit(TableCandidate{TermRef: "urn:music:venue", Path: []string{"urn:music:venue"}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "direct"}}, "sala", nil)
	v := s.disposition(TableReviewItem{})
	if len(v.MeaningOptions) != 3 || len(v.Alternatives) != 2 {
		t.Fatal(v)
	}
}

func TestD179Pause(t *testing.T) {
	for stage := 1; stage <= 8; stage++ {
		now := time.Now().UTC()
		p := &CSVPipeline{Stage: stage, Retry: CSVMeaningRetry{Started: now, Deadline: now.Add(24 * time.Hour)}}
		floor := now.Add(3 * time.Hour)
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: floor})
		p.Retry.pause(decision)
		p = restartPipeline(t, p)
		if p.Stage != stage || p.Retry.Due.Before(floor) || p.Retry.Stop != "" || p.Retry.Attempts != 1 {
			t.Fatal(stage, p.Retry)
		}
		p.Retry.Attempts = MaxRetryAttempts - 1
		p.Retry.pause(decision)
		p = restartPipeline(t, p)
		if p.Retry.Stop != "" || p.Retry.Due.Before(floor) || p.Retry.Attempts != MaxRetryAttempts {
			t.Fatal(stage, p.Retry)
		}
	}
}

func TestD179Transitions(t *testing.T) {
	for _, tc := range []struct {
		from int
		fit  bool
		want int
	}{
		{1, false, 2}, {1, true, 4}, {2, true, 3}, {2, false, 0}, {3, true, 4}, {3, false, 2},
		{4, true, 8}, {4, false, 5}, {5, true, 6}, {5, false, 6}, {6, true, 8}, {6, false, 7}, {7, true, 8}, {7, false, 8}, {8, false, 5}, {8, true, 0},
	} {
		if got := csvNextStage(tc.from, tc.fit); got != tc.want {
			t.Errorf("%+v => %d", tc, got)
		}
	}
}
