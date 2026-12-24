package analysis

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestMeaningReviewVocabularyDelivery(t *testing.T) {
	r := cityRun(t, "urn:geo:Office")
	d := &r.store.draft
	d.Start.CSV.MeaningReview = true
	p := newPipeline(*d, time.Now())
	p.Stage = 8
	d.RowClass.Pipeline = p
	for n := 1; n <= 3; n++ {
		item := &r.store.items[n]
		src := item.Search.Sources[0]
		term := src.TermRef
		a := liveAssessment(p.Root, term, r.active)
		h := liveAssessment(addressClass, addressLink, r.active)
		h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], h.Terms[1], h.Terms[0], a.Terms[1]}
		if n == 3 {
			a = cityProof(p.Root, r.active)
		}
		c := TableCandidate{TermRef: term, SubjectRef: p.Root, Path: []string{addressLink, term}, Origin: TableCandidateRef{TermRef: src.Publication.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, p.Root, d.CatalogHash), Transform: tableTarget(n, p.Root, term).Transform}
		c.Transform.ID = "IDENTITY"
		raw, _ := json.Marshal(a)
		if !c.decodeAssessment(raw, d.Start.CSV, n, item.Name, src.Publication, time.Now()) {
			t.Fatal("assessment")
		}
		c.ExpiresAt = time.Now().Add(-time.Hour)
		s := &csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
		s.addFit(c, item.Name, []csvCatalogHop{{addressLink, addressClass}})
		p.Columns[n] = s
		item.Disposition = s.disposition(*item)
	}
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPropose {
			args := previewObject(req.Arguments)
			if args["meaningOffers"] == nil || args["basis"] == nil {
				t.Fatal("wire")
			}
		}
		return send(req)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal("plan", err)
	}
	for range 30 {
		step, err := r.step(nil)
		if err != nil {
			t.Fatal("progress", err)
		}
		if step.State == "VERIFYING" {
			break
		}
		if step.Terms == nil || !step.Terms.Active() {
			t.Fatal("unexpected question", step.State, step.Reasons)
		}
	}
	rev := r.store.rev
	if rev == nil || !rev.validOffers() || r.proposals != 1 || !rev.HasProposals() {
		t.Fatal("missing vocabulary proposal")
	}
	a := rev.MeaningOffers
	if len(a.Columns) != 4 {
		t.Fatal("lost column")
	}
	var id string
	for n := 1; n <= 3; n++ {
		opt := a.Columns[n].Options[0]
		node := previewObject(opt.Nodes[0])["id"].(string)
		if n > 1 && node != id {
			t.Fatal("different prefix")
		}
		id = node
		if previewObject(opt.Evidence[0])["ref"] == p.Columns[n].Fits[0].Candidate.AssessRef {
			t.Fatal("expired receipt")
		}
		if n == 3 && previewObject(opt.Leaf)["codelist"].(csvObject)["node"] != id {
			t.Fatal("unbound vocabulary")
		}
	}
}
func TestMeaningReviewReopen(t *testing.T) {
	d, items, reading := reviewFixture(t)
	prev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.State, prev.OwnerVersion, prev.Reading = "CHANGES_REQUESTED", 9, &reading
	prev.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[1].Name, Comment: "Controlla."}}
	d.CSVState = prev.State
	p := d.RowClass.Pipeline
	old := p.Columns[2]
	prior := p.Columns[1].Fits[0].Candidate
	reopened, done, e := p.reopenMeanings(items, &prev)
	if e != nil || done || p.Columns[2] != old || len(p.Columns[1].Fits) != 0 || !rejectedMeaning(reopened[1].Search.RejectedMeanings, prior.TermRef, prior.Path) {
		t.Fatal("wrong perimeter", e)
	}
	p = restartPipeline(t, p)
	d.RowClass.Pipeline = p
	s := p.Columns[1]
	c := pipelineName(p.Root, "urn:place:other", uuid.NewString())
	c.Origin = prior.Origin
	c.Published = prior.Published
	s.addFit(c, "Altro percorso", nil)
	s.Stage = 8
	changed, err := p.scopedStep(t.Context(), BatchWorker{}, orchestration.Identity{}, "", d, reopened, time.Now().Add(time.Second))
	if err != nil || !slices.Equal(changed, []int{1}) {
		t.Fatal("changed another column", err)
	}
	if _, done, e := p.reopenMeanings(reopened, &prev); e != nil || !done {
		t.Fatal("replayed correction")
	}
	correction := d.WithCSVReviewCorrection(reopened, prev)
	if correction.CSVPlan == nil {
		t.Fatal("missing correction")
	}
	next, err := BuildCSV(d, reopened, *correction.CSVPlan, &prev)
	if err != nil {
		t.Fatal(err)
	}
	for i, col := range next.MeaningOffers.Columns {
		if (Digest(col) == Digest(prev.MeaningOffers.Columns[i])) != (i != 1) {
			t.Fatal("wrong offer", i)
		}
	}
}

func checkMeaningReaders(t *testing.T, d TableDraft, items []TableReviewItem, r CSVReading) {
	b := *d.Start.CSV
	b.Pin.AccessPolicyRef = testPolicy
	d.Start.CSV = &b
	items = slices.Clone(items)
	for i := range items {
		if items[i].Disposition.hasMeaning() {
			items[i].Disposition.Reason = provisionalReason
		}
	}
	control, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal("reader control", err)
	}
	b.MeaningReview = true
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	leaves := previewObject(control.Basis)["plan"].(csvObject)["leaves"].([]any)
	for n, col := range rev.MeaningOffers.Columns {
		leaf := leaves[n].(csvObject)
		if !b.Pin.typedReader(leaf["reader"]) {
			continue
		}
		opt := col.Options[0]
		if len(opt.Evidence) != 3 || previewObject(opt.Evidence[0])["id"] != readerMarker || previewObject(opt.Evidence[0])["ref"] != b.Pin.TypedColumns.Contract {
			t.Fatal("typed evidence incomplete")
		}
		if Digest(previewObject(opt.Leaf)) != Digest(leaf) {
			t.Fatal("typed leaf mismatch")
		}
	}
}

func checkMeaningAutomatic(t *testing.T, d TableDraft, items []TableReviewItem, r CSVReading) {
	b := *d.Start.CSV
	d.Start.CSV = &b
	plain := r
	plain.Fields = nil
	v := items[3]
	r.Fields = map[string]CSVField{v.Name: {Codelist: json.RawMessage(`{"date":"2026-01-01"}`)}}
	control, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal("control", err)
	}
	b.MeaningReview = true
	offered, err := BuildCSV(d, items, plain, nil)
	if err != nil {
		t.Fatal("automatic", err)
	}
	base := previewObject(control.Basis)["plan"].(csvObject)["leaves"].([]any)[3]
	option := offered.MeaningOffers.Columns[3].Options[0]
	if Digest(previewObject(option.Leaf)) != Digest(base) {
		t.Fatal("different automatic vocabulary")
	}
}
