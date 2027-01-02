package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestPipelineGuards(t *testing.T) {
	run := newLinkedRun(t, linkedWorlds()["evento"], true)
	run.store.draft.RowClass.Pipeline = &CSVPipeline{Stage: 6}
	if _, err := run.step(run.cmd); err != ErrConflict || run.store.draft.Terms != nil {
		t.Errorf("started terms before search finished: %v", err)
	}
	d, items, r := csvFixture(t)
	d.RowClass.Pipeline = &CSVPipeline{Stage: 5}
	if _, err := BuildCSV(d, items, r, nil); err != ErrConflict {
		t.Errorf("built pending plan: %v", err)
	}
	d.RowClass.Pipeline.Stage = 8
	pub := items[0].Disposition.Publication
	c := TableCandidate{TermRef: pub.SemanticID, Path: []string{pub.SemanticID}, Origin: TableCandidateRef{TermRef: pub.RevisionID}, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:proof"}}
	m := meaningText("numero socio", "Identifica un abbonamento storico")
	d.Items = []TableItem{{Name: m.Label, Sources: []TableWorkOption{{TermRef: c.TermRef, Publication: pub, Meaning: &m}}, Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &c, ReasonCode: CSVMeaningLookup}}}
	d.lookupMeanings(nil, nil)
	v := d.Items[0].Disposition
	if v.ReasonCode != CSVMeaningRequired || !v.NeedsMeaning() {
		t.Error("label confirmed without consent")
	}
	hidden := pipelineName(d.RowClass.ClassRef, "urn:club:branch", "urn:hidden")
	v.Alternatives = append(v.Alternatives, hidden)
	if _, ok := v.ChooseMeaning(TableWorkState{Assessments: []TableCandidate{hidden}}, nil, TableChange{Action: "ADOPT", AssessRef: hidden.AssessRef, Reason: "Confermo"}, time.Now()); ok {
		t.Error("an assessment outside the offer was accepted")
	}
	v.ReasonCode, v.Reason = csvLabelMatch, "Etichetta identica"
	items[0].Disposition = v
	if !pendingMeaning(items) {
		t.Error("legacy label granted consent")
	}
}

func pipelineName(root, link, ref string) TableCandidate {
	const term = "urn:atlas:name"
	a := liveAssessment(root, term, nil)
	a.AssessRef = ref
	path := []string{term}
	if link != "" {
		hop := liveAssessment("urn:atlas:Town", link, nil)
		hop.Terms[1].Role, hop.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], hop.Terms[1], hop.Terms[0], a.Terms[1]}
		path = []string{link, term}
	}
	return TableCandidate{SubjectRef: root, TermRef: term, Path: path, TableAssessment: a, Origin: TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}}
}

func TestPipelineNodes(t *testing.T) {
	for _, root := range []string{"urn:art:Gallery", "urn:rail:Station"} {
		d := TableDraft{RowClass: TableRowClass{ClassRef: root}}
		items := []TableReviewItem{{Name: "titolo"}, {Ordinal: 1, Name: "sede"}, {Ordinal: 2, Name: "località"}}
		for n := range items {
			s := csvColumnSearch{}
			if n < 2 {
				s.addFit(pipelineName(root, "", fmt.Sprint("direct", n)), "nome", nil)
			}
			if n > 0 {
				s.addFit(pipelineName(root, "urn:atlas:in", fmt.Sprint("linked", n)), "luogo → nome", nil)
			}
			items[n].Disposition = s.disposition(items[n])
		}
		reading, items := d.CSVProperties(items, nil)
		for n, ref := range []string{"direct0", "linked1", "linked2"} {
			v, ok := items[n].Disposition.ChooseMeaning(items[n].Search, nil, TableChange{Action: "ADOPT", AssessRef: ref, Reason: "Confermo"}, time.Now())
			if !ok {
				t.Fatal("choice", n)
			}
			pair := reading.PropertyConflict(items, n, v)
			if n < 2 && pair != nil || n == 2 && (len(pair) != 2 || pair[0].Name != "sede" || pair[1].Name != "località") {
				t.Errorf("%s column %d: %v", root, n, pair)
			}
			if n == 0 {
				items[0].Disposition = v
				d.Items = []TableItem{{Name: "sede", Ordinal: 1, Disposition: items[1].Disposition}}
				d.FilterCSVProperties(items, nil)
				opts := d.Items[0].Disposition.MeaningOptions
				if len(opts) != 1 || opts[0].AssessRef != "linked1" {
					t.Errorf("filtered distinct object: %v", opts)
				}
			}
			items[n].Disposition = v
		}
	}
}

type pipelineStore struct{ *liveStore }

func (s pipelineStore) SaveCSVMeanings(_ context.Context, _ Scope, _ string, d TableDraft, changed []int) error {
	for _, item := range d.Items {
		if slices.Contains(changed, item.Ordinal) {
			s.items[item.Ordinal].Disposition = item.Disposition
		}
	}
	if replacement := d.CSVReplacement; replacement != nil && replacement.ConfirmedKey != nil {
		s.draft.ConfirmedKey = replacement.ConfirmedKey
	}
	s.draft.RowClass = d.RowClass
	s.draft.Revision++
	return nil
}

func TestPipelineWideDraft(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, i, ctx := interactiveCSV(t)
	p := newPipeline(d, time.Now())
	p.Stage = 6
	d.RowClass.Pipeline = p
	store := pipelineStore{&liveStore{draft: d}}
	coord := Coordinator{Store: store, Manifest: snap, Service: &orchestration.Service{}}
	for n := range 43 {
		c := pipelineName(p.Root, "", uuid.NewString())
		name := fmt.Sprintf("campo numero %d", n)
		m := meaningText(name, "Descrizione del campo")
		src := TableWorkOption{TermRef: c.TermRef, RequestID: c.Origin.RequestID, CandidateID: c.Origin.CandidateID, Meaning: &m}
		item := TableReviewItem{
			Ordinal: n, Name: name,
			Search:      TableWorkState{PublishedSearch: true, RequestID: c.Origin.RequestID, Sources: []TableWorkOption{src}},
			Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &c, ReasonCode: CSVMeaningLookup},
		}
		if n < 17 {
			item.Disposition = csvChoice(c, nil, nil, m, CSVMeaningRequired, "")
		}
		store.items = append(store.items, item)
		p.Columns[n] = &csvColumnSearch{Stage: 6, Intent: csvIntent(item)}
	}
	for remaining := 26; remaining > 0; {
		changed, err := coord.AdvanceCSVSearch(ctx, i, "", store.draft)
		left := 0
		for _, item := range store.items {
			if item.Disposition.ReasonCode == CSVMeaningLookup {
				left++
			}
		}
		if err != nil || !changed || left >= remaining {
			t.Fatalf("no progress at %d: %v", left, err)
		}
		remaining = left
		store.draft.RowClass.Pipeline = restartPipeline(t, store.draft.RowClass.Pipeline)
	}
	p = store.draft.RowClass.Pipeline
	changed, err := p.step(ctx, BatchWorker{}, i, "", store.draft, store.items)
	if err != nil || p.Pending() || len(changed) != len(store.items) {
		t.Fatal("incomplete collective offer", p.Stage, len(changed), err)
	}
	for _, item := range store.items {
		if item.Disposition.ReasonCode != CSVMeaningRequired || len(item.Disposition.MeaningOptions) != 1 {
			t.Fatal("missing confirmation", item.Ordinal)
		}
	}
}

func TestPipelineReformulatePath(t *testing.T) {
	d, items, _ := csvFixture(t)
	item := items[0]
	root := d.RowClass.ClassRef
	rejected := pipelineName(root, "urn:atlas:from", "old")
	alternative := pipelineName(root, "urn:atlas:to", "new")
	// The first and last class and the property are identical. Only the
	// link differs. Reload the decision before national discovery.
	now := time.Now()
	state := TableWorkState{Started: now, Intent: "origine", PublishedSearch: true}
	out := TableChangeOutcome{Status: "RECORDED"}
	state = state.CSVReformulate("origine", "destinazione", now, &out)
	if state.Stage != BatchPublished || out.Status != "RECORDED" {
		t.Fatal(out)
	}
	p := newPipeline(d, now)
	col := &csvColumnSearch{Stage: 8, Reached: 4, Intent: state.Intent}
	p.Columns[0] = col
	col.addFit(rejected, "origine", nil)
	if !p.Reject(0, &state, col.disposition(item)) {
		t.Fatal("refusal")
	}
	raw, err := json.Marshal(state)
	if err != nil || json.Unmarshal(raw, &item.Search) != nil {
		t.Fatal("checkpoint")
	}
	item.Search.Assessments = []TableCandidate{rejected, alternative}
	if _, ok := (CSVTerms{}).SelectFIT(item.Search, item.Ordinal, rejected.AssessRef, now); ok {
		t.Error("stored assessment bypassed refusal")
	}
	if _, ok := (CSVTerms{}).SelectFIT(item.Search, item.Ordinal, alternative.AssessRef, now); !ok {
		t.Error("refusal hid a distinct path")
	}
	item.Search.Sources = []TableWorkOption{{TermRef: alternative.TermRef, RequestID: uuid.NewString(), CandidateID: uuid.NewString(), Meaning: &CSVMeaningText{Label: "nome"}}}
	p = restartPipeline(t, p)
	p.startColumn(d, item)
	f := p.Journal.Frontier
	for _, c := range []TableCandidate{rejected, alternative} {
		f.Queue = append(f.Queue, csvCatalogPath{Class: c.Terms[2].SemanticID, Hops: []csvCatalogHop{{c.Path[0], c.Terms[2].SemanticID}}})
	}
	p.national([]TableReviewItem{item})
	for f.Checked < len(f.Options) {
		err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			if !slices.Equal(in.Target.Path, alternative.Path) {
				t.Fatalf("retried refused path %v", in.Target.Path)
			}
			return alternative, nil
		}, d)
		if err != nil {
			t.Fatal(err)
		}
	}
	v := p.Columns[0].disposition(item)
	if len(v.MeaningOptions) != 1 || v.MeaningOptions[0].AssessRef != alternative.AssessRef {
		t.Fatal("missing alternative", v.MeaningOptions)
	}
}

func TestPipelineFreshPath(t *testing.T) {
	const root = "urn:art:Gallery"
	direct := pipelineName(root, "", "row")
	linked := pipelineName(root, "urn:atlas:in", "town")
	items := []TableReviewItem{
		{Name: "titolo", Disposition: csvChoice(direct, nil, nil, meaningText("nome", ""), CSVMeaningChosen, "Confermo")},
		{Ordinal: 1, Name: "località", Disposition: TableDisposition{Kind: "OPEN"}},
	}
	j := CSVTerms{Stage: "ASSESS", Index: 1}
	j.acceptProperty(items, 1, linked)
	if j.Repeated != nil {
		t.Errorf("fresh FIT compared on the old object: %v", j.Repeated)
	}
	j.Linked = map[int]TableCandidate{0: linked}
	if v := j.withLinked(items)[0].Disposition; !v.NeedsMeaning() || !slices.Equal(v.Preferred.Path, linked.Path) {
		t.Error("old choice transferred to an unseen path")
	}
}

func TestPipelineEmptyCheckpoint(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, i, ctx := interactiveCSV(t)
	d.RowClass.Pipeline = newPipeline(d, time.Now())
	store := pipelineStore{&liveStore{draft: d, items: []TableReviewItem{{Name: "note", Disposition: TableDisposition{Kind: "EXCLUDE"}}}}}
	c := Coordinator{Store: store, Manifest: snap, Service: &orchestration.Service{}}
	changed, err := c.AdvanceCSVSearch(ctx, i, "", store.draft)
	if err != nil || !changed || store.draft.RowClass.Pipeline.Pending() {
		t.Fatal("pending checkpoint with no work left", changed, err)
	}
}

func TestPipelineSeedAndRejection(t *testing.T) {
	for _, root := range []string{"urn:art:Gallery", "urn:rail:Station"} {
		d, items, _ := csvFixture(t)
		d.RowClass.ClassRef = root
		item := items[0]
		item.Name = "recapito"
		p := newPipeline(d, time.Now())
		s := &csvColumnSearch{Stage: 8, Reached: 4, Intent: item.Name}
		p.Columns[0] = s
		direct := pipelineName(root, "", "direct")
		s.addFit(direct, "nome", nil)
		v := s.disposition(item)
		if !p.Reject(0, &item.Search, v) {
			t.Fatal("reject")
		}
		item.Disposition = v
		if s.direct(d, item) || len(s.Fits) > 0 {
			t.Fatal("direct path returned")
		}
		p.startColumn(d, item)
		const universal = "http://www.w3.org/2002/07/owl#Thing"
		term := func(id, kind, label, domain, target string) csvCatalogTerm {
			x := testCSVTermDetail(PublishedMatch{SemanticID: id}, kind, label)
			x.Definition.DomainRefs = []string{domain}
			if target != "" {
				x.Definition.RangeRefs = []string{target}
			}
			return x
		}
		search := func(a csvObject) ([]csvCatalogTerm, error) {
			switch {
			case a["domain"] == nil:
				return []csvCatalogTerm{term("urn:atlas:at", "RELATIONSHIP", "recapito", universal, "urn:atlas:Address"), term(direct.TermRef, "PROPERTY", "nome", universal, "")}, nil
			case a["domain"] == "urn:atlas:Address":
				return []csvCatalogTerm{term("urn:atlas:text", "PROPERTY", "testo completo", "urn:atlas:Address", ""), term("urn:atlas:in", "PROPERTY", "località", "urn:atlas:Address", "urn:atlas:Town")}, nil
			}
			return nil, nil
		}
		f := p.Journal.Frontier
		for range 64 {
			if f.Seed > 0 && f.Head >= len(f.Queue) {
				break
			}
			if err := p.local(item, search); err != nil {
				t.Fatal(err)
			}
		}
		for _, want := range [][]string{{"urn:atlas:at", "urn:atlas:text"}, {"urn:atlas:at", "urn:atlas:in", direct.TermRef}} {
			if !slices.ContainsFunc(f.Options, func(o csvCatalogOption) bool {
				var path []string
				for _, h := range o.Path {
					path = append(path, h.Relation)
				}
				return slices.Equal(append(path, o.Property.TermRef), want)
			}) {
				t.Errorf("%s missing path %v", root, want)
			}
		}
	}
}
