package analysis

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Resume a path-era checkpoint at the read limit. Even there the
// category walk can consume the whole journal and hand off in one step.
func TestPipelineCachedCategoriesAndNationalLevels(t *testing.T) {
	t.Setenv("OUF_MCP_CSV_LINK_MAX_DEPTH", "3")
	d, _, _ := csvFixture(t)
	const root = "urn:loom:Weave"
	const bobbin = "urn:loom:Bobbin"
	const fiber = "urn:loom:Fiber"
	const primary = "urn:loom:z"
	const other = "urn:loom:a"
	d.RowClass.ClassRef = root
	item := TableReviewItem{Name: "filo"}
	items := []TableReviewItem{item}
	p := newPipeline(d, time.Now())
	p.Columns[0] = &csvColumnSearch{Stage: 5, Intent: item.Name}
	p.startColumn(d, item)
	f := p.Journal.Frontier
	f.Seed, f.Head, f.Turns = 1, 2, 17
	f.Queue = append(f.Queue, csvCatalogPath{Class: owlThing}, csvCatalogPath{Class: bobbin})
	link := func(id, label, to string) csvCatalogTerm {
		term := testCSVTermDetail(PublishedMatch{SemanticID: id}, "RELATIONSHIP", label)
		term.Definition.RangeRefs = []string{to}
		return term
	}
	p.Journal.CatalogReads = csvCatalogReadLimit
	p.Journal.CatalogCache = map[string][]csvCatalogTerm{}
	for domain, terms := range map[string][]csvCatalogTerm{
		root:   {link(other, "secondario", bobbin), link(primary, item.Name, bobbin), link("urn:loom:any", "varie", owlThing)},
		bobbin: {link("urn:loom:next", "materiale", fiber)}, fiber: {},
	} {
		probe := csvCatalogProbe{Domain: domain, Query: csvCatalogQuery(domain)}
		p.Journal.CatalogCache[Digest(probe.arguments())] = terms
	}
	p = restartPipeline(t, p)
	if _, err := p.step(t.Context(), BatchWorker{}, orchestration.Identity{}, "", d, items); err != nil {
		t.Fatal(err)
	}
	if p.Stage != 6 || !slices.Equal(p.Dispatch, []int{0}) || p.Walk.Expanded != 3 || p.Journal.CatalogReads != csvCatalogReadLimit || p.Columns[0].Frontier.Turns != 17 || p.Columns[0].Truncated {
		t.Fatal("cached work consumed calls or stalled", p.Stage)
	}
	// National properties use the same incoming links. Neither of the
	// first-level options can suppress the other or pull in the second level.
	p = restartPipeline(t, p)
	items[0].Search.Sources = []TableWorkOption{{RequestID: "request", CandidateID: "candidate", TermRef: "urn:loom:hue", Meaning: &CSVMeaningText{Label: "tinta"}}}
	s := p.Columns[0]
	s.Level, s.Stage = 1, 7
	f = s.Frontier
	p.Journal.Frontier = f
	p.national(items)
	if len(f.Options) != 2 || len(f.Options[0].Path) != 1 || f.Options[0].Path[0].Relation != primary || f.Options[1].Path[0].Relation != other {
		t.Fatal("national alternatives", f.Options)
	}
	for f.Checked < len(f.Options) {
		err := p.assess(items[0], func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			path := in.Target.Path
			return TableCandidate{TermRef: o.TermRef, Path: path, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: path[0], Terms: []CSVTerm{{Role: "ROW_CLASS"}, {Role: "LINK", SemanticID: path[0]}, {Role: "RANGE_CLASS", SemanticID: bobbin}, {Role: "COLUMN"}}}}, nil
		}, d)
		if err != nil {
			t.Fatal(err)
		}
	}
	f.PlanChecked = true
	key := csvCommandKey([]any{"CSV_SHARED_LINK_V1", d.AnalysisID, d.Start.CSV.Pin, root, item.Name})
	p.Relations[key] = nil
	p.Journal.Frontier = nil
	p = restartPipeline(t, p)
	i := orchestration.Identity{Scopes: []string{"ouf.semantic.discovery"}}
	if _, err := p.step(t.Context(), BatchWorker{}, i, "", d, items); err != nil {
		t.Fatal(err)
	}
	if p.Stage != 8 || len(items[0].Disposition.MeaningOptions) != 2 || p.Journal.CatalogChecks != 2 || p.Journal.LinkBudgets[0].Turns != 17 || p.Columns[0].Truncated {
		t.Fatal("national level did not stop or repeated discovery", p.Stage)
	}
}

// With the whole of OntoPiA in the local catalogue the walk has already read
// every link. Only a partial catalogue asks the mirror to fill the gap.
func TestPipelineLocalLinksSkipMirror(t *testing.T) {
	for _, local := range []bool{false, true} {
		t.Setenv("OUF_ANALYSIS_ROW_MODEL_ENABLED", "true")
		t.Setenv(manifest.RowModelV2Setting, "true")
		t.Setenv(manifest.CSVMissingTermsSetting, "true")
		t.Setenv(manifest.CSVLocalLinksSetting, map[bool]string{true: "true", false: "false"}[local])
		d, _, _ := csvFixture(t)
		d.RowClass.ClassRef = "urn:loom:Weave"
		item := TableReviewItem{Name: "filo", Disposition: TableDisposition{Kind: "OPEN"}}
		p := newPipeline(d, time.Now())
		s := &csvColumnSearch{Stage: 7, Intent: item.Name}
		p.Columns[0] = s
		p.startColumn(d, item)
		s.Frontier = p.Journal.Frontier
		s.Frontier.PlanChecked = true
		s.Frontier.Gaps = []csvCatalogOption{{Path: []csvCatalogHop{{}}, Property: TableWorkOption{TermRef: "urn:loom:hue"}}}
		_, err := p.step(t.Context(), BatchWorker{}, orchestration.Identity{}, "", d, []TableReviewItem{item})
		if !local && err != ErrScope {
			t.Fatal("partial catalogue did not ask the mirror", err)
		}
		if local && (err != nil || p.Pending()) {
			t.Fatal("complete catalogue asked the mirror", err, p.Stage)
		}
	}
}

// The walk of the graph also tells why the best proposal was refused, with the
// words of Semantic. It ends on the column and reaches the chat.
func TestPipelineGraphKeepsTheRefusal(t *testing.T) {
	const root, bobbin = "urn:loom:Weave", "urn:loom:Bobbin"
	unsupported := TableAssessment{Verdict: "INSUFFICIENT_EVIDENCE", ReasonCodes: []string{"DATATYPE_RANGE_UNSUPPORTED"}}
	unknown := TableAssessment{Verdict: "MISFIT", ReasonCodes: []string{"SOMETHING_ELSE"}}
	fit := TableAssessment{Verdict: "FIT"}
	const cause = "usa un tipo di dato che OUF non sa ancora verificare"
	for name, c := range map[string]struct {
		answers      []TableAssessment
		code, reason string
	}{
		"known cause":      {[]TableAssessment{unsupported, unknown}, "DATATYPE_RANGE_UNSUPPORTED", cause},
		"unknown cause":    {[]TableAssessment{unknown, unknown}, NoFitCandidate, "non è compatibile con la colonna"},
		"another proposal": {[]TableAssessment{unsupported, fit}, CSVMeaningRequired, ""},
	} {
		d, _, _ := csvFixture(t)
		d.RowClass.ClassRef = root
		item := TableReviewItem{Name: "filo", Disposition: TableDisposition{Kind: "OPEN"}}
		items := []TableReviewItem{item}
		p := newPipeline(d, time.Now())
		s := &csvColumnSearch{Stage: 7, Level: 1, Intent: item.Name}
		p.Columns[0] = s
		p.startColumn(d, item)
		s.Frontier = p.Journal.Frontier
		f := s.Frontier
		f.PlanChecked = true
		for _, link := range []string{"urn:loom:z", "urn:loom:a"} {
			f.Options = append(f.Options, csvCatalogOption{Path: []csvCatalogHop{{Relation: link, Class: bobbin}},
				Property: TableWorkOption{RequestID: "request", CandidateID: "candidate", TermRef: "urn:loom:hue", Meaning: &CSVMeaningText{Label: "tinta"}}})
		}
		for f.Checked < len(f.Options) {
			answer := c.answers[f.Checked]
			err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
				path := in.Target.Path
				answer.AssessRef = path[0]
				if answer.Verdict == "FIT" {
					answer.Terms = []CSVTerm{{Role: "ROW_CLASS"}, {Role: "LINK", SemanticID: path[0]}, {Role: "RANGE_CLASS", SemanticID: bobbin}, {Role: "COLUMN"}}
				}
				return TableCandidate{TermRef: o.TermRef, Path: path, TableAssessment: answer}, nil
			}, d)
			if err != nil {
				t.Fatal(name, err)
			}
		}
		// The cause survives a restart, up to the last step of the search.
		p.Relations[csvCommandKey([]any{"CSV_SHARED_LINK_V1", d.AnalysisID, d.Start.CSV.Pin, root, item.Name})] = nil
		p.Journal.Frontier = nil
		p = restartPipeline(t, p)
		if _, err := p.step(t.Context(), BatchWorker{}, orchestration.Identity{Scopes: []string{"ouf.semantic.discovery"}}, "", d, items); err != nil {
			t.Fatal(name, err)
		}
		v := items[0].Disposition
		if p.Stage != 8 || v.ReasonCode != c.code || !strings.HasSuffix(v.Reason, c.reason) {
			t.Errorf("%s: stage %d, %s %q", name, p.Stage, v.ReasonCode, v.Reason)
			continue
		}
		d.RowClass.Pipeline = p
		if told := d.Refusals(items); (c.reason != "") != (len(told) == 1 && strings.HasSuffix(told[0].Refusal, c.reason)) {
			t.Errorf("%s: the chat is told %+v", name, told)
		}
	}
}
