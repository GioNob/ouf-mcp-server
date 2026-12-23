package analysis

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	addressClass = "urn:geo:Address"
	addressLink  = "urn:geo:hasAddress"
	cityProperty = "urn:geo:hasCity"
	cityRange    = "urn:geo:City"
)

func cityProof(root string, active map[string]PublishedMatch) TableAssessment {
	a := liveAssessment(root, cityProperty, active)
	if root != addressClass {
		h := liveAssessment(addressClass, addressLink, active)
		h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], h.Terms[1], h.Terms[0], a.Terms[1]}
	}
	a.Evidence = []json.RawMessage{json.RawMessage(`{"code":"CODELIST_RESOLUTION_REQUIRED","ordinal":3,"details":{"propertyIri":"urn:geo:hasCity","schemes":[{"rangeIri":"urn:geo:City","schemeIri":"urn:geo:cities","label":"Comuni"}],"truncated":false}}`)}
	return a
}

func cityRun(t *testing.T, root string) *linkedRun {
	t.Helper()
	t.Setenv(manifest.CodelistSetting, "true")
	w := linkedWorld{root: root, key: "urn:geo:key"}
	for n, p := range []string{"urn:geo:fullAddress", "urn:geo:postCode", cityProperty} {
		w.columns = append(w.columns, linkedColumn{[]string{"indirizzo", "CAP", "Comune"}[n], addressLink, addressClass, []string{p}, []string{p}})
	}
	r := newLinkedRun(t, w, true)
	b := r.store.draft.Start.CSV
	pin := &b.Pin
	pin.Extensions = []string{"ouf.codelist.v1"}
	pin.FileHash, pin.SharedLists, pin.Points, pin.Generation = "", nil, nil, "urn:release"
	src := previewObject(b.Source)
	delete(src["observed"].(csvObject), "fileHash")
	for _, col := range src["projection"].(csvObject)["columns"].(csvObject) {
		delete(col.(csvObject), "description")
	}
	for _, col := range src["observed"].(csvObject)["columns"].(csvObject) {
		delete(col.(csvObject), "frequencies")
		delete(col.(csvObject), "frequenciesHash")
	}
	b.Source, _ = json.Marshal(src)
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	original := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPin {
			raw, _ := json.Marshal(pin)
			obj := previewObject(raw)
			for _, key := range []string{"fileHash", "sharedLists", "points"} {
				delete(obj, key)
			}
			return liveResponse(obj), nil
		}
		return original(req)
	}
	r.refuse = func(term string) *orchestration.GatewayResponse {
		if term == cityProperty {
			v := liveResponse(cityProof(root, r.active))
			return &v
		}
		if root == addressClass {
			v := liveResponse(liveAssessment(root, term, r.active))
			return &v
		}
		return nil
	}
	r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	return r
}

func TestD181VocabularyPlan(t *testing.T) {
	for _, root := range []string{"urn:geo:Office", addressClass} {
		t.Run(root, func(t *testing.T) {
			r := cityRun(t, root)
			d, items := &r.store.draft, r.store.items
			p := newPipeline(*d, time.Now())
			p.Stage = 8
			for n := 1; n <= 3; n++ {
				item := &items[n]
				src := item.Search.Sources[0]
				term := src.TermRef
				a := liveAssessment(root, term, r.active)
				path := []string{term}
				if root != addressClass {
					path = []string{addressLink, term}
					h := liveAssessment(addressClass, addressLink, r.active)
					h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
					a.Terms = []CSVTerm{a.Terms[0], h.Terms[1], h.Terms[0], a.Terms[1]}
				}
				if n == 3 {
					a = cityProof(root, r.active)
				}
				c := TableCandidate{TermRef: term, SubjectRef: root, Path: path, Origin: TableCandidateRef{TermRef: src.Publication.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash), Transform: tableTarget(n, root, term).Transform}
				c.Transform.ID = "IDENTITY"
				raw, _ := json.Marshal(a)
				if !c.decodeAssessment(raw, d.Start.CSV, n, item.Name, src.Publication, time.Now()) || n == 3 && !c.requiresCodelist() {
					t.Fatalf("missing offer at %d: %s", n, c.Verdict)
				}
				s := &csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
				p.Columns[n] = s
				if root == addressClass {
					item.Disposition = csvChoice(c, src.Publication, nil, meaningText(item.Name, ""), CSVMeaningRequired, "")
					s.direct(*d, *item)
				} else {
					s.addFit(c, item.Name, []csvCatalogHop{{addressLink, addressClass}})
				}
				p = restartPipeline(t, p)
				v := p.Columns[n].disposition(*item)
				if v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 {
					t.Fatal("not in collective question", n, v.Reason)
				}
				var ok bool
				item.Disposition, ok = v.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: c.AssessRef, Reason: "Confermo il significato."}, time.Now())
				if !ok {
					t.Fatal("meaning", n)
				}
			}
			d.RowClass.Pipeline = p
			old := items[3].Disposition.Preferred
			old.ExpiresAt = time.Now().Add(-time.Hour)
			j := r.assess(t, r.cmd)
			if j.Stage != "READY" {
				t.Fatal(j.Stage, j.Reason, r.paths)
			}
			if len(r.cmd.Reading.Fields) != 0 {
				t.Fatal("changed submitted command")
			}
			requireMeaningDelivery(t, r, 1)
			rev := r.store.rev
			if !rev.HasProposals() || len(rev.CodelistSummaries) != 0 || rev.State != "VERIFYING" {
				t.Fatal("premature coverage", rev.State)
			}
			var model RowModel
			if json.Unmarshal(rev.Basis, &model) != nil || model.validateProjection() != nil {
				t.Fatal("model")
			}
			node := "record"
			if root != addressClass {
				if len(model.Plan.Nodes) != 1 {
					t.Fatal("invented object", model.Plan.Nodes)
				}
				node = model.Plan.Nodes[0].ID
				if !catalogHopsMatch(model.Paths[node], []csvCatalogHop{{addressLink, addressClass}}, true) {
					t.Fatal("path")
				}
			} else if len(model.Plan.Nodes) != 0 {
				t.Fatal("redundant hop")
			}
			for _, l := range model.Plan.Leaves[1:] {
				if l.Target["node"] != node {
					t.Fatal("split node", l.Field)
				}
			}
			doc := previewObject(rev.Basis)
			leaf := doc["plan"].(csvObject)["leaves"].([]any)[3].(csvObject)
			if leaf["target"].(csvObject)["role"] != "CONCEPT" || leaf["codelist"].(csvObject)["node"] != node || !strings.Contains(leaf["reason"].(string), "da verificare") {
				t.Fatal("unbound leaf")
			}
			fresh := r.store.items[3].Disposition.Preferred
			if fresh.AssessRef == old.AssessRef || !slices.ContainsFunc(doc["evidence"].([]any), func(v any) bool {
				e := v.(csvObject)
				return e["id"] == "assessment-3" && e["ref"] == fresh.AssessRef && e["detail"] == fresh.BindingHash
			}) {
				t.Fatal("receipt lost")
			}
			if root == addressClass {
				return
			}
			if _, err := BuildCSV(r.store.draft, r.store.items, j.Command.Reading, nil); err != nil {
				t.Fatal("valid control", err)
			}
			for _, pair := range [][2]string{{cityRange, "urn:foreign"}, {cityProperty, "urn:other"}, {"urn:geo:cities", "urn:unknown"}, {node, "record"}} {
				bad := j.Command.Reading.catalogRebind("Comune", node, node)
				field := bad.Fields["Comune"]
				field.Codelist = json.RawMessage(strings.Replace(string(field.Codelist), pair[0], pair[1], 1))
				bad.Fields["Comune"] = field
				if _, err := BuildCSV(r.store.draft, r.store.items, bad, nil); err != ErrCSVVocabulary {
					t.Error("unoffered binding", pair, err)
				}
			}
			for _, change := range []func(*TableCandidate){
				func(c *TableCandidate) { c.Terms[2].SemanticID = "urn:other" },
				func(c *TableCandidate) { c.Terms[3].AssessRef = c.Terms[0].AssessRef },
				func(c *TableCandidate) { c.BindingHash = Digest("other") },
				func(c *TableCandidate) { c.AssessmentBinding.AuthorizationGeneration++ },
				func(c *TableCandidate) { c.Evidence = nil },
				func(c *TableCandidate) { c.Path = []string{cityProperty} },
				func(c *TableCandidate) { c.SubjectRef = addressClass },
			} {
				items := slices.Clone(r.store.items)
				c := *fresh
				c.Terms = slices.Clone(c.Terms)
				change(&c)
				items[3].Disposition.Preferred = &c
				if _, err := BuildCSV(r.store.draft, items, j.Command.Reading, nil); err == nil {
					t.Error("accepted mismatched receipt")
				}
			}
			for _, pair := range [][2]string{{"FORWARD", "INVERSE"}, {addressClass, "urn:other"}, {addressLink, "urn:other"}, {"record", "dataset"}} {
				bad := j.Command.Reading
				bad.Nodes = json.RawMessage(strings.Replace(string(bad.Nodes), pair[0], pair[1], 1))
				if _, err := BuildCSV(r.store.draft, r.store.items, bad, nil); err == nil {
					t.Error("accepted different path", pair)
				}
			}
		})
	}
}

func TestD181UnavailableVocabulary(t *testing.T) {
	r := cityRun(t, "urn:geo:Office")
	d := r.store.draft
	item := r.store.items[3]
	for _, code := range []string{"OBJECT_RESOLUTION_REQUIRED", "CODELIST_UNAVAILABLE"} {
		p := newPipeline(d, time.Now())
		p.Columns[3] = &csvColumnSearch{Stage: 7, Intent: item.Name}
		p.startColumn(d, item)
		p.Journal.addCatalogOption([]csvCatalogHop{{addressLink, addressClass}}, item.Search.Sources[0], 0)
		err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			return TableCandidate{TermRef: o.TermRef, Path: in.Target.Path, TableAssessment: TableAssessment{Verdict: "INSUFFICIENT_EVIDENCE", ReasonCodes: []string{code}}}, nil
		}, d.AnalysisID)
		if err != nil {
			t.Fatal(err)
		}
		s := restartPipeline(t, p).Columns[3]
		v := s.disposition(item)
		if v.Kind != "EXCLUDE" || !strings.Contains(v.Reason, "Vocabolario") || v.Preferred != nil {
			t.Errorf("unavailable column: %+v", v)
		}
		r.store.items[3].Disposition = v
	}
	// The unavailable column must not stop another property's review.
	for n := 1; n <= 2; n++ {
		item := &r.store.items[n]
		term := item.Search.Sources[0]
		a := cityProof(d.RowClass.ClassRef, r.active)
		leaf := liveAssessment(d.RowClass.ClassRef, term.TermRef, r.active)
		leaf.Terms = append(a.Terms[:3:3], leaf.Terms[1])
		c := TableCandidate{TermRef: term.TermRef, SubjectRef: d.RowClass.ClassRef, Path: []string{addressLink, term.TermRef}, Origin: TableCandidateRef{TermRef: term.Publication.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash), TableAssessment: leaf}
		item.Disposition = csvChoice(c, term.Publication, nil, meaningText(item.Name, ""), CSVMeaningChosen, "Confermo.")
	}
	plan := r.cmd.Reading
	if err := plan.applyCSVPaths(r.store.items); err != nil {
		t.Fatal(err)
	}
	rev, err := BuildCSV(d, r.store.items, plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	leaves := previewObject(rev.Basis)["plan"].(csvObject)["leaves"].([]any)
	if leaves[2].(csvObject)["action"] != "INCLUDE" || leaves[3].(csvObject)["action"] != "EXCLUDE" || !strings.Contains(leaves[3].(csvObject)["reason"].(string), "Vocabolario") {
		t.Fatal("exclusion was not isolated")
	}
}

func TestD181NationalBridgeToVocabulary(t *testing.T) {
	r := cityRun(t, "urn:geo:Office")
	d, item := r.store.draft, r.store.items[3]
	p := newPipeline(d, time.Now())
	p.Columns[3] = &csvColumnSearch{Stage: 7, Intent: item.Name, Level: 2}
	p.startColumn(d, item)
	term := testCSVTermDetail(r.active[cityProperty], "PROPERTY", item.Name)
	term.Definition.DomainRefs = []string{addressClass}
	term.Definition.RangeRefs = []string{cityRange}
	f := p.Journal.Frontier
	f.addSeed(term)
	const mid = "urn:geo:Unit"
	const first = "urn:geo:hasUnit"
	p.Walk = &csvCategoryWalk{Queue: []csvCatalogPath{{Class: p.Root}, {Class: mid, Hops: []csvCatalogHop{{first, mid}}}}, Expanded: 2, Incoming: map[string][]csvIncoming{mid: {{p.Root, first}}}}
	p.nationalLevel(item, 2)
	if len(f.Gaps) != 1 {
		t.Fatal("missing vocabulary at national level")
	}
	p.Journal.addRelationCandidates(f.Gaps[0], []BatchCandidate{{Term: addressLink, Label: "Indirizzo"}})
	if len(f.Options) != 1 || !f.Options[0].ObjectProperty {
		t.Fatal("lost conditional property")
	}
	err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		proof := cityProof(p.Root, r.active)
		h := liveAssessment(mid, first, nil)
		h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
		proof.Terms = slices.Insert(proof.Terms, 1, h.Terms[1], h.Terms[0])
		c := TableCandidate{SubjectRef: p.Root, Path: in.Target.Path, TermRef: o.TermRef}
		raw, _ := json.Marshal(proof)
		if !c.decodeAssessment(raw, d.Start.CSV, 3, item.Name, o.Publication, time.Now()) {
			return TableCandidate{}, ErrProfile
		}
		return c, nil
	}, d.AnalysisID)
	if err != nil || len(p.Columns[3].Fits) != 1 {
		t.Fatal("national fit", err)
	}
	v := restartPipeline(t, p).Columns[3].disposition(item)
	chosen, ok := v.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: v.Preferred.AssessRef, Reason: "Confermo."}, time.Now())
	if !ok {
		t.Fatal("meaning")
	}
	item.Disposition = chosen
	plan := CSVReading{}
	if err := plan.applyCSVPaths([]TableReviewItem{item}); err != nil {
		t.Fatal(err)
	}
	m, err := plan.catalogModel(p.Root)
	field := plan.Fields[item.Name]
	if err != nil || len(m.Plan.Nodes) != 2 || !catalogHopsMatch(m.Paths[field.Node], []csvCatalogHop{{first, mid}, {addressLink, addressClass}}, true) || previewObject(field.Codelist)["node"] != field.Node {
		t.Fatal("wrong terminal node", err)
	}
}

func TestD181VocabularyDiscovery(t *testing.T) {
	r := cityRun(t, "urn:geo:Office")
	d, item := r.store.draft, r.store.items[3]
	p := newPipeline(d, time.Now())
	p.Columns[3] = &csvColumnSearch{Stage: 5, Intent: item.Name}
	p.startColumn(d, item)
	term := testCSVTermDetail(r.active[cityProperty], "PROPERTY", item.Name)
	term.Definition.DomainRefs = []string{addressClass}
	term.Definition.RangeRefs = []string{cityRange}
	edge := testCSVTermDetail(r.active[addressLink], "RELATIONSHIP", "Indirizzo")
	edge.Definition.RangeRefs = []string{addressClass}
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		switch a["domain"] {
		case nil:
			return []csvCatalogTerm{term}, nil
		case p.Root:
			return []csvCatalogTerm{edge}, nil
		case addressClass:
			return []csvCatalogTerm{term}, nil
		}
		return nil, nil
	}
	for range 3 {
		if err := p.local(item, search); err != nil {
			t.Fatal(err)
		}
	}
	f := p.Journal.Frontier
	if len(f.Options) != 1 || f.Options[0].Property.TermRef != cityProperty {
		t.Fatal("no terminal property", f.Options)
	}
	err := p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
		if !slices.Equal(in.Target.Path, []string{addressLink, cityProperty}) {
			return TableCandidate{}, fmt.Errorf("path %v", in.Target.Path)
		}
		c := TableCandidate{SubjectRef: p.Root, Path: in.Target.Path, TermRef: o.TermRef}
		raw, _ := json.Marshal(cityProof(p.Root, r.active))
		if !c.decodeAssessment(raw, d.Start.CSV, 3, item.Name, o.Publication, time.Now()) {
			return TableCandidate{}, ErrProfile
		}
		return c, nil
	}, d.AnalysisID)
	if err != nil || len(p.Columns[3].Fits) != 1 || p.Journal.CatalogChecks != 1 {
		t.Fatal("linked fit", err)
	}
}
