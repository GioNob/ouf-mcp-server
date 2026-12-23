package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCatalogLinkRequiresPlan(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	d, items, _ := csvFixture(t)
	item := items[0]
	item.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	item.Search.PublishedSearch = true
	for node, want := range map[string]bool{"": false, "record": false, "linked": true} {
		r := CSVReading{Fields: map[string]CSVField{item.Name: {Reason: "motivazione", Node: node}}}
		if !csvCatalogSearchable(d, r, item) || r.requestsLink(item) != want {
			t.Errorf("node %q: want search %v", node, want)
		}
	}
}

func TestCatalogLinkUsesPublishedHistoryAndFullWindow(t *testing.T) {
	d, items, reading := csvFixture(t)
	item := items[0]
	d.RowClass.ClassRef = "urn:fixture:Root"
	item.Search.SearchCatalog = d.Start.CSV.Pin.SearchVersion()
	item.Search.Intent = "atelier"
	item.Search.SearchedIntents = []string{"fabricant", " FABRICANT "}
	j := CSVTerms{Stage: "ASSESS", Command: CSVCommand{Reading: reading}}
	j.beginCatalogSearch(d, item)
	if !slices.Contains(j.Frontier.Queries, "fabricant") || slices.Contains(j.Frontier.Queries, "FABRICANT") {
		t.Fatal(j.Frontier.Queries)
	}
	pub := *item.Disposition.Publication
	prop := testCSVTermDetail(pub, "PROPERTY", "Prova")
	pub.SemanticID = "urn:fixture:edge"
	edge := testCSVTermDetail(pub, "RELATIONSHIP", "Prova")
	edge.Definition.RangeRefs = []string{"urn:fixture:Target"}
	search := func(a csvObject) ([]csvCatalogTerm, error) {
		if a["limit"] != 100 {
			t.Fatal(a)
		}
		if a["q"] == "fabricant" {
			if a["domain"] == d.RowClass.ClassRef && a["type"] == nil {
				return append(make([]csvCatalogTerm, 20), edge), nil
			}
			if a["domain"] == "urn:fixture:Target" && a["type"] == "PROPERTY" {
				return []csvCatalogTerm{prop}, nil
			}
		}
		return nil, nil
	}
	for n := 0; n < 80 && (j.Stage != "ASSESS" || j.Frontier.Direct); n++ {
		var err error
		if j.Stage == "ASSESS" {
			err = j.catalogAssessStep(d, items, nil)
		} else {
			err = j.catalogSearchStep(d, item, search)
		}
		if err != nil {
			t.Fatal(err)
		}
		j = reloadTerms(t, j)
	}
	if j.Stage != "ASSESS" || j.Frontier.Truncated || len(j.Frontier.Options) != 1 || j.Frontier.Options[0].Property.TermRef != prop.SemanticID {
		t.Fatal(j.Frontier)
	}
	item.Search.SearchCatalog = "obsolete"
	j.beginCatalogSearch(d, item)
	if slices.Contains(j.Frontier.Queries, "fabricant") {
		t.Fatal(j.Frontier.Queries)
	}
}

func TestCatalogPlansVerifiedSeparately(t *testing.T) {
	d, items, _ := csvFixture(t)
	items = items[:1]
	d.RowClass.ClassRef = "urn:fixture:Root"
	path := []csvCatalogHop{{"urn:fixture:link", "urn:fixture:Place"}}
	r := CSVReading{Fields: map[string]CSVField{"other": {Node: "common"}}, Nodes: json.RawMessage(`[
		{"id":"common","parent":"record","path":[{"propertyIri":"urn:fixture:link","classIri":"urn:fixture:Place","direction":"FORWARD","key":[]}]}
	]`)}
	pub := items[0].Disposition.Publication
	f := &csvCatalogFrontier{Options: []csvCatalogOption{{Path: path, Property: TableWorkOption{TermRef: pub.SemanticID, Publication: pub}}}}
	j := CSVTerms{Command: CSVCommand{Reading: r}, Frontier: f}
	var nodes []string
	assess := func(trial CSVTerms, rows []TableReviewItem) (TableCandidate, bool, error) {
		node := trial.Command.Reading.Fields[items[0].Name].Node
		nodes = append(nodes, node)
		c := *rows[0].Disposition.Preferred
		c.SubjectRef = node
		return c, node != "common", nil
	}
	for n := 0; n < 2 && f.Checked == 0; n++ {
		if err := j.catalogAssessStep(d, items, assess); err != nil {
			t.Fatal(err)
		}
	}
	if len(nodes) != 2 || nodes[0] != "common" || nodes[1] == "common" || j.CatalogChecks != 2 ||
		len(f.Fits) != 1 || f.Fits[0].Node != nodes[1] || f.Fits[0].Candidate.SubjectRef != nodes[1] {
		t.Fatal(nodes, j.CatalogChecks, f.Fits)
	}
}

func TestCatalogGapAcceptsInheritedDomain(t *testing.T) {
	const root, dest, parent = "urn:fixture:Root", "urn:fixture:C", "urn:fixture:A"
	d, items, _ := csvFixture(t)
	d.RowClass.ClassRef = root
	term := testCSVTermDetail(*items[0].Disposition.Publication, "PROPERTY", "Prova")
	term.Definition.DomainRefs = []string{parent}
	f := &csvCatalogFrontier{Root: root, Destination: dest, Ordinal: items[0].Ordinal, Queries: []string{"prova"}}
	j := CSVTerms{Stage: "SEARCH", Frontier: f}
	err := j.catalogSearchStep(d, items[0], func(args csvObject) ([]csvCatalogTerm, error) {
		if args["domain"] == dest {
			term.ApplicableVia = parent
		}
		return []csvCatalogTerm{term}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	j.noteCatalogGaps(csvCatalogPath{Class: root})
	if len(f.Gaps) != 1 || f.Gaps[0].Path[0].Class != dest {
		t.Fatal(f.Gaps)
	}
}

func TestCSVCatalogFrontierKeepsAlternativePaths(t *testing.T) {
	const root, mid, last = "urn:fixture:Root", "urn:fixture:Place", "urn:fixture:Position"
	const left, right, onward, back = "urn:fixture:left", "urn:fixture:right", "urn:fixture:onward", "urn:fixture:back"
	const prop = "urn:fixture:coordinate"
	d, items, reading := csvFixture(t)
	pub := *items[0].Disposition.Publication
	term := func(id, kind string, domains, ranges []string, via string) csvCatalogTerm {
		p := pub
		p.SemanticID = id
		result := testCSVTermDetail(p, kind, "Definizione di prova")
		result.Definition.DomainRefs, result.Definition.RangeRefs = domains, ranges
		result.ApplicableVia = via
		return result
	}
	search := func(args csvObject) ([]csvCatalogTerm, error) {
		switch {
		case args["type"] == "PROPERTY" && args["domain"] == nil:
			return []csvCatalogTerm{term(prop, "PROPERTY", []string{"urn:fixture:Coverage", "urn:fixture:Point"}, nil, "")}, nil
		case args["type"] == "PROPERTY" && args["domain"] == last:
			return []csvCatalogTerm{term(prop, "PROPERTY", []string{"urn:fixture:Coverage", "urn:fixture:Point"}, nil, "urn:fixture:Point")}, nil
		case args["q"] == root && args["domain"] == root:
			return []csvCatalogTerm{term(left, "RELATIONSHIP", []string{"urn:fixture:Parent"}, []string{mid}, "urn:fixture:Parent"), term(right, "RELATIONSHIP", []string{root}, []string{mid}, root)}, nil
		case args["q"] == mid && args["domain"] == mid:
			return []csvCatalogTerm{term(back, "RELATIONSHIP", []string{mid}, []string{root}, mid), term(onward, "RELATIONSHIP", []string{mid}, []string{last}, mid)}, nil
		}
		return nil, nil
	}
	d.RowClass.ClassRef = root
	items[0].Search.Intent = "coordinata"
	j := CSVTerms{Stage: "ASSESS", Command: CSVCommand{Reading: reading}}
	j.beginCatalogSearch(d, items[0])
	for n := 0; j.Stage == "SEARCH" || j.Stage == "EXPAND" || j.Frontier.Direct; n++ {
		if n >= 100 {
			t.Fatal("la frontiera non termina")
		}
		var err error
		if j.Stage == "ASSESS" {
			err = j.catalogAssessStep(d, items, nil)
		} else {
			err = j.catalogSearchStep(d, items[0], search)
		}
		if err != nil {
			t.Fatal(err)
		}
		j = reloadTerms(t, j)
	}
	if j.Stage != "ASSESS" || j.Frontier.Truncated || len(j.Frontier.Options) != 2 {
		t.Fatalf("alternative perse: %+v", j.Frontier)
	}
	for n, id := range []string{left, right} {
		option := j.Frontier.Options[n]
		if len(option.Path) != 2 || option.Path[0].Relation != id || option.Path[1].Relation != onward || option.Property.TermRef != prop {
			t.Fatalf("percorso inatteso: %+v", option)
		}
	}
	for _, both := range []bool{false, true} {
		trial := reloadTerms(t, j)
		assess := func(work CSVTerms, values []TableReviewItem) (TableCandidate, bool, error) {
			path, err := work.path(values[0], nil)
			if err != nil || len(path) != 3 || path[1] != onward || path[2] != prop {
				t.Fatal(path, err)
			}
			candidate := *values[0].Disposition.Preferred
			candidate.Path, candidate.AssessRef, candidate.Verdict = path, uuid.NewString(), "FIT"
			return candidate, both || path[0] == right, nil
		}
		for range 3 {
			if err := trial.catalogAssessStep(d, items, assess); err != nil {
				t.Fatal(err)
			}
			trial = reloadTerms(t, trial)
		}
		if !both && (trial.Index != 1 || trial.Linked[0].Path[0] != right) {
			t.Fatal("il solo percorso valido deve essere scelto dopo entrambe le verifiche")
		}
		if both && (trial.Stage != "CHOICE" || len(trial.CatalogChoices()) != 2 || trial.Linked != nil) {
			t.Fatal("due percorsi validi richiedono una scelta di significato")
		}
		if both {
			last := reloadTerms(t, trial)
			last.Stage, last.Reason = "ASSESS", ""
			last.Frontier.Renewals = 4
			last.Frontier.Fits = last.Frontier.Fits[:1]
			last.endLinkSearch()
			last = reloadTerms(t, last)
			choices := last.CatalogChoices()
			if len(choices) != 1 || last.ApplyCatalogChoice(last.Index, choices[0].AssessRef, "wrong") ||
				!last.ApplyCatalogChoice(last.Index, choices[0].AssessRef, choices[0].Selection) ||
				last.Stage != "ASSESS" || last.LinkBudgets[0].Renewals != 4 {
				t.Fatal("exhaustion lost the explicit, fenced choice")
			}
			choice := trial.CatalogChoices()[0]
			if !trial.ApplyCatalogChoice(trial.Index, choice.AssessRef, choice.Selection) || len(trial.Linked) != 1 {
				t.Fatal("valid choice rejected")
			}
		}
	}
}

func TestCSVCatalogReplacementKeepsSharedBranchUntilVerified(t *testing.T) {
	const root, location = "urn:fixture:Root", "urn:fixture:Place"
	r := CSVReading{Fields: map[string]CSVField{"a": {Node: "common"}, "b": {Node: "common"}}, Nodes: json.RawMessage(`[
		{"id":"common","parent":"record","path":[{"propertyIri":"urn:fixture:old","classIri":"urn:fixture:Place","direction":"FORWARD","key":["chiave"]}]}
	]`)}
	path := []csvCatalogHop{{"urn:fixture:new", location}}
	first, err := r.catalogReadings(root, TableReviewItem{Name: "a"}, path)
	if err != nil || len(first) != 1 || first[0].Reading.Fields["b"].Node != "common" || r.Fields["a"].Node != "common" {
		t.Fatal(first, err)
	}
	second, err := first[0].Reading.catalogReadings(root, TableReviewItem{Name: "b"}, path)
	if err != nil || len(second) != 1 || second[0].Node != first[0].Node {
		t.Fatal(second, err)
	}
	m, err := second[0].Reading.catalogModel(root)
	if err != nil || len(m.Plan.Nodes) != 1 || !catalogHopsMatch(m.Paths[second[0].Node], path, true) ||
		Digest(m.Paths[second[0].Node][0]["key"]) != Digest([]string{"chiave"}) {
		t.Fatal(m.Paths, err)
	}
}

func TestCSVCatalogTruncationCannotSelectOnlyProvenFit(t *testing.T) {
	d, items, reading := csvFixture(t)
	j := CSVTerms{Stage: "ASSESS", Command: CSVCommand{Reading: reading},
		Frontier: &csvCatalogFrontier{Truncated: true, Fits: []csvCatalogFit{{Reading: reading}}}}
	if err := j.catalogAssessStep(d, items, nil); err != nil || j.Stage != "CHANGE" || j.Reason != CSVSearchIncomplete || j.Linked != nil {
		t.Fatal(err, j.Stage, j.Reason)
	}
}

func TestCSVCatalogChangeObservesSuccessorAndKeepsBudget(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.search")
	d.Start.Authority = BatchAuthorityBinding(i)
	pin := d.Start.CSV.Pin
	items[0].Disposition = TableDisposition{Kind: "EXCLUDE"}
	items[1].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	items[1].Search.PublishedSearch = true
	j := newCSVTerms(CSVCommand{CommandKey: uuid.NewString(), ExpectedRevision: d.Revision}, pin, time.Now(), 12)
	j.Stage, j.Reason, j.Pin, j.Serial, j.Index = "CHANGE", "NO_FIT_CANDIDATE", &pin, 1, 1
	j.CatalogReads, j.CatalogChecks = 5, 6
	j.Frontier = &csvCatalogFrontier{Ordinal: 1, csvLinkBudget: csvLinkBudget{Spent: csvLinkWindow, Turns: 42}}
	store := &liveStore{draft: d, items: items}
	store.draft.Terms = j
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	store.draft.Start.Epoch = decisionEpoch(bridge.decision)
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	successor, reads := pin, 0
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation != orchestration.RowPin {
			t.Fatal(r.CapabilityID, r.RowOperation)
		}
		reads++
		return liveResponse(successor), nil
	}
	sum, _ := snap.Checksum()
	retained, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *j, nil)
	if err != nil || retained.Terms.Stage != "CHANGE" || reads != 1 || retained.Terms.Serial != 1 {
		t.Fatal(retained, reads, err)
	}
	successor.Version++
	successor.Catalog.PublicationSetID = uuid.NewString()
	successor.Catalog.Hash = "sha256:" + Digest("successore")
	store.restart(t)
	resumed, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
	if err != nil || reads != 2 || resumed.Terms.Stage != "PIN" || resumed.Terms.Frontier != nil ||
		resumed.Terms.LinkBudgets[1].Spent != csvLinkWindow || resumed.Terms.LinkBudgets[1].Turns != 42 ||
		resumed.Attempts != 12 || resumed.Terms.CatalogReads != 5 || resumed.Terms.CatalogChecks != 6 {
		t.Fatal(resumed, reads, err)
	}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowPin {
			reads++
			return liveResponse(successor), nil
		}
		if r.CapabilityID != csvRead {
			t.Fatal(r.CapabilityID)
		}
		version := d.Start.CSV.PracticeVersion + 1
		return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": version, "lockVersion": version, "revision": 0, "state": "STALE", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
	}
	store.restart(t)
	fresh, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
	if err != nil || reads != 3 || fresh.Terms.Stage != "ASSESS" || fresh.Terms.CatalogReads != 0 || fresh.Terms.CatalogChecks != 0 || len(fresh.Terms.LinkBudgets) != 0 {
		t.Fatal("successor did not get a search", err, reads, fresh.Terms)
	}
	searchCalls := 0
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.semantic.search" {
			t.Fatal(r.CapabilityID)
		}
		searchCalls++
		return liveResponse([]csvCatalogTerm{}), nil
	}
	for range 2 {
		store.restart(t)
		if _, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil); err != nil {
			t.Fatal(err)
		}
	}
	if searchCalls != 1 || store.draft.Terms.CatalogReads != 1 || store.draft.Terms.Frontier.Turns != 1 {
		t.Fatal("no real search on successor", searchCalls, store.draft.Terms.Stage, store.draft.Terms.Reason)
	}
}

func TestCSV288Hints(t *testing.T) {
	d, items, _, _, _ := interactiveCSV(t)
	const target = "urn:fixture:MusicAlbum"
	for _, source := range []string{"plan", "column"} {
		t.Run(source, func(t *testing.T) {
			j := CSVTerms{}
			if source == "plan" {
				j.Command.Reading.Nodes = json.RawMessage(`[{"id":"album","parent":"record","path":[{"propertyIri":"urn:fixture:onAlbum","classIri":"urn:fixture:MusicAlbum","direction":"FORWARD","key":[]}]}]`)
				j.Command.Reading.Fields = map[string]CSVField{items[1].Name: {Node: "album"}}
			} else {
				items[0].Search.Options = []TableWorkOption{{TermRef: "urn:fixture:onAlbum", CandidateID: uuid.NewString(), RequestID: uuid.NewString()}}
			}
			j.beginCatalogSearch(d, items[1], items...)
			j.Stage, j.Index = "ASSESS", 1
			pub := &PublishedMatch{SemanticID: "urn:fixture:title"}
			j.Frontier.Gaps = []csvCatalogOption{{Path: []csvCatalogHop{{Class: target}}, Property: TableWorkOption{TermRef: pub.SemanticID, Publication: pub}}}
			j.Frontier.Direct = false
			if err := j.catalogAssessStep(d, items, nil); err != nil || len(j.Frontier.Options) == 0 || j.Frontier.Options[0].Path[0].Relation != "urn:fixture:onAlbum" || j.Stage != "ASSESS" {
				t.Fatal(err, j.Stage, j.Frontier.Options)
			}
			j = reloadTerms(t, j)
			called := false
			err := j.catalogAssessStep(d, items, func(trial CSVTerms, _ []TableReviewItem) (TableCandidate, bool, error) {
				called = true
				if !strings.Contains(string(trial.Command.Reading.Nodes), "urn:fixture:onAlbum") {
					t.Fatal("missing link")
				}
				return TableCandidate{}, false, nil
			})
			if err != nil || !called || len(j.Frontier.Fits) != 0 || len(j.Missing) != 0 {
				t.Fatal(err, j.Frontier.Fits)
			}
		})
	}
}

func TestCSVCatalogMirrorKeepsPartialPathOnRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, "ouf.semantic.discovery")
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	requestID, candidateID := uuid.NewString(), uuid.NewString()
	const link, first, mid, target = "urn:fixture:mirror", "urn:fixture:parent", "urn:fixture:Intermediate", "urn:fixture:MusicAlbum"
	calls := 0
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		args := previewObject(r.Arguments)
		switch r.CapabilityID {
		case "ouf.semantic.discovery":
			if calls == 1 {
				if args["intent"] != "Disco" {
					t.Fatal(args)
				}
				return liveResponse(csvObject{"requestId": uuid.NewString(), "state": "SUCCEEDED", "completedCandidateCount": 0}), nil
			}
			if args["intent"] != "music album" {
				t.Fatal(args)
			}
			if args["rowClass"] != mid || args["requestedArtifactType"] != "RELATIONSHIP" || args["idempotencyKey"] == "" || len(args) != 5 {
				t.Fatal(args)
			}
			return liveResponse(csvObject{"requestId": requestID, "state": "SUCCEEDED", "completedCandidateCount": 1}), nil
		case "ouf.semantic.discovery.candidates":
			if args["requestId"] != requestID {
				t.Fatal(args)
			}
			return liveResponse(csvObject{"requestId": requestID, "state": "SUCCEEDED", "completedCandidateCount": 1, "candidates": []csvObject{
				{"candidateId": candidateID, "candidate_id": candidateID, "canonical_uri": link, "label": "Relazione del mirror", "score": 0.9},
			}}), nil
		default:
			t.Fatal("azione inattesa", r.CapabilityID)
			return orchestration.GatewayResponse{}, nil
		}
	}
	sum, _ := snap.Checksum()
	j := CSVTerms{Stage: "DISCOVERY", Pin: &d.Start.CSV.Pin, Frontier: &csvCatalogFrontier{Ordinal: 1,
		Root: d.RowClass.ClassRef, Column: items[1].Name, Gaps: []csvCatalogOption{{Path: []csvCatalogHop{{first, mid}, {"", target}}}}}}
	if !j.needsRelationLabel() {
		t.Fatal("expected class lookup")
	}
	if err := j.lookupRelationLabel(func(args csvObject) ([]csvCatalogTerm, error) {
		if args["type"] != "CLASS" {
			t.Fatal(args)
		}
		return []csvCatalogTerm{{SemanticID: target, ArtifactType: "CLASS", Label: map[string]string{"it": "Disco"}}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil {
			t.Fatal(j.Mirror, err)
		}
		j = reloadTerms(t, j)
	}
	if j.Stage != "ASSESS" || calls != 3 || len(j.Frontier.Options) != 1 ||
		!slices.Equal(j.Frontier.Options[0].Path, []csvCatalogHop{{first, mid}, {link, target}}) {
		t.Fatal(j.Stage, calls, j.Frontier)
	}
}

func TestCSVClassIRIAcceptsSameBoundAsOffered(t *testing.T) {
	iri := "urn:fixture:" + strings.Repeat("x", 512-len("urn:fixture:"))
	if !ValidCSVClassIRI(iri) || ValidCSVClassIRI(iri+"x") {
		t.Fatal("la selezione diretta deve accettare gli IRI fino a 512 byte")
	}
}

func TestCSVSearchNewPinDoesNotReinsertUnexecutedIntent(t *testing.T) {
	state := TableWorkState{Intent: "descrizione", SearchedIntents: []string{"descrizione"}, SearchCatalog: "old", PublishedSearch: true}
	state = state.onCSVCatalog(CSVPin{Generation: "new", Catalog: RowCatalog{PublicationSetID: "new"}})
	var out TableChangeOutcome
	state = state.CSVReformulate("descrizione", "descrizione", time.Now(), &out)
	if out.ReasonCode == "CSV_SEARCH_REPEATED" || slices.Contains(state.CSVHistory("descrizione"), "descrizione") {
		t.Fatal("la ricerca sul nuovo catalogo non è stata ancora eseguita", out)
	}
}

func TestCSVReviewFeedbackFencesOtherFields(t *testing.T) {
	a, b := 0, 1
	rev := CSVRevision{State: "CHANGES_REQUESTED", Feedback: []CSVFeedback{{Section: "FIELD", Target: "titolo"}}}
	rev.Basis = json.RawMessage(`{"plan":{"leaves":[{"field":"titolo"},{"field":"descrizione"}]}}`)
	choose := TableChange{Ordinal: &a, Action: "REFORMULATE"}
	extra := TableChange{Ordinal: &b, Action: "EXCLUDE"}
	if !rev.AllowsTableChanges(nil, []TableChange{choose}) || rev.AllowsTableChanges(nil, []TableChange{choose, extra}) ||
		rev.AllowsTableChanges(&TableClassChoice{Action: "ABSTAIN"}, nil) {
		t.Fatal("il feedback su una colonna consente soltanto le modifiche a quella colonna")
	}
}
