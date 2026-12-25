package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// linkedWorld is a small ontology. Each property belongs to one class and each
// link leads to another. The simulated owner proves a path step by step.
type linkedWorld struct {
	root, key string
	columns   []linkedColumn
}

type linkedColumn struct {
	name, link, class string
	found             []string // terms of the first search, in order
	fits              []string // the ones that belong to class
}

func TestCSVLinksFromCatalogAskBeforeSharingTheSameNode(t *testing.T) {
	w := linkedWorlds()["luogo"]
	run := newLinkedRun(t, w, true)
	items := run.store.items
	r := CSVReading{Grain: "Un oggetto per riga", Reason: "Il codice distingue le righe.", Key: []string{items[0].Name}}
	path := []csvCatalogHop{{w.columns[1].link, w.columns[1].class}}
	first, err := r.catalogReadings(w.root, items[2], path)
	if err != nil || len(first) != 1 {
		t.Fatal(first, err)
	}
	other := TableReviewItem{Ordinal: 3, Name: "longitudine"}
	next, err := first[0].Reading.catalogReadings(w.root, other, path)
	if err != nil || len(next) != 2 || next[0].Node != first[0].Node || next[1].Node == first[0].Node || next[0].Role == "" {
		t.Fatal("servono le due scelte di identità", next, err)
	}
}

func linkedWorlds() map[string]linkedWorld {
	return map[string]linkedWorld{
		"luogo": {"urn:l:Luogo", "urn:l:codice", []linkedColumn{
			{"via", "urn:l:haIndirizzo", "urn:l:Indirizzo", []string{"urn:l:testoLibero", "urn:l:indirizzoCompleto"}, []string{"urn:l:indirizzoCompleto"}},
			{"lat", "urn:l:haGeometria", "urn:l:Geometria", []string{"urn:l:latitudine"}, []string{"urn:l:latitudine"}}}},
		"evento": {"urn:e:Evento", "urn:e:numero", []linkedColumn{
			{"sala", "urn:e:siTiene", "urn:e:Sede", []string{"urn:e:nomeSede"}, []string{"urn:e:nomeSede"}},
			{"ente", "urn:e:organizzatoDa", "urn:e:Ente", []string{"urn:e:nota", "urn:e:ragioneSociale"}, []string{"urn:e:ragioneSociale"}}}},
		"scuola": {"urn:s:Scuola", "urn:s:meccanografico", []linkedColumn{
			{"posta", "urn:s:haContatto", "urn:s:Contatto", []string{"urn:s:email"}, []string{"urn:s:email"}},
			{"preside", "urn:s:direttaDa", "urn:s:Persona", []string{"urn:s:nomeCompleto"}, []string{"urn:s:nomeCompleto"}}}},
	}
}

type linkedRun struct {
	ctx                      context.Context
	c                        Coordinator
	store                    *liveStore
	i                        orchestration.Identity
	cmd                      *CSVCommand
	step                     func(*CSVCommand) (CSVRevision, error)
	paths                    []string
	active                   map[string]PublishedMatch
	refuse                   func(term string) *orchestration.GatewayResponse
	catalog                  func(csvObject) []csvCatalogTerm
	alternateKey, unverified string
	proposals                int
}

func linkedPlan(w linkedWorld, items []TableReviewItem, key string) CSVReading {
	var nodes []string
	fields := map[string]CSVField{}
	for n, c := range w.columns {
		id := fmt.Sprintf("n%d", n+1)
		nodes = append(nodes, fmt.Sprintf(`{"id":%q,"parent":"record","portion":"","reason":"Oggetto collegato.","evidenceRefs":["file"],"path":[{"propertyIri":%q,"classIri":%q,"direction":"FORWARD","key":%s,"optionalKey":false}]}`, id, c.link, c.class, key))
		fields[items[n+1].Name] = CSVField{Node: id}
	}
	return CSVReading{Grain: "Una riga per oggetto", Reason: "Il codice distingue le righe.", Key: []string{items[0].Name}, Nodes: json.RawMessage("[" + strings.Join(nodes, ",") + "]"), Fields: fields}
}

func newLinkedRun(t *testing.T, w linkedWorld, published bool) *linkedRun {
	t.Helper()
	return linkedRunWithKey(t, w, published, "codice")
}

func linkedRunWithKey(t *testing.T, w linkedWorld, published bool, keyName string, compound ...string) *linkedRun {
	t.Helper()
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, csvOpen, csvReview, "ouf.semantic.search", "ouf.semantic.consultation.read")
	d.Start.Authority = BatchAuthorityBinding(i)
	src := previewObject(d.Start.CSV.Source)
	projection, observed := src["projection"].(csvObject), src["observed"].(csvObject)
	names := []string{keyName}
	for _, column := range w.columns {
		names = append(names, column.name)
	}
	for n, name := range names {
		for _, section := range []csvObject{projection, observed} {
			columns := section["columns"].(csvObject)
			if n < len(items) {
				columns[name] = columns[items[n].Name]
				delete(columns, items[n].Name)
			} else {
				columns[name] = maps.Clone(columns[names[n-1]].(csvObject))
			}
		}
		if n < len(items) {
			projection["header"].([]any)[n] = name
			items[n].Name = name
		} else {
			projection["header"] = append(projection["header"].([]any), name)
			items = append(items, TableReviewItem{Ordinal: n, Name: name})
		}
	}
	d.Start.Profile.ColumnCount = len(items)
	// The first column tells the rows apart. The others repeat.
	for n, item := range items {
		column := observed["columns"].(csvObject)[item.Name].(csvObject)
		column["nullCount"], column["distinctCount"] = json.Number("0"), observed["rowCount"]
		if n > 0 {
			column["distinctCount"] = json.Number("1")
		}
	}
	if len(compound) > 0 {
		observed["rowCount"] = json.Number("4")
		for _, name := range compound {
			observed["columns"].(csvObject)[name].(csvObject)["distinctCount"] = json.Number("2")
		}
	}
	src["schemaHash"], _ = rowHash(csvObject{"schemaVersion": src["schemaVersion"], "projection": projection})
	d.Start.CSV.Pin.ProfileHash, _ = rowHash(src)
	d.Start.CSV.Source, _ = json.Marshal(src)
	d.Start.CSV.Pin.AccessPolicyRef = testPolicy
	pin := d.Start.CSV.Pin
	run := &linkedRun{ctx: ctx, i: i, active: map[string]PublishedMatch{}}
	publish := func(id string) {
		run.active[id] = PublishedMatch{SemanticID: id, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: pin.Catalog.PublicationSetID}
	}
	publish(w.root)
	publish(w.key)
	for _, c := range w.columns {
		for _, term := range c.found {
			publish(term)
		}
		if published {
			publish(c.link)
			publish(c.class)
		}
	}
	root := run.active[w.root]
	d.RowClass = TableRowClass{ClassRef: w.root, State: "SELECT", Candidates: []TableClassCandidate{{ClassRef: w.root, Definition: json.RawMessage(`{"text":"Un oggetto."}`), Publication: &root, Published: publicationJSON(root)}}}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	d.RowClass.MeaningCache = map[string]CSVMeaningText{}
	job := TableWork{ClassRef: w.root, Start: d.Start, CatalogHash: d.CatalogHash}
	incompatible := func() csvObject {
		return csvObject{"verdict": "INCOMPATIBLE", "assessRef": uuid.NewString(), "bindingHash": Digest(w.root), "expiresAt": time.Now().UTC().Add(time.Hour), "gaps": []string{"DOMAIN"}, "reasonCodes": []string{"DOMAIN_MISMATCH"}}
	}
	for n := range items {
		terms, raw := []string{w.key}, []byte(nil)
		if n > 0 {
			terms = w.columns[n-1].found
		}
		var res TableWorkResult
		state := TableWorkState{Stage: TableAssess, Started: time.Now()}
		for _, term := range terms {
			p := run.active[term]
			// Published receipts have no text. Simulate a prior consultation
			// for unambiguous linked properties only.
			if n > 0 && (w.columns[n-1].class == w.root || len(w.columns[n-1].fits) == 1 && term == w.columns[n-1].fits[0]) {
				detail := testCSVTermDetail(p, "PROPERTY", items[n].Name)
				d.RowClass.MeaningCache[meaningKey(p)] = detail.meaning()
			}
			state.Options = append(state.Options, TableWorkOption{TermRef: term, Publication: &p})
		}
		state.Sources = slices.Clone(state.Options)
		for range terms {
			if raw, _ = json.Marshal(liveAssessment(w.root, w.key, run.active)); n > 0 {
				raw, _ = json.Marshal(incompatible())
			}
			if n > 0 && w.columns[n-1].class == w.root {
				raw, _ = json.Marshal(liveAssessment(w.root, terms[0], run.active))
			}
			if res = tableAssessResult(job, TableWorkItem{Ordinal: n, State: state}, raw, time.Now()); res.BlockCode != "" {
				t.Fatal(res.BlockCode)
			}
			state = res.State
		}
		if n > 0 && w.columns[n-1].class != w.root {
			// The wider discovery found nothing else.
			res.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE", Alternatives: state.Assessments}
		}
		items[n].Search, items[n].Disposition, items[n].InvalidCount = state, matchingLabel(t, d, items[n].Name, res.Disposition, state.Sources), new(int64)
	}
	run.store = &liveStore{draft: d, items: items}
	run.cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: linkedPlan(w, items, "[]")}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case r.RowOperation == orchestration.RowPin:
			return liveResponse(pin), nil
		case r.RowOperation == orchestration.RowPropose:
			run.proposals++
			return liveResponse(csvObject{"practiceRef": pin.PracticeRef, "state": "VERIFYING", "version": d.Start.CSV.PracticeVersion + 1,
				"next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		case r.CapabilityID == csvRead:
			return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": d.Start.CSV.PracticeVersion, "lockVersion": d.Start.CSV.PracticeVersion, "revision": 0, "state": "PINNED", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		case r.CapabilityID == "ouf.semantic.search" && run.catalog != nil:
			return liveResponse(run.catalog(previewObject(r.Arguments))), nil
		case r.CapabilityID == "ouf.semantic.consultation.read":
			id, _ := previewObject(r.Arguments)["semanticId"].(string)
			kind := "PROPERTY"
			if id == w.root || slices.ContainsFunc(w.columns, func(c linkedColumn) bool { return c.class == id }) {
				kind = "CLASS"
			}
			label := "Definizione di prova"
			if !r.CSVPublication {
				detail := testCSVTermDetail(run.active[id], kind, label)
				if id == run.unverified {
					detail.Label = map[string]string{"en": "Name"}
				}
				return liveResponse(detail), nil
			}
			v := previewObject(publicationJSON(run.active[id]))
			v["artifactType"], v["status"] = kind, "ACTIVE"
			return liveResponse(v), nil
		case r.CapabilityID == "ouf.semantic.discovery.assess":
			args := previewObject(r.Arguments)
			var path []string
			for _, p := range args["target"].(csvObject)["path"].([]any) {
				path = append(path, p.(string))
			}
			run.paths = append(run.paths, strings.Join(path, " "))
			term := path[len(path)-1]
			if run.refuse != nil {
				if response := run.refuse(term); response != nil {
					return *response, nil
				}
			}
			a := liveAssessment(w.root, term, run.active)
			fit := len(path) == 1 && (term == w.key || term == run.alternateKey ||
				slices.ContainsFunc(w.columns, func(c linkedColumn) bool { return c.class == w.root && slices.Contains(c.fits, term) }))
			for _, c := range w.columns {
				if len(path) == 2 && path[0] == c.link && slices.Contains(c.fits, term) {
					link, class := liveAssessment(c.class, c.link, run.active).Terms[1], liveAssessment(c.class, c.link, run.active).Terms[0]
					link.Role, class.Role = "LINK", "RANGE_CLASS"
					a.Terms = []CSVTerm{a.Terms[0], link, class, a.Terms[1]}
					fit = true
				}
			}
			if !fit {
				return liveResponse(incompatible()), nil
			}
			return liveResponse(a), nil
		}
		return orchestration.GatewayResponse{}, fmt.Errorf("stop at %s", r.CapabilityID)
	}
	run.c = Coordinator{Manifest: snap, Store: run.store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	run.step = func(cmd *CSVCommand) (CSVRevision, error) {
		run.store.restart(t)
		return run.c.CSVStep(ctx, i, run.store.draft.Start, cmd)
	}
	return run
}

func TestCSVLinkedColumnsDiscoveredBeforeProposal(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.columns = append(w.columns, linkedColumn{"long", w.columns[1].link, w.columns[1].class, []string{"urn:l:longitudine"}, []string{"urn:l:longitudine"}})
	run := newLinkedRun(t, w, true)
	directOnly := true
	run.catalog = func(args csvObject) []csvCatalogTerm {
		if directOnly && (args["type"] != "PROPERTY" || args["domain"] != w.root) {
			t.Fatal("unexpected linked search", args)
		}
		for _, column := range w.columns {
			if args["q"] == column.name && (args["domain"] == nil || args["domain"] == column.class) {
				term := testCSVTermDetail(run.active[column.fits[0]], "PROPERTY", column.name)
				term.Definition.DomainRefs = []string{column.class}
				return []csvCatalogTerm{term}
			}
			if args["domain"] == w.root && args["range"] == column.class {
				term := testCSVTermDetail(run.active[column.link], "PROPERTY", "Collegamento")
				term.Definition.RangeRefs = []string{column.class}
				return []csvCatalogTerm{term}
			}
		}
		return []csvCatalogTerm{}
	}
	for n := range w.columns {
		run.store.items[n+1].Search.PublishedSearch = true
	}
	// Without a link, only properties on the row class are eligible.
	plain := *run.cmd
	plain.Reading.Nodes, plain.Reading.Fields = nil, nil
	if j := run.assess(t, &plain); j.Stage != "CHANGE" || j.Reason != "NO_FIT_CANDIDATE" || j.CatalogReads == 0 || j.Frontier == nil || !j.Frontier.DirectOnly {
		t.Fatal("unexpected automatic discovery", j.Stage, j.Reason, j.CatalogReads)
	}
	// The revised plan requests links and names the shared object.
	directOnly = false
	run.cmd.CommandKey = uuid.NewString()
	run.cmd.Reading.Fields[w.columns[2].name] = run.cmd.Reading.Fields[w.columns[1].name]
	run.cmd.Reading = run.cmd.Reading.withoutUnusedNodes(map[string]bool{"n3": true})
	for n := range w.columns {
		item := &run.store.items[n+1]
		item.Search.Assessments = nil
		item.Disposition.Alternatives = nil
	}
	j := run.assess(t, run.cmd)
	if j.Stage != "READY" || !j.Command.Reading.HasLinked() {
		t.Fatal(j.Stage, j.Reason, run.paths)
	}
	for _, column := range w.columns {
		if !slices.Contains(run.paths, column.link+" "+column.fits[0]) {
			t.Fatal("percorso non verificato per", column.name)
		}
	}
	fields := j.Command.Reading.Fields
	if fields[w.columns[1].name].Node == "" || fields[w.columns[1].name].Node != fields[w.columns[2].name].Node ||
		fields[w.columns[0].name].Node == fields[w.columns[1].name].Node {
		t.Fatal("le due coordinate devono descrivere lo stesso oggetto")
	}
}

func TestCSVUnverifiablePublishedPropertyIsReplacedBeforeDelivery(t *testing.T) {
	w := linkedWorlds()["luogo"]
	run := newLinkedRun(t, w, true)
	run.unverified, run.alternateKey = w.key, "urn:l:codiceUfficiale"
	pin := run.active[w.key]
	pin.SemanticID, pin.RevisionID = run.alternateKey, uuid.NewString()
	run.active[pin.SemanticID] = pin
	run.catalog = func(args csvObject) []csvCatalogTerm {
		if args["q"] != "codice" {
			return []csvCatalogTerm{}
		}
		term := testCSVTermDetail(pin, "PROPERTY", "Codice")
		term.Definition.DomainRefs = []string{w.root}
		return []csvCatalogTerm{term}
	}
	if j := run.assess(t, run.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	step, err := run.step(nil)
	if err != nil || step.Terms == nil || step.Terms.Unverifiable != w.key || run.proposals != 0 {
		t.Fatal("scheda anticipata o correzione assente", step.State, run.proposals, err)
	}
	for range 30 {
		step, err = run.step(run.store.confirmOffers(t, 0))
		if err != nil {
			t.Fatal(step.State, err)
		}
		if step.State == "VERIFYING" {
			if run.proposals != 1 || run.store.items[0].Disposition.Preferred.TermRef != pin.SemanticID {
				t.Fatal("proprietà precedente ancora presente")
			}
			return
		}
	}
	t.Fatal("proposta corretta non inviata", step.State)
}

// These scenarios exercise delivery after the operator has reviewed
// each newly discovered single FIT. Submit the real offer, then resume
// with a new command at the resulting revision.
func (s *liveStore) confirmOffers(t *testing.T, first int) *CSVCommand {
	t.Helper()
	d := &s.draft
	j := d.Terms
	if j == nil || j.Stage != "CHANGE" || j.Reason != CSVMeaningLookup {
		return nil
	}
	changed := false
	for n := first; n < len(s.items); n++ {
		item := &s.items[n]
		v := item.Disposition
		if v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 {
			continue
		}
		choice := TableChange{Ordinal: &item.Ordinal, Action: "ADOPT", AssessRef: v.MeaningOptions[0].AssessRef, Reason: "Confermato sulla fonte."}
		selected, ok := v.ChooseMeaning(item.Search, j, choice, time.Now())
		if !ok {
			t.Fatal("unusable offer", item.Name)
		}
		item.Disposition = selected
		changed = true
	}
	if !changed {
		return nil
	}
	d.Revision++
	if pendingMeaning(s.items) {
		return nil
	}
	return &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: j.Command.Reading}
}

// assess sends the plan and goes on, with a restart before every step, until
// the verification of the columns is over.
func (r *linkedRun) assess(t *testing.T, cmd *CSVCommand) CSVTerms {
	t.Helper()
	if cmd != nil {
		if _, err := r.step(cmd); err != nil {
			t.Fatal(err)
		}
	}
	for range 160 {
		if confirmation := r.store.confirmOffers(t, 1); confirmation != nil {
			if _, err := r.step(confirmation); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if j := r.store.draft.Terms; j.Stage != "PIN" && j.Stage != "ASSESS" && j.Stage != "SEARCH" && j.Stage != "EXPAND" && j.Stage != "DISCOVERY" {
			return *j
		}
		if _, err := r.step(nil); err != nil {
			t.Fatal(err, r.store.draft.Terms.Stage)
		}
	}
	t.Fatal("no end", r.store.draft.Terms.Stage, r.store.draft.Terms.Reason)
	return CSVTerms{}
}

func TestCSVLinkedMissingTerms(t *testing.T) {
	for name, w := range linkedWorlds() {
		t.Run(name, func(t *testing.T) {
			r := newLinkedRun(t, w, false)
			j := r.assess(t, r.cmd)
			var missing []string
			for _, m := range j.Missing {
				missing = append(missing, m.SemanticID)
			}
			want := []string{w.columns[0].link, w.columns[0].class, w.columns[1].link, w.columns[1].class}
			slices.Sort(want)
			if j.Stage != "CONTEXT" || !slices.Equal(missing, want) {
				t.Fatal(j.Stage, j.Reason, missing, r.paths)
			}
			for n, c := range w.columns {
				if got := j.Linked[n+1]; got.TermRef != c.fits[0] || !slices.Equal(got.Path, []string{c.link, c.fits[0]}) {
					t.Fatal(got.TermRef, got.Path)
				}
			}
		})
	}
}

func TestCSVUnknownEvidenceBeforeCatalog(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	item := &r.store.items[2]
	item.Search = TableWorkState{PublishedSearch: true}
	item.Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	delete(r.cmd.Reading.Fields, item.Name)
	r.cmd.Reading = r.cmd.Reading.withoutUnusedNodes(map[string]bool{"n2": true})
	r.cmd.Reading.Nodes = json.RawMessage(strings.Replace(string(r.cmd.Reading.Nodes), `"file"`, `"unknown"`, 1))
	_, err := r.step(r.cmd)
	var correction *CSVKeyPropertyError
	if !errors.As(err, &correction) || correction.Cause != ErrCSVNodeEvidence || correction.NodePlan == nil || r.store.draft.Terms != nil {
		t.Fatal("expected immediate evidence correction before discovery", err)
	}
	r.cmd.Reading = *correction.NodePlan
	r.cmd.CommandKey = uuid.NewString()
	if _, err := r.step(r.cmd); err != nil || r.store.draft.Terms == nil || !r.store.draft.Terms.CatalogDiscovery {
		t.Fatal("corrected reading did not reach discovery", err)
	}
	d := &r.store.draft
	r.alternateKey = "urn:l:latitudine"
	reads := 0
	r.catalog = func(args csvObject) []csvCatalogTerm {
		reads++
		term := testCSVTermDetail(r.active[r.alternateKey], "PROPERTY", "lat")
		term.Definition.DomainRefs = []string{d.RowClass.ClassRef}
		return []csvCatalogTerm{term}
	}
	j := r.assess(t, nil)
	if j.Stage != "READY" || reads == 0 {
		t.Fatal(j.Stage, j.Reason, r.paths)
	}
	if _, err := BuildCSV(*d, r.store.items, j.Command.Reading, nil); err != nil {
		t.Fatal("corrected plan refused after discovery", err)
	}
}

func TestCSVChosenLabelRenewal(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	d := &r.store.items[0].Disposition
	o := CSVMeaningOption{TermRef: d.Preferred.TermRef, AssessRef: d.Preferred.AssessRef, CSVMeaningText: CSVMeaningText{Label: "Codice", Definition: "Codice del luogo"}}
	d.ReasonCode, d.MeaningOptions = CSVMeaningChosen, []CSVMeaningOption{o}
	j := r.assess(t, r.cmd)
	if j.Stage != "READY" {
		t.Fatal(j.Stage)
	}
	d = &r.store.items[0].Disposition
	o.AssessRef = d.Preferred.AssessRef
	if d.ReasonCode != CSVMeaningChosen || !slices.Equal(d.MeaningOptions, []CSVMeaningOption{o}) {
		t.Error("lost meaning", d.MeaningOptions)
	}
	// Reinstall the same proofs over a disposition from an older version.
	j.Refreshed = map[int]TableCandidate{}
	for n, item := range r.store.items {
		j.Refreshed[n] = *item.Disposition.Preferred
	}
	p := *d.Publication
	p.SemanticVersion = "0.9.0"
	d.Publication = &p
	if err := j.Install(&r.store.draft, r.store.items); err != nil {
		t.Fatal(err)
	}
	if len(d.MeaningOptions) != 0 || d.ReasonCode == CSVMeaningChosen {
		t.Error("stale label retained")
	}
}

func TestCSVLinkedPublishedPlan(t *testing.T) {
	for name, w := range linkedWorlds() {
		t.Run(name, func(t *testing.T) {
			r := newLinkedRun(t, w, true)
			if j := r.assess(t, r.cmd); j.Stage != "READY" || j.Linked != nil {
				t.Fatal(j.Stage, j.Reason, r.paths)
			}
			d, items := r.store.draft, r.store.items
			rev, err := BuildCSV(d, items, d.Terms.Command.Reading, nil)
			if err != nil {
				t.Fatal(err)
			}
			leaves := previewObject(rev.Basis)["plan"].(csvObject)["leaves"].([]any)
			for n, c := range w.columns {
				leaf := leaves[n+1].(csvObject)
				target := leaf["target"].(csvObject)
				if leaf["action"] != "INCLUDE" || target["node"] != fmt.Sprintf("n%d", n+1) || target["propertyIri"] != c.fits[0] {
					t.Fatal(leaf)
				}
			}
			// Only the linked columns are proved again, on the whole path.
			for _, p := range r.paths {
				if p != w.key && len(strings.Fields(p)) != 2 {
					t.Fatal(p)
				}
			}
		})
	}
}

func TestCSVLinkedChoice(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.columns[0].fits = w.columns[0].found
	r := newLinkedRun(t, w, true)
	j := r.assess(t, r.cmd)
	if j.Stage != "CHANGE" || j.Reason != CSVLinkedChoice || j.Index != 1 || len(j.Fits) != 2 {
		t.Fatal(j.Stage, j.Reason, j.Index, len(j.Fits))
	}
	view := r.store.draft.CSVCorrection(r.store.items, nil)
	if len(view.Items) != 1 || view.Items[0].Ordinal != 1 || len(view.Items[0].Disposition.Alternatives) != 2 {
		t.Fatal(view.Items)
	}
	ref := j.Fits[1].AssessRef
	if _, ok := j.SelectFIT(r.store.items[2].Search, 2, ref, time.Now()); ok {
		t.Fatal("another column")
	}
	// The person answers after the receipt has expired. The choice holds and
	// the plan proves it again.
	disp, ok := j.SelectFIT(r.store.items[1].Search, 1, ref, time.Now().Add(24*time.Hour))
	if !ok || disp.Kind != "PUBLISHED" || disp.Preferred.TermRef != w.columns[0].found[1] {
		t.Fatal(disp, ok)
	}
	if disp.ReasonCode != CSVMeaningChosen || !disp.NeedsMeaning() {
		t.Fatal("lost explicit choice or delivered before consultation")
	}
	disp.Preferred.ExpiresAt = time.Now().Add(-time.Hour)
	r.store.items[1].Disposition = disp
	r.store.restart(t)
	d := r.store.draft
	item := r.store.items[1]
	d.Items = []TableItem{{Ordinal: 1, Name: item.Name, Disposition: item.Disposition, Sources: item.Search.Sources}}
	other := r.active[w.columns[0].found[0]]
	d.RowClass.MeaningCache[meaningKey(other)] = testCSVTermDetail(other, "PROPERTY", item.Name).meaning()
	if len(d.resolveMeanings(nil)) != 0 {
		t.Fatal("another label replaced the choice during outage")
	}
	d.lookupMeanings(nil, func(p PublishedMatch) (csvCatalogTerm, error) {
		if p.SemanticID != disp.Preferred.TermRef {
			t.Fatal("looked up an alternative")
		}
		return testCSVTermDetail(p, "PROPERTY", "Indirizzo scelto"), nil
	})
	resolved := d.Items[0].Disposition
	if resolved.NeedsMeaning() || resolved.ReasonCode != CSVMeaningChosen || resolved.Preferred.AssessRef != ref || resolved.MeaningOptions[0].Label != "Indirizzo scelto" {
		t.Fatal("choice not completed")
	}
	r.store.items[1].Disposition = resolved
	r.store.draft.Revision++
	view = r.store.draft.CSVCorrection(r.store.items, nil)
	if view.CSVPlan == nil {
		t.Fatal("the same plan is not offered again")
	}
	r.paths = nil
	next := &CSVCommand{Action: "PROPOSE", AnalysisID: r.cmd.AnalysisID, ExpectedRevision: r.store.draft.Revision, CommandKey: uuid.NewString(), Reading: *view.CSVPlan}
	if j = r.assess(t, next); j.Stage != "READY" || !slices.Contains(r.paths, w.columns[0].link+" "+w.columns[0].found[1]) || slices.Contains(r.paths, w.columns[0].link+" "+w.columns[0].found[0]) {
		t.Fatal(j.Stage, j.Reason, r.paths)
	}
}

func TestCSVLinkedWithoutFit(t *testing.T) {
	w := linkedWorlds()["evento"]
	w.columns[1].fits = nil
	r := newLinkedRun(t, w, true)
	j := r.assess(t, r.cmd)
	if j.Stage != "CHANGE" || j.Reason != "NO_FIT_CANDIDATE" || j.Index != 2 {
		t.Fatal(j.Stage, j.Reason, j.Index)
	}
	// The column already proved on its object does not block the plan.
	if view := r.store.draft.CSVCorrection(r.store.items, nil); len(view.Items) != 1 || view.Items[0].Ordinal != 2 {
		t.Fatal(view.Items)
	}
	// Without the link the column stays without a property, as before.
	r = newLinkedRun(t, linkedWorlds()["evento"], true)
	r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	if j = r.assess(t, r.cmd); j.Reason != "NO_FIT_CANDIDATE" || j.Index != 1 || len(r.paths) != 0 {
		t.Fatal(j.Stage, j.Reason, r.paths)
	}
	if view := r.store.draft.CSVCorrection(r.store.items, nil); len(view.Items) != 2 {
		t.Fatal(view.Items)
	}
}

// An expired search result is one option less, never a stop of the plan.
func TestCSVLinkedExpiredCandidate(t *testing.T) {
	w := linkedWorlds()["luogo"]
	for _, problem := range []orchestration.Problem{{Status: 409, Code: "CANDIDATE_EXPIRED"}, {Status: 409, Code: TableAssessBindingStale, ConflictReason: "CANDIDATE_EXPIRED"}} {
		r := newLinkedRun(t, w, true)
		r.refuse = func(term string) *orchestration.GatewayResponse {
			if term != w.columns[0].found[0] {
				return nil
			}
			return &orchestration.GatewayResponse{Status: 409, Problem: &problem}
		}
		if j := r.assess(t, r.cmd); j.Stage != "READY" || j.Attempts != 0 {
			t.Fatal(j.Stage, j.Reason, j.Attempts)
		}
		r = newLinkedRun(t, w, true)
		r.refuse = func(term string) *orchestration.GatewayResponse {
			if term == w.key {
				return nil
			}
			return &orchestration.GatewayResponse{Status: 409, Problem: &problem}
		}
		if j := r.assess(t, r.cmd); j.Reason != "NO_FIT_CANDIDATE" || j.Index != 1 {
			t.Fatal(j.Stage, j.Reason)
		}
	}
}

// The file counts say nothing about the rows of a conditional group or about
// an optional key. Semantic checks the included rows.
func TestCSVLinkedKeyLeftToSemantic(t *testing.T) {
	w := linkedWorlds()["evento"]
	r := newLinkedRun(t, w, true)
	items := r.store.items
	key := `["` + items[1].Name + `"]`
	group := CSVGroup{ID: "all", Action: "INCLUDE", When: []CSVCondition{}, Key: []string{"codice"}, Scope: "LOT", ClassIRI: w.root, Reason: "Righe da caricare."}
	out := group
	out.ID, out.Action = "no", "EXCLUDE"
	out.When = []CSVCondition{{Field: items[2].Name}}
	optional := linkedPlan(w, items, key)
	optional.Nodes = json.RawMessage(strings.ReplaceAll(string(optional.Nodes), `"optionalKey":false`, `"optionalKey":true`))
	grouped := linkedPlan(w, items, key)
	grouped.Key, grouped.Groups = nil, []CSVGroup{out, group}
	src := r.store.draft.Start.CSV.snapshot()
	for name, plan := range map[string]CSVReading{"optional": optional, "grouped": grouped} {
		if columns, _ := plan.unkeyed(src, items); columns != nil {
			t.Error(name, columns)
		}
		// A technical key is never published, whatever the rows are.
		plan.Fields[items[1].Name] = CSVField{Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}
		if columns, _ := plan.unkeyed(src, items); columns == nil {
			t.Error(name, "local key")
		}
	}
	grouped = linkedPlan(w, items, key)
	grouped.Key, grouped.Groups = nil, []CSVGroup{group}
	if columns, _ := grouped.unkeyed(src, items); columns == nil {
		t.Error("one group with every row")
	}
	// An excluded column cannot identify anything.
	items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "non serve"}
	if columns, _ := optional.unkeyed(src, items); columns == nil {
		t.Error("excluded key")
	}
}

// Leaving out a linked column also detaches it. Its object goes with the last
// column, together with the objects that only led to it.
func TestCSVLinkedExclusionResumes(t *testing.T) {
	for name, w := range linkedWorlds() {
		w.columns[1].fits = nil
		r := newLinkedRun(t, w, true)
		if j := r.assess(t, r.cmd); j.Reason != "NO_FIT_CANDIDATE" || j.Index != 2 {
			t.Fatal(name, j.Stage, j.Reason)
		}
		r.store.items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVUnmatchedReason}
		r.store.draft.Revision++
		view := r.store.draft.CSVCorrection(r.store.items, nil)
		if view.CSVPlan == nil {
			t.Fatal(name, "dead end")
		}
		if _, attached := view.CSVPlan.Fields[w.columns[1].name]; attached || strings.Contains(string(view.CSVPlan.Nodes), "n2") || !strings.Contains(string(view.CSVPlan.Nodes), "n1") {
			t.Fatal(name, view.CSVPlan.Fields, string(view.CSVPlan.Nodes))
		}
		// The agent may also repeat the old plan as it was.
		for _, plan := range []CSVReading{*view.CSVPlan, r.cmd.Reading} {
			terms, _ := json.Marshal(r.store.draft.Terms)
			next := &CSVCommand{Action: "PROPOSE", AnalysisID: r.cmd.AnalysisID, ExpectedRevision: r.store.draft.Revision, CommandKey: uuid.NewString(), Reading: plan}
			saved, items := r.store.draft, slices.Clone(r.store.items)
			if j := r.assess(t, next); j.Stage != "READY" {
				t.Fatal(name, j.Stage, j.Reason)
			}
			r.store.draft, r.store.items = saved, items
			r.store.draft.Terms = nil
			_ = json.Unmarshal(terms, &r.store.draft.Terms)
		}
	}
	items := []TableReviewItem{{Name: "a"}, {Ordinal: 1, Name: "b", Disposition: TableDisposition{Kind: "EXCLUDE"}}}
	plan := CSVReading{Nodes: json.RawMessage(`[{"id":"up","parent":"record"},{"id":"down","parent":"up"},{"id":"other","parent":"record"}]`), Fields: map[string]CSVField{"a": {Node: "other"}, "b": {Node: "down"}}}
	if got := plan.detached(items); string(got.Nodes) != `[{"id":"other","parent":"record"}]` || len(got.Fields) != 1 || len(plan.Fields) != 2 {
		t.Fatal(string(got.Nodes), got.Fields)
	}
	plan.Fields = map[string]CSVField{"b": {Node: "down"}}
	plan.Nodes = json.RawMessage(`[{"id":"down","parent":"record"}]`)
	if got := plan.detached(items); got.Nodes != nil {
		t.Fatal(string(got.Nodes))
	}
}

func TestCSVLinkedKeyMustTellRowsApart(t *testing.T) {
	for name, w := range linkedWorlds() {
		r := newLinkedRun(t, w, true)
		items := r.store.items
		for _, key := range [][]string{{items[1].Name}, {items[1].Name, items[2].Name}} {
			raw, _ := json.Marshal(key)
			r.cmd.Reading = linkedPlan(w, items, string(raw))
			_, err := r.step(r.cmd)
			var refused *CSVKeyPropertyError
			if !errors.As(err, &refused) || refused.Error() != ErrCSVNodeKey.Error() || len(refused.NodeColumns) != len(key) || refused.NodePlan == nil || r.store.draft.Terms != nil || len(r.paths) != 0 {
				t.Fatal(name, key, err)
			}
			if strings.Count(string(refused.NodePlan.Nodes), `"key":[]`) != 2 {
				t.Fatal(string(refused.NodePlan.Nodes))
			}
		}
		// The key of the row is complete and distinct, alone or with others.
		r.cmd.Reading = linkedPlan(w, items, `["codice"]`)
		if j := r.assess(t, r.cmd); j.Stage != "READY" {
			t.Fatal(name, j.Stage, j.Reason)
		}
	}
}

func TestCSVReformulationKeepsUnverifiableTermOutAtSamePin(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.key = "https://w3id.org/italia/onto/l0/name"
	r := newLinkedRun(t, w, true)
	r.unverified = w.key
	d := r.store.draft
	pin := d.Start.CSV.Pin
	local := TableReviewItem{Ordinal: 1, Name: "ordine", Disposition: TableDisposition{Kind: "NATIVE_KEY"}}
	item := r.store.items[0]
	item.Name = "denominazione"
	j := CSVTerms{Pin: &pin, Command: CSVCommand{Reading: CSVReading{Key: []string{local.Name, item.Name}, Fields: map[string]CSVField{local.Name: {Target: json.RawMessage(`{"kind":"LOCAL_KEY"}`)}}}}}
	if j.NeedsTerm(local) || !j.NeedsTerm(item) {
		t.Fatal("wrong key verification")
	}
	worker := BatchWorker{Service: r.c.Service, Manifest: r.c.Manifest}
	sum, err := r.c.Manifest.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	verify := func() error {
		_, err := worker.verifyTableMapping(t.Context(), r.i, sum, d, []TableReviewItem{local, item}, nil, nil)
		return err
	}
	var bad *csvUnverifiableTerm
	if err := verify(); !errors.As(err, &bad) || bad.term != w.key || bad.ordinal != item.Ordinal {
		t.Fatal(err)
	}
	j.Unverifiable = bad.term
	now := time.Now()
	state := item.Search.WithCSVExclusions(pin, &j)
	state = state.CSVReformulate(item.Name, "nome", now, &TableChangeOutcome{})
	if state.Reformulations != 1 {
		t.Fatal("reformulation unavailable")
	}
	alt := r.active[w.key]
	alt.SemanticID, alt.RevisionID = "urn:l:denominazione", uuid.NewString()
	r.active[alt.SemanticID] = alt
	job := TableWork{Start: d.Start, ClassRef: w.root, Columns: []TableWorkItem{{Ordinal: item.Ordinal, State: state}}}
	results := tablePublishedResults(job, map[int][]PublishedMatch{item.Ordinal: {r.active[w.key], alt}}, now)
	state = results[0].State
	if len(state.Options) != 1 || state.Options[0].TermRef != alt.SemanticID {
		t.Fatal(state.Options)
	}
	raw, _ := json.Marshal(liveAssessment(w.root, alt.SemanticID, r.active))
	item.Disposition = tableAssessResult(job, TableWorkItem{Ordinal: item.Ordinal, State: state}, raw, now).Disposition
	item.Disposition = matchingLabel(t, d, item.Name, item.Disposition, state.Sources)
	if item.Disposition.Kind != "PUBLISHED" {
		t.Fatal(item.Disposition.Kind)
	}
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	pin.Generation += "-next"
	if state.onCSVCatalog(pin).excludesCSVTerm(w.key) {
		t.Fatal("stale exclusion")
	}
}

func TestCSVItalianDetailAllowsPublishedTerm(t *testing.T) {
	w := linkedWorlds()["luogo"]
	w.key = "https://w3id.org/italia/onto/l0/name"
	r := newLinkedRun(t, w, true)
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	step, err := r.step(nil)
	if err != nil || r.proposals != 1 || step.State != "VERIFYING" {
		t.Fatal(step.State, err)
	}
}

// Proposal 571 of the live session, with session identifiers supplied by the store.
func TestCSVLinkedColumnEvidence(t *testing.T) {
	const root = "https://w3id.org/italia/onto/School/PuntoDiErogazioneDelServizio"
	const clv = "https://w3id.org/italia/onto/CLV/"
	const name = "https://w3id.org/italia/onto/l0/name"
	w := linkedWorld{root, "urn:ouf:banco:scuole:codicePlessoComunale", []linkedColumn{
		{"denominazione", "", root, []string{name}, nil},
		{"comune", clv + "hasCity", clv + "City", []string{clv + "cityName"}, []string{clv + "cityName"}},
		{"indirizzo", clv + "hasAddress", clv + "Address", []string{clv + "fullAddress"}, []string{clv + "fullAddress"}},
		{"cap", clv + "hasAddress", clv + "Address", []string{clv + "postalCode"}, []string{clv + "postalCode"}},
		{"ordine", "", "", nil, nil},
	}}
	r := linkedRunWithKey(t, w, true, "codice_plesso")
	r.cmd.Reading = CSVReading{}
	if err := json.Unmarshal([]byte(`{
  "rowAction": "PROPOSE",
  "csvPlan": {
    "grain": "Ogni riga è un plesso scolastico, cioè il luogo fisico in cui si svolge il servizio, identificato dal proprio codice.",
    "reason": "La persona conferma che ogni riga è un plesso, anche quando più righe hanno la stessa denominazione. Il profilo mostra 24 codici distinti su 24 righe.",
    "key": ["codice_plesso"],
    "nodes": [
      {"id":"indirizzo","parent":"record","portion":"","path":[{"propertyIri":"https://w3id.org/italia/onto/CLV/hasAddress","direction":"FORWARD","classIri":"https://w3id.org/italia/onto/CLV/Address","key":[],"optionalKey":false}],"reason":"Ogni plesso ha il proprio indirizzo. La persona vuole sapere dove sono le scuole.","evidenceRefs":["indirizzo","cap"]},
      {"id":"citta","parent":"indirizzo","portion":"","path":[{"propertyIri":"https://w3id.org/italia/onto/CLV/hasCity","direction":"FORWARD","classIri":"https://w3id.org/italia/onto/CLV/City","key":[],"optionalKey":false}],"reason":"La colonna comune indica la città dell'indirizzo. La persona conferma che i due comuni sono distinti e accetta un oggetto città per ogni riga.","evidenceRefs":["comune"]}
    ],
    "fields": {
      "codice_plesso": {"node":"record","reader":"IDENTITY","reason":"Codice interno del Comune che identifica il plesso. La persona vuole che sia pubblicato. Termine approvato: urn:ouf:banco:scuole:codicePlessoComunale"},
      "denominazione": {"node":"record","reader":"IDENTITY","reason":"Nome del plesso."},
      "indirizzo": {"node":"indirizzo","reader":"IDENTITY","reason":"Indirizzo completo del plesso. Termine candidato: https://w3id.org/italia/onto/CLV/fullAddress"},
      "cap": {"node":"indirizzo","reader":"IDENTITY","reason":"Codice di avviamento postale dell'indirizzo, mantenuto come testo. Termine candidato: https://w3id.org/italia/onto/CLV/postalCode"},
      "comune": {"node":"citta","reader":"IDENTITY","reason":"Nome della città dell'indirizzo. Termine candidato: https://w3id.org/italia/onto/CLV/cityName"},
      "ordine": {"reason":"Non ho trovato una proprietà adatta. I dati restano nel file."}
    }
  }
}`), r.cmd); err != nil {
		t.Fatal(err)
	}
	items := r.store.items
	// Only the same-object variant must stop before assessment.
	cityChoice := items[2].Disposition
	items[2].Disposition = items[1].Disposition
	if pair := r.cmd.Reading.PropertyConflict(items, 2, items[2].Disposition); pair != nil {
		t.Fatal(pair)
	}
	same := *r.cmd
	same.Reading.Fields = maps.Clone(same.Reading.Fields)
	same.Reading.Fields[items[2].Name] = CSVField{Node: "record"}
	_, conflict := r.step(&same)
	var repeated *CSVKeyPropertyError
	if !errors.As(conflict, &repeated) || len(repeated.Repeated) != 2 || repeated.Repeated[1].Ordinal != 2 || r.store.draft.Terms != nil || r.proposals != 0 {
		t.Fatal(conflict)
	}
	items = r.store.items
	items[2].Disposition = cityChoice
	items[1].Disposition.Kind = "CANDIDATE"
	items[1].Disposition.Publication = nil
	t.Run("exclude after proposal", func(t *testing.T) {
		saved := r.store.draft
		defer func() { r.store.draft = saved }()
		cmd := *r.cmd
		cmd.CommandKey = uuid.NewString()
		cmd.Reading.Fields = maps.Clone(cmd.Reading.Fields)
		cmd.Reading.Fields["ordine"] = CSVField{Node: "record", Reader: "IDENTITY", Reason: "Livello scolastico."}
		if _, err := r.step(&cmd); err != nil || r.store.draft.Terms.Reason != "NO_FIT_CANDIDATE" {
			t.Fatal(err)
		}
		r.store.items[5].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVUnmatchedReason}
		r.store.draft.Revision++
		cmd.ExpectedRevision++
		cmd.CommandKey = uuid.NewString()
		if _, err := r.step(&cmd); err != nil || r.store.draft.Terms.Reason == "NO_FIT_CANDIDATE" {
			t.Fatal(err)
		}
	})
	items = r.store.items
	items[5].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: r.cmd.Reading.Fields["ordine"].Reason}
	t.Run("last column removed", func(t *testing.T) {
		subset := slices.Clone(items)
		subset[2].Disposition = items[5].Disposition
		plan := r.cmd.Reading.detached(subset)
		if strings.Contains(string(plan.Nodes), "hasCity") || !strings.Contains(string(plan.Nodes), "hasAddress") {
			t.Fatal(string(plan.Nodes))
		}
		if _, err := buildCSV(r.store.draft, subset, plan, nil, true); err != nil {
			t.Fatal(err)
		}
	})
	r.alternateKey = name
	r.refuse = func(term string) *orchestration.GatewayResponse {
		if r.paths[len(r.paths)-1] != clv+"hasAddress "+clv+"hasCity "+clv+"cityName" {
			return nil
		}
		a := liveAssessment(root, term, r.active)
		addr := liveAssessment(clv+"Address", clv+"hasAddress", r.active).Terms
		city := liveAssessment(clv+"City", clv+"hasCity", r.active).Terms
		addr[1].Role, city[1].Role = "LINK", "LINK"
		addr[0].Role, city[0].Role = "RANGE_CLASS", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], addr[1], addr[0], city[1], city[0], a.Terms[1]}
		resp := liveResponse(a)
		return &resp
	}
	bad := *r.cmd
	bad.CommandKey = uuid.NewString()
	bad.Reading.Nodes = json.RawMessage(strings.Replace(string(bad.Reading.Nodes), `"comune"`, `"unknown"`, 1))
	_, err := r.step(&bad)
	var correction *CSVKeyPropertyError
	if !errors.As(err, &correction) || correction.Error() != "CSV_NODE_EVIDENCE_INVALID" || correction.NodePlan == nil || r.store.draft.Terms != nil {
		t.Fatal(err)
	}
	if _, err := buildCSV(r.store.draft, items, *correction.NodePlan, nil, true); err != nil {
		t.Fatal("correction", err)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal(err)
	}
	serial := r.store.draft.Terms.Serial
	if _, err := r.step(r.cmd); err != nil || r.store.draft.Terms.Serial != serial {
		t.Fatal("replay", err)
	}
	if j := r.assess(t, nil); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason, r.paths)
	}
	if _, err := r.step(nil); err != nil {
		t.Fatal(err)
	}
	if r.store.rev == nil || !strings.Contains(string(r.store.rev.Basis), `"evidenceRefs":["assessment-3","assessment-4"]`) || !strings.Contains(string(r.store.rev.Basis), `"evidenceRefs":["assessment-2"]`) {
		t.Fatal("node evidence", r.paths)
	}
}
