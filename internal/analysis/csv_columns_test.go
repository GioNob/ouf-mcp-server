package analysis

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// unpublishedCSV is the normal case on a new site: every property is
// verified and none is published. The key column has no property.
func unpublishedCSV(t *testing.T) (TableDraft, []TableReviewItem, CSVReading, int) {
	t.Helper()
	t.Setenv(localSetting, "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, reading := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
	// Add a second property: the shared vector has only one.
	doc := previewObject(d.Start.CSV.Source)
	projection, observed := doc["projection"].(csvObject), doc["observed"].(csvObject)["columns"].(csvObject)
	first := items[len(items)-1]
	projection["header"] = append(projection["header"].([]any), "recapito")
	projection["columns"].(csvObject)["recapito"], observed["recapito"] = projection["columns"].(csvObject)[first.Name], observed[first.Name]
	doc["schemaHash"], _ = rowHash(map[string]any{"schemaVersion": doc["schemaVersion"], "projection": projection})
	d.Start.CSV.Source, _ = json.Marshal(doc)
	d.Start.CSV.Pin.ProfileHash, _ = rowHash(doc)
	pub := *first.Disposition.Publication
	pub.SemanticID += "Recapito"
	items = append(items, TableReviewItem{Ordinal: len(items), Name: "recapito", Disposition: TableDisposition{Kind: "PUBLISHED", Publication: &pub}, Search: first.Search})
	root, local := d.RowClass.ClassRef, -1
	d.RowClass.Candidates = []TableClassCandidate{{ClassRef: root, Published: json.RawMessage("null"), Definition: json.RawMessage(`{"text":"Una sede."}`)}}
	for n := range items {
		p := items[n].Disposition.Publication
		if p == nil {
			if reading.Fields[items[n].Name].Target != nil {
				local = n
			} else {
				items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "non serve"}
			}
			continue
		}
		items[n].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &TableCandidate{TermRef: p.SemanticID, SubjectRef: root, Path: []string{p.SemanticID}, Transform: TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)},
			TableAssessment: liveAssessment(root, p.SemanticID, nil), Origin: TableCandidateRef{RequestID: uuid.NewString(), CandidateID: uuid.NewString()}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash)}}
		fixtureMeaning(&items[n])
	}
	if local < 0 {
		t.Fatal("fixture without a local key")
	}
	reading.Fields = nil
	return d, items, reading, local
}

func TestCSVColumnRole(t *testing.T) {
	d, items, _, local := unpublishedCSV(t)
	b := d.Start.CSV
	var search CSVSearchSummary
	for _, item := range items {
		want := csvToApprove
		switch {
		case item.Ordinal == local:
			want = csvNoProperty
		case item.Disposition.Kind == "EXCLUDE":
			want = csvExcluded
		}
		if got := b.role(item.Disposition, CSVField{}); got != want || b.Searchable(item.Disposition) != (want == csvNoProperty) {
			t.Error(item.Name, got, want)
		}
		search.Observe(b, item.Ordinal, item.Name, item.Disposition, 3)
	}
	if b.role(items[local].Disposition, CSVField{Target: json.RawMessage("{}")}) != csvLocalKey || !search.HasProperty || !slices.Equal(search.Open, []int{local}) {
		t.Fatal("wrong role", search)
	}
	t.Setenv(manifest.CSVMissingTermsSetting, "")
	for _, item := range items {
		if b.role(item.Disposition, CSVField{}).hasProperty() {
			t.Fatal("unpublished property with the option off")
		}
	}
}

func TestCSVPlanWithEveryTermToApprove(t *testing.T) {
	d, items, reading, local := unpublishedCSV(t)
	refused := func(items []TableReviewItem) *CSVKeyPropertyError {
		t.Helper()
		_, err := buildCSV(d, items, reading, nil, true)
		var key *CSVKeyPropertyError
		if !errors.As(err, &key) || key.Ordinal != local {
			t.Fatal(err)
		}
		key.alternatives(d, items, reading, nil)
		return key
	}
	if key := refused(items); key.LocalPlan == nil || !key.Search.HasProperty {
		t.Fatal("no plan before the first publication", key.Error(), key.Search)
	}
	excluded := slices.Clone(items)
	excluded[local].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "errore"}
	if key := refused(excluded); !key.Excluded || key.Error() != ErrCSVKeyExcluded.Error() || key.LocalPlan == nil || key.Intent == "" {
		t.Fatal("excluded key", key.Error(), key.Intent)
	}
	excluded[local].Search.SearchedIntents = []string{"identificativo", "codice identificativo", "identifier"}
	excluded[local].Disposition.CodelistRef = "urn:list"
	if key := refused(excluded); key.LocalPlan != nil || key.Intent != "" || !key.CanSearch {
		t.Fatal("codelist or repeated intent", key)
	}
	excluded[local].Search.Reformulations = MaxColumnReformulations
	if key := refused(excluded); key.CanSearch || key.Intent != "" {
		t.Fatal("exhausted search", key)
	}
	var same []int
	for n, item := range items {
		if item.Disposition.Kind == "CANDIDATE" {
			same = append(same, n)
		}
	}
	repeated := slices.Clone(items)
	repeated[same[1]].Disposition = repeated[same[0]].Disposition
	if key := refused(repeated); key.Error() != ErrCSVPropertyRepeated.Error() || key.LocalPlan != nil || len(key.Repeated) != 2 || key.Repeated[0].Ordinal != same[0] || key.Repeated[1].Name != items[same[1]].Name {
		t.Fatal("repeated property", key.Error(), key.Repeated)
	}
}

// CSV_STALE and CSV_UNSENT restart the journal from the saved reading. The
// local key must not become a column that still needs a property.
func TestCSVRestartKeepsLocalKey(t *testing.T) {
	d, items, reading, local := unpublishedCSV(t)
	saved, changed := reading.withLocalKeys(d.Start.CSV, items)
	if !changed {
		t.Fatal("no local key")
	}
	raw, _ := json.Marshal(CSVRevision{Reading: &saved})
	var rev CSVRevision
	if err := json.Unmarshal(raw, &rev); err != nil {
		t.Fatal(err)
	}
	j := newCSVTerms(CSVCommand{AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: *rev.Reading}, d.Start.CSV.Pin, time.Now(), 0)
	if j.NeedsTerm(items[local]) || !j.IsKey(items[local].Name) {
		t.Fatal("local key needs a term")
	}
	j, err := j.collect(d, items)
	if err != nil || j.Stage == "CHANGE" || len(j.Missing) == 0 || slices.ContainsFunc(j.Missing, func(u CSVTermUse) bool { return u.Ordinal == local && u.Role == "COLUMN" }) {
		t.Fatal("lost local key", err, j)
	}
}

func TestCSVCorrectionTakesAllColumns(t *testing.T) {
	d, items, reading, local := unpublishedCSV(t)
	reading, _ = reading.withLocalKeys(d.Start.CSV, items)
	var open []int
	for n := range items {
		if n != local && items[n].Disposition.Kind == "EXCLUDE" {
			items[n].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
			open = append(open, n)
		}
	}
	if len(open) == 0 {
		n := slices.IndexFunc(items, func(i TableReviewItem) bool { return i.Disposition.Kind == "CANDIDATE" })
		items[n].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
		open = append(open, n)
	}
	j, err := collectCSVTerms(d, items, CSVCommand{AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: reading})
	if err != nil || j.Stage != "CHANGE" || j.Reason != "NO_FIT_CANDIDATE" {
		t.Fatal(err, j)
	}
	d.Terms = j
	var got []int
	for _, item := range d.CSVCorrection(items, nil).Items {
		got = append(got, item.Ordinal)
	}
	if !slices.Equal(got, open) {
		t.Fatal("columns one at a time", got, open)
	}
	// Once they are decided the same plan is offered on the new revision.
	for _, n := range open {
		items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: CSVUnmatchedReason}
	}
	fresh := *j
	d.Terms, d.Revision = &fresh, d.Revision+1
	if next := d.CSVCorrection(items, nil); next.CSVPlan == nil || Digest(*next.CSVPlan) != Digest(reading) {
		t.Fatal("plan lost after the decision")
	}
}

func TestCSVStoppedProposalResumes(t *testing.T) {
	base, _, _, i, ctx := interactiveCSV(t)
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	reading := CSVReading{Grain: "Una riga"}
	rev := CSVRevision{State: "VERIFYING", Revision: 1, Serial: 4, DraftRevision: base.Revision, CommandKey: uuid.NewString(), Reading: &reading, Attempts: MaxRetryAttempts, Started: time.Now().UTC().Add(-30 * time.Hour), BasisHash: "basis"}
	stopped := rev
	stopped.stop(orchestration.AttemptBudgetCode)
	key := stopped.RecoveryKey()
	if stopped.State != "HELD" || stopped.StoppedAt != "VERIFYING" || key == "" || key == rev.CommandKey {
		t.Fatal("no way out", stopped.StoppedAt, key)
	}
	store := &liveStore{draft: base, rev: &stopped}
	c := Coordinator{Store: store}
	cmd := CSVCommand{AnalysisID: base.AnalysisID, CommandKey: key, Action: "PROPOSE", ExpectedRevision: base.Revision, Reading: reading}
	next, err := c.resumeCSV(ctx, i, "", base, stopped, cmd)
	if err != nil || next.State != rev.State || next.BasisHash != rev.BasisHash || next.CommandKey != rev.CommandKey || !stopped.CanAdvance(next) || !next.Deadline(base.Start).After(time.Now()) || next.RecoveryKey() != "" {
		t.Fatal("not resumed", err, next.State)
	}
	changed := next
	changed.BasisHash = "other"
	if stopped.CanAdvance(changed) {
		t.Fatal("resume changed the proposal")
	}
	cmd.Reading.Grain = "Altro"
	if _, err = c.resumeCSV(ctx, i, "", base, stopped, cmd); !errors.Is(err, ErrKeyReuse) {
		t.Fatal("another plan resumed", err)
	}
	for _, reason := range []string{"GROUP_OVERLAP", ErrEpochChanged.Error()} {
		final := rev
		final.stop(reason)
		if final.RecoveryKey() != "" {
			t.Fatal("unsafe resume", reason)
		}
	}
	spent := stopped
	if spent.Dispatches = MaxRetryAttempts; spent.RecoveryKey() != "" {
		t.Fatal("no delivery is left")
	}
	// A person may decide after days. MCP does not stop that wait.
	rev.Attempts = 1
	rev.Due = time.Now().Add(time.Minute)
	waiting := rev
	waiting.State = "IN_REVIEW"
	waiting.checkDeadline(base.Start)
	rev.checkDeadline(base.Start)
	if waiting.State != "IN_REVIEW" || rev.State != "VERIFYING" {
		t.Fatal("wrong deadline", waiting.State, rev.State)
	}
	waiting.Reading = nil
	if waiting.checkDeadline(base.Start); waiting.State != "IN_REVIEW" || waiting.StoppedAt != "" {
		t.Fatal("changed with missing terms off", waiting.State)
	}
}

func TestCSVUnusableClassDoesNotStopTheOthers(t *testing.T) {
	d, _, snap, _, _ := interactiveCSV(t)
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	now := time.Now().UTC()
	scoped, _ := json.Marshal(BatchStartBinding{Installation: "fixture", Workload: "mcp", Issuer: "issuer", Scope: []string{"ouf.managed-source.preview", "ouf.semantic.discovery"}, TableDiscoveryVersion: 1, TableMandate: true})
	d.Start.Mandate.StartBinding = base64.RawURLEncoding.EncodeToString(scoped) + "." + strings.Repeat("A", 43)
	definition := csvObject{"text": "Una sede.", "predicate": "urn:label", "sourceRef": "urn:source", "release": "one", "fileSha256": strings.Repeat("a", 64)}
	var evidence csvObject
	candidate := func(ref string) csvObject {
		c := csvObject{"classRef": ref, "definition": definition, "published": nil, "evidence": []any{}, "gaps": []any{}}
		if evidence != nil && ref == "urn:specimen:Albero" {
			c["evidence"] = []any{evidence}
		}
		return c
	}
	long := "urn:" + strings.Repeat("x", 509)
	state := TableWorkState{Stage: TableRowClasses}
	var sent []string
	run := func(refs ...string) TableWorkResult {
		t.Helper()
		var candidates []any
		for _, ref := range refs {
			candidates = append(candidates, candidate(ref))
		}
		reply := csvObject{"catalogHash": d.CatalogHash, "recommendedRef": refs[0], "candidates": candidates}
		w := BatchWorker{Manifest: snap, Mandates: csvDispatch{t: t, reply: reply, capture: &sent, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}, Now: func() time.Time { return now }}
		job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, Lease: now.Add(BatchLease), Revision: 1, Columns: []TableWorkItem{{Ordinal: -1, State: state}}}
		res, err := w.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil || len(res) != 1 {
			t.Fatal(err)
		}
		return res[0]
	}
	got := run(long, "urn:specimen:Sede")
	if got.BlockCode != "" || got.RowClass == nil || len(got.RowClass.Candidates) != 1 || got.RowClass.Candidates[0].ClassRef != "urn:specimen:Sede" || got.RowClass.RecommendedRef != "" {
		t.Fatalf("one candidate stopped the practice %+v", got)
	}
	// The class named by the person comes first and survives the cut to three.
	for _, exact := range []bool{true, false} {
		state = TableWorkState{Stage: TableRowClasses, Intent: "Albero monumentale"}
		details := csvObject{"hint": state.Intent}
		if exact {
			details["match"] = "EXACT"
		}
		evidence = csvObject{"code": "HINT_CLASS_LABEL", "details": details}
		got = run("urn:specimen:Albero", "urn:specimen:Via", "urn:specimen:Comune", "urn:specimen:Sito", "urn:specimen:Cap")
		if c := got.RowClass; c == nil || len(c.Candidates) != 3 || c.Candidates[0].ClassRef != "urn:specimen:Albero" || c.ClassRef != "" || c.Hint != state.Intent || c.HintExact != exact || c.Repeated(" albero  MONUMENTALE ") != exact || c.Repeated("albero") {
			t.Fatalf("lost the person's class %+v", got)
		}
	}
	// An older Semantic does not mark the match: the offer itself shows it.
	evidence = nil
	for hint, exact := range map[string]bool{"urn:specimen:AlberoMonumentale": true, "albero monumentale": true, "AlberoMonumentale": true, "una sede": true, "Albero": false, "un albero monumentale": false, "Via Roma": false} {
		state.Intent = hint
		if c := run("urn:specimen:Via", "urn:specimen:AlberoMonumentale").RowClass; c == nil || c.HintExact != exact {
			t.Errorf("%q: %+v", hint, c)
		}
	}
	state = TableWorkState{Stage: TableRowClasses}
	if got = run(long); got.BlockCode != "" || got.RowClass == nil || len(got.RowClass.Candidates) != 0 {
		t.Fatalf("no way to search again %+v", got)
	}
}

func TestCSVSharedPropertyPlan(t *testing.T) {
	d, items, r := csvFixture(t)
	d.Start.CSV.Pin.AccessPolicyRef = csvAccessPolicy
	items[2].Disposition = items[1].Disposition
	r.Nodes = json.RawMessage(`[{"id":"child","portion":"","parent":"record","evidenceRefs":["file"],"reason":"relation","path":[{"direction":"FORWARD","propertyIri":"urn:test:relation","classIri":"urn:test:entity","key":[],"optionalKey":false}]}]`)
	r.Fields = map[string]CSVField{items[2].Name: {Node: "child", DependsOn: []string{items[0].Name}}}
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	again, err := BuildCSV(d, items, r, nil)
	if err != nil || rev.BasisHash != again.BasisHash || !slices.Equal(rev.Basis, again.Basis) {
		t.Fatal("unstable plan", err)
	}
	var model RowModel
	if json.Unmarshal(rev.Basis, &model) != nil || len(model.Plan.Leaves[1].DependsOn) != 0 || !slices.Equal(model.Plan.Leaves[2].DependsOn, []string{items[0].Name}) {
		t.Fatal("dependencies crossed nodes")
	}
	for _, open := range [][]int{{1}, {0, 2}} {
		if _, _, err := rev.accessBasis(2, open); !errors.Is(err, ErrCSVPropertyAccess) {
			t.Error("partial grant", open, err)
		}
	}
	if _, _, err := rev.accessBasis(2, []int{0, 1, 2}); err != nil {
		t.Error(err)
	}
}

func TestCSVSharedPropertyRules(t *testing.T) {
	for _, domain := range []struct{ field, linked, term string }{
		{"autore", "editore", "urn:books:label"},
		{"porto", "nave", "urn:fleet:code"},
	} {
		items := []TableReviewItem{{Name: domain.field}, {Name: domain.linked, Ordinal: 1}}
		leaf := func(node string) csvObject {
			return csvObject{"action": "INCLUDE", "reader": "IDENTITY", "dataAccessLabel": "RESTRICTED",
				"target": csvObject{"node": node, "propertyIri": domain.term, "role": "PROPERTY"}}
		}
		a, b := leaf("record"), leaf(domain.linked)
		leaves := []csvObject{a, b}
		var src csvSource
		src.Projection.Columns = map[string]struct{ Type string }{domain.field: {"string"}, domain.linked: {"number"}}
		if err := repeatedProperty(items, leaves, src); !errors.Is(err, ErrCSVPropertyType) {
			t.Error(domain, err)
		}
		if err := repeatedProperty(items, leaves, csvSource{}); err != nil {
			t.Error(domain, err)
		}
		for key, change := range map[string]any{"reader": "VALUE_MAP_V2", "transformations": json.RawMessage(`[{"id":"trim"}]`), "dataAccessLabel": "OPEN"} {
			b = leaf(domain.linked)
			b[key] = change
			want := "CSV_PROPERTY_RULE_CONFLICT"
			if key == "dataAccessLabel" {
				want = "CSV_PROPERTY_ACCESS_CONFLICT"
			}
			if err := repeatedProperty(items, []csvObject{a, b}, csvSource{}); err == nil || err.Error() != want {
				t.Error(domain, key, err)
			}
		}
	}
}

func TestCSVLegacyPropertyBytes(t *testing.T) {
	t.Setenv(localSetting, "true")
	d, items, r := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(rev.Basis)); got != "bb6c4b4f065af7dbb9d1a8a71dc837969df2b67c2abbf7b7d5766220b3c6ab7d" {
		t.Fatal(got)
	}
}

func TestCSVNodeProperty(t *testing.T) {
	items := []TableReviewItem{{Name: "a"}, {Name: "b", Ordinal: 1}}
	items[0].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: &PublishedMatch{SemanticID: "urn:p"}}
	r := CSVReading{Fields: map[string]CSVField{"a": {Node: "record"}, "b": {Node: "other"}}}
	var scope *CSVReviewScope
	blocked := func(n int) bool { return scope.BlocksProperty(r.PropertyUse(items, items[n], "urn:p"), n) }
	if blocked(1) {
		t.Error("blocked independent node")
	}
	leaves := []csvObject{{"action": "INCLUDE", "target": csvObject{"node": "record", "propertyIri": "urn:p"}}, {"action": "INCLUDE", "target": csvObject{"node": "other", "propertyIri": "urn:p"}}}
	if err := repeatedProperty(items, leaves, csvSource{}); err != nil {
		t.Error(err)
	}
	if CSVRejection(orchestration.RowPropose, 422, "CSV_NATIVE_PROPERTY") == nil {
		t.Error("uncertain refusal")
	}
	items[1].Disposition = items[0].Disposition
	if pair := r.PropertyConflict(items, 0, items[0].Disposition); pair != nil {
		t.Fatal(pair)
	}
	if blocked(0) {
		t.Error("linked choice displaced row")
	}
	r.Fields["b"] = CSVField{}
	leaves[1]["target"].(csvObject)["node"] = "record"
	if !blocked(1) || !errors.Is(repeatedProperty(items, leaves, csvSource{}), ErrCSVPropertyRepeated) {
		t.Fatal("duplicate on record")
	}
	for _, action := range []string{"EXCLUDE", "LOCAL_KEY"} {
		if action == "EXCLUDE" {
			leaves[0]["action"] = "EXCLUDE"
			items[0].Disposition.Kind = "EXCLUDE"
		} else {
			leaves[0]["action"] = "INCLUDE"
			raw := json.RawMessage(`{"node":"record","role":"LOCAL_KEY"}`)
			leaves[0]["target"] = raw
			r.Fields["a"] = CSVField{Target: raw}
			items[0].Disposition.Kind = "PUBLISHED"
		}
		if repeatedProperty(items, leaves, csvSource{}) != nil || blocked(1) {
			t.Fatal(action)
		}
	}
}

func TestCSVPropertyOffersAcrossPages(t *testing.T) {
	items := []TableReviewItem{{Name: "a", Disposition: TableDisposition{Kind: "PUBLISHED", Publication: &PublishedMatch{SemanticID: "urn:used"}}}, {Ordinal: 1, Name: "b"}}
	used := TableCandidate{TermRef: "urn:used", TableAssessment: TableAssessment{Verdict: "FIT"}}
	v := TableDisposition{Kind: "CANDIDATE", Preferred: &used, ReasonCode: CSVMeaningRequired,
		Alternatives: []TableCandidate{used, {TermRef: "urn:free"}}, MeaningOptions: []CSVMeaningOption{{TermRef: "urn:used"}, {TermRef: "urn:free"}}}
	items[1].Disposition = v
	d := TableDraft{Items: []TableItem{{Ordinal: 1, Name: "b", Disposition: v}}}
	d.FilterCSVProperties(items, nil)
	got := d.Items[0].Disposition
	if got.Preferred != nil || len(got.MeaningOptions) != 1 || got.MeaningOptions[0].TermRef != "urn:free" || len(got.Alternatives) != 1 || got.Alternatives[0].TermRef != "urn:free" || len(v.MeaningOptions) != 2 {
		t.Fatal(got)
	}
	v.MeaningOptions = v.MeaningOptions[:1]
	d.Items[0].Disposition = v
	d.FilterCSVProperties(items, nil)
	if len(d.CSVRepeated) != 2 || d.Items[0].Disposition.Kind != "OPEN" {
		t.Fatal(d.CSVRepeated)
	}
}

func TestCSVRowPropertyKeepsLinkedChoice(t *testing.T) {
	items := []TableReviewItem{{Name: "first"}, {Name: "last", Ordinal: 1}}
	c := TableCandidate{TermRef: "urn:p", TableAssessment: TableAssessment{Verdict: "FIT"}}
	j := CSVTerms{Stage: "ASSESS", Index: 1, Linked: map[int]TableCandidate{0: c}}
	j.Command.Reading.Fields = map[string]CSVField{"first": {Node: "linked"}}
	j.acceptProperty(j.withLinked(items), 1, c)
	if j.Stage == "CHANGE" || j.Repeated != nil {
		t.Fatal(j.Stage, j.Index, j.Repeated)
	}
}

func TestCSVRepeatedPropertyUnlocksReady(t *testing.T) {
	j := CSVTerms{Stage: "READY", Repeated: []CSVColumnRef{{Ordinal: 1}, {Ordinal: 0}}}
	j.transitionTerms(noFit)
	if j.Active() || j.Index != 0 || j.Reason != ErrCSVPropertyRepeated.Error() {
		t.Fatal(j.Stage, j.Index, j.Reason)
	}
}

func TestCSVHeldPropertyRead(t *testing.T) {
	run := newLinkedRun(t, linkedWorlds()["luogo"], true)
	r := CSVRevision{CommandKey: uuid.NewString(), State: CSVUncertain, Delivery: DeliveryUncertain, Reading: &run.cmd.Reading, Dispatches: 1, Serial: 4, Basis: json.RawMessage(`{"contract":"ouf.row-model.v2"}`)}
	r.RequestHash, _ = mutationHash("PROPOSE", r.proposal(run.store.draft.Start))
	r.stop("OWNER_REQUEST_FAILED")
	run.store.rev = &r
	if got, err := run.step(nil); err != nil || got.State != "HELD" {
		t.Fatal(got.State, err)
	}
	run.store.draft.CSVPropertyRefused = true
	for range 2 {
		got, err := run.step(nil)
		if err != nil || got.State != CSVRefused || got.Serial != 5 || run.proposals != 0 || !CSVEditable(got.State) {
			t.Fatal(got.State, got.Serial, err)
		}
	}
}

func TestCSVHeldPropertyEvidence(t *testing.T) {
	d, _, reading := csvFixture(t)
	r := CSVRevision{CommandKey: uuid.NewString(), State: CSVUncertain, Delivery: DeliveryUncertain, Reading: &reading, Dispatches: 1, Serial: 4, Basis: json.RawMessage(`{"contract":"ouf.row-model.v2"}`)}
	r.RequestHash, _ = mutationHash("PROPOSE", r.proposal(d.Start))
	r.stop("OWNER_REQUEST_FAILED")
	key, hash := r.HeldProposalClaim(d.Start)
	if key != r.CommandKey || len(hash) != 64 || !r.CanAdvance(r.propertyRefusal()) {
		t.Fatal(key, hash)
	}
	stale := r.propertyRefusal()
	stale.Serial++
	if r.CanAdvance(stale) {
		t.Fatal("stale refusal")
	}
	r.EarlierUnknown = true
	if k, _ := r.HeldProposalClaim(d.Start); k != "" || r.CanAdvance(r.propertyRefusal()) {
		t.Fatal("prior unknown")
	}
	r.EarlierUnknown = false
	r.OwnerVersion++
	if k, _ := r.HeldProposalClaim(d.Start); k != "" {
		t.Fatal("different proposal")
	}
}

// The owner reads the same file in PropertyRuleAgreementTest. A stricter copy
// here refuses a card that the owner has already accepted and published.
func TestPropertyRuleAgreesWithTheOwner(t *testing.T) {
	raw, err := os.ReadFile("testdata/property-rule-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []struct {
			Name        string
			Left, Right csvObject
			Conflict    string
		}
	}
	if err = json.Unmarshal(raw, &file); err != nil || len(file.Cases) == 0 {
		t.Fatal("cases", err)
	}
	items := []TableReviewItem{{Name: "a"}, {Name: "b", Ordinal: 1}}
	for _, c := range file.Cases {
		for _, pair := range [][]csvObject{{c.Left, c.Right}, {c.Right, c.Left}} {
			got := ""
			if err := repeatedProperty(items, pair, csvSource{}); err != nil {
				got = err.Error()
			}
			if got != c.Conflict {
				t.Errorf("%s: %q, want %q", c.Name, got, c.Conflict)
			}
		}
	}
}
