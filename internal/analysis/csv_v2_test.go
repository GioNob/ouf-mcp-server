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

// Downstream fixtures start after the column decision. Keep the historical
// wording for tests that compare byte-for-byte plan fingerprints.
func fixtureMeaning(item *TableReviewItem) {
	v := &item.Disposition
	o := CSVMeaningOption{CSVMeaningText: CSVMeaningText{Label: item.Name}}
	if v.Preferred != nil {
		o.TermRef, o.AssessRef = v.Preferred.TermRef, v.Preferred.AssessRef
	} else if v.Publication != nil {
		o.TermRef = v.Publication.SemanticID
	} else {
		return
	}
	v.ReasonCode, v.Reason, v.MeaningOptions = CSVMeaningChosen, "Proprietà pubblicata selezionata dalla discovery.", []CSVMeaningOption{o}
}

func csvFixture(t *testing.T) (TableDraft, []TableReviewItem, CSVReading) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(RowUnitsSetting, "")
	t.Setenv(TableCatalogSetting, "")
	raw := rowV2Fixture(t, "esempi/liste")
	var m RowModel
	if json.Unmarshal(raw, &m) != nil {
		t.Fatal("model")
	}
	src, _ := json.Marshal(previewObject(raw)["source"])
	u := m.Source.UnitProfileRef
	p := Profile{AssetID: uuid.NewString(), ProfileID: u.ProfileID, Version: u.Version, UnitRef: u.UnitRef, SchemaHash: u.SchemaHash, ColumnCount: 3}
	pin := CSVPin{Tenant: m.Tenant, SourceID: m.Source.SourceID, AssetID: p.AssetID, PracticeRef: uuid.NewString(), Unit: u, Catalog: m.Catalog, Contracts: []string{rowV2, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}, State: "ACTIVE", Generation: "release", Version: 1, EligibleFrom: time.Now().UTC().Add(-time.Hour), Classifications: []json.RawMessage{}, SharedLists: []json.RawMessage{}, Points: []json.RawMessage{}, ProfileHash: m.Result.Binding.ProfileHash, FileHash: previewObject(src)["observed"].(map[string]any)["fileHash"].(string)}
	binding := &CSVBinding{PracticeVersion: 1, Pin: pin, ModelID: uuid.NewString(), Source: src}
	start := BatchStart{CSV: binding, ID: strings.Repeat("b", 64), Profile: p, TableDiscoveryVersion: 1, FileContracts: rowV2Contracts()}
	d := TableDraft{Start: start, AnalysisID: start.ID, Revision: 4, Phase: "DRAFT", CatalogHash: strings.TrimPrefix(pin.Catalog.Hash, "sha256:"), RowClass: TableRowClass{ClassRef: m.Plan.Roots["record"]}}
	items := []TableReviewItem{}
	for n, l := range m.Plan.Leaves {
		disp := TableDisposition{Kind: "PUBLISHED", Publication: &PublishedMatch{SemanticID: l.Target["propertyIri"].(string), SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: m.Catalog.PublicationSetID}}
		if n == 2 {
			disp = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
		}
		items = append(items, TableReviewItem{Ordinal: n, Name: l.Field, Disposition: disp})
		fixtureMeaning(&items[n])
	}
	return d, items, CSVReading{Grain: m.Plan.Grain, Key: []string{items[0].Name}, Reason: "Identità osservata nel lotto"}
}

func TestCSVRepeatedNodePositions(t *testing.T) {
	var m RowModel
	if err := json.Unmarshal([]byte(`{"plan":{"nodes":[{"path":[{"key":[]},{"key":["zona","numero"]}]}]},"result":{"rules":[{"code":"NODE_KEY_REPEATED","owner":"SEMANTIC","phase":"VALUES","status":"FAIL","counterexample":"NODE_1_STEP_2 COLUMNS [3, 1]"}]}}`), &m); err != nil {
		t.Fatal(err)
	}
	header := []string{"numero", "titolo", "zona"}
	got := repeatedKeys(&m, header)
	if len(got) != 1 || got[0].Node != 1 || got[0].Step != 2 || !slices.Equal(got[0].Columns, []int{3, 1}) {
		t.Fatal(got)
	}
	for _, invalid := range []string{"NODE_1_STEP_2 COLUMNS [1, 3]", "NODE_2_STEP_1 COLUMNS [3, 1]", "NODE_1_STEP_2 COLUMNS [3, 1] riservato"} {
		m.Result.Rules[0].Counterexample = invalid
		if repeatedKeys(&m, header) != nil {
			t.Error("unbound reference")
		}
	}
}

func TestCSVKeyRequiresPublishedProperty(t *testing.T) {
	d, items, reading := csvFixture(t)
	for _, kind := range []string{"OPEN", "EXCLUDE", "CANDIDATE", "PROPOSE", "PUBLISHED"} {
		items[0].Disposition = TableDisposition{Kind: kind, Reason: "Da verificare"}
		if _, err := BuildCSV(d, items, reading, nil); err == nil || SafeError(err) != "CSV_KEY_PROPERTY_REQUIRED" {
			t.Errorf("%s: %v", kind, err)
		}
	}
	reading.Key = []string{"unknown"}
	if _, err := BuildCSV(d, items, reading, nil); err != ErrProfile {
		t.Fatal(err)
	}
}

func TestCSVLocalListIdentifier(t *testing.T) {
	d, items, r := csvFixture(t)
	r.Fields = map[string]CSVField{"lista": {NativeList: json.RawMessage(`{"kind":"LIST"}`)}}
	for _, kind := range []string{"PUBLISHED", "OPEN"} {
		if kind == "OPEN" {
			items[1].Disposition = TableDisposition{Kind: kind}
		}
		rev, err := BuildCSV(d, items, r, nil)
		if err != nil {
			t.Error(kind, err)
			continue
		}
		var m RowModel
		if json.Unmarshal(rev.Basis, &m) != nil || m.Plan.Leaves[1].Target["propertyIri"] != "http://purl.org/dc/terms/identifier" {
			t.Error(kind, "wrong list identifier")
		}
		rev.State = "VERIFYING"
		if err := rev.verified(d.Start, csvReply(t, d.Start, rev, true)); err != nil {
			t.Error(kind, err)
		}
		doc := previewObject(rev.Basis)
		doc["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)["target"].(csvObject)["propertyIri"] = "urn:ns:dcterms:identifier"
		rev.Basis, _ = json.Marshal(doc)
		rev.BasisHash, _ = rowHash(doc)
		rev.State = "VERIFYING"
		if rev.verified(d.Start, csvReply(t, d.Start, rev, true)) == nil {
			t.Error("fixture term on a live practice")
		}
	}
}

func TestCSVKeySkipsNativeListAlternative(t *testing.T) {
	d, items, reading := csvFixture(t)
	items[0].Disposition, items[2].Disposition = items[2].Disposition, items[0].Disposition
	source := previewObject(d.Start.CSV.Source)
	observed := source["observed"].(csvObject)
	observed["columns"].(csvObject)[items[2].Name].(csvObject)["distinctCount"] = observed["rowCount"]
	d.Start.CSV.Source, _ = json.Marshal(source)
	d.Start.CSV.Pin.ProfileHash, _ = rowHash(source)
	reading.Fields = map[string]CSVField{items[1].Name: {NativeList: json.RawMessage(`{"kind":"LIST"}`)}}
	alternative := reading
	alternative.Key = []string{items[2].Name}
	if _, err := BuildCSV(d, items, alternative, nil); err != nil {
		t.Fatal("invalid second candidate", err)
	}
	_, err := BuildCSV(d, items, reading, nil)
	key, ok := err.(*CSVKeyPropertyError)
	if !ok {
		t.Fatal(err)
	}
	key.alternatives(d, items, reading, nil)
	if len(key.AlternativeFailures) == 0 {
		t.Fatal("missing failed alternative diagnosis")
	}
	if key.OtherPlan == nil || !slices.Equal(key.OtherPlan.Key, []string{items[2].Name}) {
		t.Fatalf("missing usable key after native list: %+v", key.OtherPlan)
	}
	if _, err := BuildCSV(d, items, *key.OtherPlan, nil); err != nil {
		t.Fatal(err)
	}
}

func TestCSVIndependentSchemaHashes(t *testing.T) {
	d, items, reading := csvFixture(t)
	s := d.Start
	s.Profile.SchemaHash = "sha256:" + strings.Repeat("c", 64)
	s.CSV.Pin.Unit.SchemaHash = s.Profile.SchemaHash
	obj := previewObject(s.CSV.Source)
	obj["unitProfileRef"].(csvObject)["schemaHash"] = s.Profile.SchemaHash
	s.CSV.Source, _ = json.Marshal(obj)
	s.CSV.Pin.ProfileHash, _ = rowHash(obj)
	if err := s.checkRowSelection(s.CSV.Pin.Tenant); err != nil {
		t.Error(err)
	}
	d.Start = s
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.State = "VERIFYING"
	if err = rev.verified(s, csvReply(t, s, rev, true)); err != nil {
		t.Fatal("different schema hashes in verified model", err)
	}
	obj["schemaHash"] = s.Profile.SchemaHash
	s.CSV.Source, _ = json.Marshal(obj)
	s.CSV.Pin.ProfileHash, _ = rowHash(obj)
	if s.checkRowSelection(s.CSV.Pin.Tenant) == nil {
		t.Fatal("invalid projection hash with valid H(source)")
	}
}
func TestCSV_C01_C02_C04(t *testing.T) {
	d, _, _ := csvFixture(t)
	s := d.Start
	if err := s.checkRowSelection(s.CSV.Pin.Tenant); err != nil {
		t.Fatal(err)
	}
	body := csvCreate(s.Profile, s.CSV.Pin.Tenant)
	raw, _ := json.Marshal(body)
	if _, ok := closedFields(raw, "assetId", "contract", "unitProfileRef", "commandKey"); !ok || body["commandKey"] != csvCreate(s.Profile, s.CSV.Pin.Tenant)["commandKey"] {
		t.Fatal(string(raw))
	}
	b, _ := json.Marshal(s.CSV)
	var restored CSVBinding
	if json.Unmarshal(b, &restored) != nil || restored.Validate(s.CSV.Pin.Tenant, s.Profile) != nil {
		t.Fatal("restart")
	}
	restored.Pin.FileHash = "sha256:" + strings.Repeat("0", 64)
	if restored.Validate(s.CSV.Pin.Tenant, s.Profile) == nil {
		t.Fatal("file drift")
	}
	t.Setenv(manifest.RowModelV2Setting, "false")
	if s.checkRowSelection(s.CSV.Pin.Tenant) == nil {
		t.Fatal("silent downgrade")
	}
	s.CSV = nil
	s.FileContracts = RowContracts{}
	if s.checkRowSelection("historical") != nil {
		t.Fatal("disabled path")
	}
}

func TestCSV_C03_N09(t *testing.T) {
	for _, op := range []string{BatchTool, "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates", TableRowClasses, TableAssess} {
		if !mandateOperation(1, op) || mandateOperation(0, op) != (op != TableAssess && op != TableRowClasses) {
			t.Fatal(op)
		}
	}
	for _, op := range []string{"semantic.discovery.adopt", "source.onboarding.review.prepare", "semantic.approval.request"} {
		if mandateOperation(1, op) {
			t.Fatal(op)
		}
	}
}

func TestCSV_C05_C06_C08_C10_C11(t *testing.T) {
	d, items, _ := csvFixture(t)
	s := d.Start
	raw, err := s.CSV.classes(s.ID)
	if _, ok := closedFields(raw, "analysisId", "profile", "profileSummary", "catalogHash", "hints"); err != nil || !ok {
		t.Fatal(string(raw), err)
	}
	profile := previewObject(raw)["profile"].(map[string]any)
	if profile["profileDigest"] != strings.TrimPrefix(s.CSV.Pin.ProfileHash, "sha256:") {
		t.Fatal(profile)
	}
	pub := items[0].Disposition.Publication
	option := TableWorkOption{TermRef: pub.SemanticID, Publication: pub}
	target := tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)
	target.Transform.ID = "IDENTITY"
	in, ctx, err := s.CSV.assessment(TableAssessInput{AnalysisID: s.ID, ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: target}, option, nil)
	if _, ok := closedFields(in, "analysisId", "candidate", "target", "expectedRevision"); !ok || err != nil {
		t.Fatal(err)
	}
	if _, ok := closedFields(ctx, "profile", "catalogHash", "rowClassRef", "targetContextDigest", "targetProfile"); !ok {
		t.Fatal(string(ctx))
	}
	if !strings.Contains(string(in), "IDENTITY") || !strings.Contains(string(in), pub.RevisionID) || !strings.Contains(string(in), pub.SemanticID) {
		t.Fatal(string(in))
	}
	invalid := int64(1)
	_, counted, e := s.CSV.assessment(TableAssessInput{AnalysisID: s.ID, ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: target}, option, &invalid)
	if e != nil || !strings.Contains(string(counted), `"invalidCount":1`) {
		t.Fatal("lost invalid count")
	}
	if previewObject(ctx)["targetContextDigest"] != "ebca2a9212d10f971761256b6d3cdce3d5993db352e900e71bb2125b53badc32" {
		t.Fatal(string(ctx))
	}
	key := uuid.NewString()
	candidate := TableCandidate{AssessmentBinding: tableAssessmentBinding(s, d.RowClass.ClassRef, d.CatalogHash), TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), ExpiresAt: time.Now().Add(time.Hour)}}
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeAdoption})
	_, args, _, _, err := reviewRequestFor(TableReviewJob{Draft: d, Disposition: TableDisposition{Preferred: &candidate}, Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: key}}, time.Now(), resume)
	if err != nil || args["analysisId"] != s.ID || args["commandKey"] != key || args["assessRef"] != candidate.AssessRef || len(args) != 3 {
		t.Fatal(args, err)
	}
	candidate.Origin.TermRef, candidate.TermRef, candidate.BindingHash = pub.RevisionID, pub.SemanticID, strings.Repeat("f", 64)
	job := TableReviewJob{Draft: d, Disposition: TableDisposition{Preferred: &candidate}, Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: key}}
	if _, ok := closedFields(adoptionContext(job), "profileDigest", "catalogHash", "rowClassRef"); !ok {
		t.Fatal("context")
	}
	adopted := csvObject{"requestId": nil, "candidateId": nil, "artifactId": uuid.NewString(), "semanticId": pub.SemanticID, "semanticVersion": "1", "revisionId": pub.RevisionID, "publicationSetId": pub.PublicationSetID, "expectedRowVersion": 1, "status": "ACTIVE", "origin": "PUBLISHED", "assessRef": candidate.AssessRef, "targetOrdinal": 0, "bindingHash": candidate.BindingHash}
	accept := func(job TableReviewJob) bool {
		raw, _ := json.Marshal(adopted)
		return tableReviewResponse(&job, false, raw) == ""
	}
	if !accept(job) {
		t.Fatal("adoption")
	}
	adopted["targetOrdinal"] = 1
	if accept(job) {
		t.Fatal("wrong ordinal")
	}
	adopted["targetOrdinal"] = 0
	adopted["extra"] = true
	if accept(job) {
		t.Fatal("unknown adoption field")
	}
	get, _ := json.Marshal(map[string]any{"semanticId": pub.SemanticID, "semanticVersion": "1", "revisionId": pub.RevisionID, "publicationSetId": pub.PublicationSetID, "artifactType": "PROPERTY", "status": "ACTIVE"})
	if !s.CSV.published(get, *pub, "PROPERTY") || s.CSV.published(get, *pub, "CLASS") {
		t.Fatal("publication")
	}
	pub.PublicationSetID = uuid.NewString()
	if s.CSV.accepts(*pub) {
		t.Fatal("outside release")
	}
}

func TestCSV_C12_C13_N01_N02_N10_N12_N13(t *testing.T) {
	d, items, r := csvFixture(t)
	first, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	doc := previewObject(first.Basis)
	leaves := doc["plan"].(map[string]any)["leaves"].([]any)
	if len(leaves) != len(items) || doc["result"] != nil || leaves[0].(map[string]any)["target"].(map[string]any)["role"] != "IDENTITY" || leaves[2].(map[string]any)["verdict"] != "ABSTAIN" {
		t.Fatal("coverage")
	}
	first.State = "CHANGES_REQUESTED"
	first.Feedback = []CSVFeedback{{Section: "IDENTITY", Target: "all", Comment: "verificare"}}
	r.Answer = "Rettifica motivata"
	r.Key = []string{items[1].Name}
	second, err := BuildCSV(d, items, r, &first)
	if err != nil || second.Revision != 2 || second.BasisHash == first.BasisHash || !slices.Equal(second.Recheck, []string{items[0].Name, items[1].Name, items[2].Name}) {
		t.Fatal(err, second.Recheck)
	}
	for _, key := range [][]string{{items[2].Name}, {items[0].Name, items[0].Name}, {items[0].Name, items[1].Name}} {
		r.Key = key
		if _, err = BuildCSV(d, items, r, &first); err == nil {
			t.Fatal(key)
		}
	}
	r.Key = []string{items[0].Name}
	r.Nodes = json.RawMessage(`[{"id":"child","portion":"","parent":"record","evidenceRefs":["file"],"reason":"relation","path":[{"direction":"FORWARD","propertyIri":"urn:test:relation","classIri":"urn:test:entity","key":["` + items[2].Name + `"],"optionalKey":false}]}]`)
	if _, err = BuildCSV(d, items, r, &first); err == nil {
		t.Fatal("dependent on excluded field")
	}
	r.Nodes = nil
	if _, err := d.Start.CSV.snapshot().identity([]CSVGroup{{ID: "excluded", Action: "EXCLUDE"}, {ID: "all", Action: "INCLUDE", Scope: "LOT", Key: r.Key, Reason: "key"}}); err == nil {
		t.Fatal("unexplained row exclusion")
	}
	items[2].Disposition = TableDisposition{Kind: "EXCLUDE"}
	if _, err = BuildCSV(d, items, r, &first); err == nil {
		t.Fatal("unexplained exclusion")
	}
	first.CommandKey = uuid.NewString()
	first.Intent = "intent"
	if first.Admit(first.CommandKey, "other") != ErrKeyReuse {
		t.Fatal("key reuse")
	}
	first.State = "VERIFYING"
	if first.Admit(uuid.NewString(), "intent") == nil {
		t.Fatal("concurrent launch")
	}
}

func TestCSVVocabularyGap(t *testing.T) {
	d, items, r := csvFixture(t)
	missing := slices.Clone(items)
	missing[1].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &TableCandidate{TableAssessment: TableAssessment{Codelist: &TableCodelist{}}}}
	if rev, e := BuildCSV(d, missing, r, nil); e != nil || !strings.Contains(string(rev.Basis), "vocabolario non ancora verificato") {
		t.Error("missing target", e)
	}
	name := items[1].Name
	items[1].Disposition.Kind = "CODELIST"
	got, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Error("original value lost", err)
	} else {
		leaf := previewObject(got.Basis)["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)
		if leaf["reader"] != "IDENTITY" || leaf["action"] != "INCLUDE" || !strings.Contains(leaf["reason"].(string), "vocabolario non ancora verificato") || leaf["codelist"] != nil || leaf["valueMapRef"] != nil {
			t.Error("not an explicit vocabulary gap")
		}
	}
	items[1].Disposition.Kind = "CANDIDATE"
	items[1].Disposition.Preferred = &TableCandidate{TermRef: items[1].Disposition.Publication.SemanticID, TableAssessment: TableAssessment{AssessRef: "urn:fit", Codelist: &TableCodelist{Property: items[1].Disposition.Publication}}}
	fixtureMeaning(&items[1])
	if rev, err := BuildCSV(d, items, r, nil); err != nil || !strings.Contains(string(rev.Basis), "vocabolario non ancora verificato") {
		t.Error("lost vocabulary candidate", err)
	}
	items[1].Disposition.Kind = "PUBLISHED"
	r.Fields = map[string]CSVField{name: {Codelist: json.RawMessage("{}")}}
	if _, err = BuildCSV(d, items, r, nil); err == nil || err.Error() != "CSV_VOCABULARY_UNVERIFIED" {
		t.Error("unverified claim", err)
	}
}

func TestCSVResidualKey(t *testing.T) {
	d, items, _ := csvFixture(t)
	src := d.Start.CSV.snapshot()
	src.Observed.RowCount = 3
	g := CSVGroup{ID: "rest", Scope: "LOT", Action: "INCLUDE", Key: []string{items[1].Name}, Reason: "residuo"}
	if _, err := src.identity([]CSVGroup{{ID: "skip", Action: "EXCLUDE", Reason: "fuori", When: []CSVCondition{{Field: items[0].Name, In: []string{"B"}}}}, g}); err != nil {
		t.Error(err)
	}
	if keys, err := src.identity([]CSVGroup{g}); err != nil || !keys[items[1].Name] {
		t.Error("global key lost before quarantine", err)
	}
}
func TestCSVNewCollisions(t *testing.T) {
	d, items, r := csvFixture(t)
	pub := items[1].Disposition
	items[1].Disposition = items[2].Disposition
	prev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.State = "CHANGES_REQUESTED"
	prev.Feedback = []CSVFeedback{{Section: "SEMANTIC", Comment: "verifica"}}
	items[1].Disposition, items[2].Disposition = pub, pub
	r.Answer = "stessa proprietà"
	_, err = BuildCSV(d, items, r, &prev)
	if err == nil || err.Error() != ErrCSVPropertyRepeated.Error() {
		t.Fatal(err)
	}
}
func TestCSVIncompleteNode(t *testing.T) {
	d, items, r := csvFixture(t)
	prev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.State = "CHANGES_REQUESTED"
	prev.Feedback = []CSVFeedback{{Section: "SEMANTIC", Comment: "verifica"}}
	r.Answer = "rettifica"
	r.Nodes = json.RawMessage(`[{}]`)
	if _, err := BuildCSV(d, items, r, &prev); err == nil {
		t.Fatal("missing node fields")
	}
}
