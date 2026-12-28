package analysis

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCSVLiveTermsEqualOnboarding(t *testing.T) {
	// Captured from Onboarding RowCsvTerms.request() with mode CSV,
	// policyRef urn:ouf:csv:access:v1, the DCAT root and the groups below.
	expected := map[string][]string{
		"liste": {
			"urn:example:Subgroup",
			"urn:fixture:prisma:Modulo",
			"urn:fixture:prisma:sigla",
			"urn:fixture:prisma:voce",
			"urn:ns:dcterms:identifier",
		},
		"decimali": {
			"urn:example:Subgroup",
			"urn:fixture:prisma:Modulo",
			"urn:fixture:prisma:peso",
			"urn:fixture:prisma:sigla",
			"urn:fixture:prisma:titolo",
		},
		"attesa": {
			"urn:example:Subgroup",
			"urn:fixture:prisma:Ente",
			"urn:fixture:prisma:Modulo",
			"urn:fixture:prisma:Punto",
			"urn:fixture:prisma:codiceEnte",
			"urn:fixture:prisma:gestitoDa",
			"urn:fixture:prisma:nomeEnte",
			"urn:fixture:prisma:presso",
			"urn:fixture:prisma:sigla",
			"urn:fixture:prisma:tono",
			"urn:fixture:toni:blu",
			"urn:fixture:toni:mappa",
			"urn:fixture:toni:rosso",
		},
		"composizione": {
			"urn:example:Subgroup",
			"urn:fixture:prisma:Ente",
			"urn:fixture:prisma:Modulo",
			"urn:fixture:prisma:Punto",
			"urn:fixture:prisma:codicePunto",
			"urn:fixture:prisma:gestitoDa",
			"urn:fixture:prisma:nomePunto",
			"urn:fixture:prisma:presso",
			"urn:fixture:prisma:sigla",
			"urn:fixture:prisma:tono",
			"urn:fixture:toni:blu",
			"urn:fixture:toni:mappa",
			"urn:fixture:toni:rosso",
		},
		"numero": {
			"urn:example:Subgroup",
			"urn:fixture:prisma:Modulo",
			"urn:fixture:prisma:correlato",
			"urn:fixture:prisma:peso",
			"urn:fixture:prisma:sigla",
		},
	}
	for name, want := range expected {
		raw := rowV2Fixture(t, "esempi/"+name)
		var m RowModel
		var owner struct{ Plan ownerPlan }
		if json.Unmarshal(raw, &m) != nil || json.Unmarshal(raw, &owner) != nil {
			t.Fatal(name)
		}
		// The historical examples predate convention 57.
		m.Plan.Roots["dataset"], owner.Plan.Roots["dataset"] = csvDataset, csvDataset
		owner.Plan.Groups = append(owner.Plan.Groups, CSVGroup{Action: "INCLUDE", ClassIRI: "urn:example:Subgroup"}, CSVGroup{Action: "EXCLUDE", ClassIRI: "urn:example:Excluded"})
		got, _, err := csvPlanTerms(m, owner.Plan.Groups)
		for i := range owner.Plan.Leaves {
			owner.Plan.Leaves[i].PolicyRef = testPolicy
		}
		simulated, e := owner.Plan.required(m.Catalog.PublicationSetID)
		if e != nil || !slices.Equal(simulated, want) {
			t.Fatalf("%s simulator %v != RowCsvTerms %v", name, simulated, want)
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("%s %v != %v", name, got, want)
		}
		for i := range owner.Plan.Leaves {
			owner.Plan.Leaves[i].PolicyRef = ""
		}
		without, e := owner.Plan.required(m.Catalog.PublicationSetID)
		if e != nil || !slices.Equal(without, got) {
			t.Errorf("%s Onboarding differs without policy", name)
		}
		active := map[string]PublishedMatch{}
		for _, iri := range got {
			active[iri] = PublishedMatch{SemanticID: iri, RevisionID: uuid.NewString(), SemanticVersion: "1.0.0"}
		}
		if status, _ := termsReply(CSVPin{}, simulated, active); status != 200 {
			t.Fatal("with policy")
		}
		if status, _ := termsReply(CSVPin{}, without, active); status != 200 {
			t.Errorf("%s unexpected missing term without policy", name)
		}
		if status, b := termsReply(CSVPin{}, want, nil); status != 422 || b["code"] != "SEM_TERM_NOT_IN_RELEASE" {
			t.Fatal("missing term accepted")
		}
	}
}

func TestCSVLiveMirrorClass(t *testing.T) {
	d, _, _ := csvFixture(t)
	c := TableClassCandidate{ClassRef: "urn:serra:Innesto", Definition: json.RawMessage(`{"text":"Unione di due piante per ottenere una nuova pianta."}`)}
	if d.Start.CSV.UsableClass(c) {
		t.Fatal("disabled")
	}
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	raw, _ := json.Marshal(c)
	obj := previewObject(raw)
	obj["published"] = nil
	raw, _ = json.Marshal(obj)
	if json.Unmarshal(raw, &c) != nil || !d.Start.CSV.UsableClass(c) {
		t.Fatal("classe del mirror scartata")
	}
}

func TestCSVLiveNeverAbstainFIT(t *testing.T) {
	d, items, reading := csvFixture(t)
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	items[1].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &TableCandidate{TermRef: "urn:serra:portainnesto", TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), ExpiresAt: time.Now().Add(time.Hour)}}}
	if _, err := BuildCSV(d, items, reading, nil); err == nil {
		t.Fatal("FIT escluso")
	}
}

func TestCSVLivePathAndPin(t *testing.T) {
	d, items, reading := csvFixture(t)
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	root, link, entity, property := "urn:teatro:Recita", "urn:teatro:haScena", "urn:teatro:Scena", "urn:teatro:durata"
	d.RowClass = TableRowClass{ClassRef: root, Candidates: []TableClassCandidate{{ClassRef: root, Published: json.RawMessage("null"), Definition: json.RawMessage(`{"text":"Una rappresentazione."}`)}}}
	a := liveAssessment(root, property, nil)
	middle := func(iri, typ, role string) CSVTerm {
		return CSVTerm{SemanticID: iri, ArtifactType: typ, Role: role, AssessRef: uuid.NewString(), BindingHash: Digest(iri), Published: json.RawMessage("null")}
	}
	a.Terms = []CSVTerm{a.Terms[0], middle(link, "PROPERTY", "LINK"), middle(entity, "CLASS", "RANGE_CLASS"), a.Terms[1]}
	c := TableCandidate{TermRef: property, SubjectRef: root, Path: []string{link, property}, TableAssessment: a, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash)}
	items[0].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &c}
	fixtureMeaning(&items[0])
	reading.Nodes = json.RawMessage(`[{"id":"scene","parent":"record","path":[{"direction":"FORWARD","propertyIri":"urn:teatro:haScena","classIri":"urn:teatro:Scena"}]}]`)
	reading.Fields = map[string]CSVField{items[0].Name: {Node: "scene"}}
	j, err := collectCSVTerms(d, items[:1], CSVCommand{Reading: reading})
	if err != nil || len(j.Missing) != 4 || j.needsAssessment(items[:1]) {
		t.Fatal(j, err)
	}
	reading.Groups = []CSVGroup{{Action: "INCLUDE", ClassIRI: "urn:teatro:Stagione", Key: []string{items[0].Name}}}
	group, err := collectCSVTerms(d, items[:1], CSVCommand{Reading: reading})
	if err != nil || group.Stage != "CHANGE" || group.Reason != "CSV_TERM_PROOF_REQUIRED" {
		t.Fatal("group class without proof", err, group.Stage)
	}
	c.Terms[2].SemanticID = "urn:teatro:Spettatore"
	if !j.needsAssessment(items[:1]) {
		t.Fatal("foreign range")
	}
	c.Terms[2].SemanticID = entity
	c.Terms[1].Published = publicationJSON(PublishedMatch{SemanticID: link, RevisionID: uuid.NewString(), PublicationSetID: uuid.NewString(), SemanticVersion: "1"})
	if d.Start.CSV.validTerms(c, nil) {
		t.Fatal("foreign pin")
	}
	c.Terms = append(c.Terms[:1], c.Terms[2:]...)
	if d.Start.CSV.validTerms(c, nil) {
		t.Fatal("missing link")
	}
}
func TestCSVLiveBatchLimit(t *testing.T) {
	d, _, _ := csvFixture(t)
	batch, remaining := uuid.NewString(), uuid.NewString()
	j := CSVTerms{Limit: 100, Missing: make([]CSVTermUse, 101), Stage: "SUBMIT", BatchID: batch}
	if j.Batches() != 2 {
		t.Fatal("missing advance notice")
	}
	for n := range j.Missing {
		j.Missing[n] = CSVTermUse{CSVTerm: CSVTerm{SemanticID: "urn:fixture:" + uuid.NewString(), ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: n, RevisionID: uuid.NewString(), Version: "1.0.0"}
	}
	raw, _ := json.Marshal(reviewPage(d.AnalysisID, batch, "UNDER_REVIEW", "", time.Now().Add(time.Hour), j.Missing[:100], "", 0, 100, remaining, 1))
	if err := j.observeBatch(d, raw); err != nil || j.Batches() != 2 || j.RemainingBatchID != remaining {
		t.Fatal(err)
	}
	j.Stage = "SUBMIT"
	j.BatchID = uuid.NewString()
	if err := j.observeBatch(d, raw); err == nil {
		t.Fatal("foreign batch")
	}
}
