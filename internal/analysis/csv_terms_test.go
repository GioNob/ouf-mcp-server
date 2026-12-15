package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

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
	reading.Nodes = json.RawMessage(`[{"id":"scene","parent":"record","path":[{"direction":"FORWARD","propertyIri":"urn:teatro:haScena","classIri":"urn:teatro:Scena"}]}]`)
	reading.Fields = map[string]CSVField{items[0].Name: {Node: "scene"}}
	j, err := collectCSVTerms(d, items[:1], CSVCommand{Reading: reading})
	if err != nil || len(j.Missing) != 4 || j.needsAssessment(items[:1]) {
		t.Fatal(j, err)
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
	raw, _ := json.Marshal(csvObject{"kind": "REVIEW_BATCH", "state": "UNDER_REVIEW", "reviewContextRef": d.AnalysisID, "reviewBatchId": batch, "itemCount": 100, "remainingBatchId": remaining, "remainingCount": 1, "maxItems": 100, "currentChallenge": csvObject{"challengeId": batch, "challengeStatus": "OPEN", "expiresAt": time.Now().Add(time.Hour)}})
	if err := j.observeBatch(d, raw); err != nil || j.Batches() != 2 || j.RemainingBatchID != remaining {
		t.Fatal(err)
	}
	j.Stage = "SUBMIT"
	j.BatchID = uuid.NewString()
	if err := j.observeBatch(d, raw); err == nil {
		t.Fatal("foreign batch")
	}
}
