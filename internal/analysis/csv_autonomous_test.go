package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func testCSVTermDetail(p PublishedMatch, typ, label string) csvCatalogTerm {
	return csvCatalogTerm{SemanticID: p.SemanticID, SemanticVersion: p.SemanticVersion, RevisionID: p.RevisionID, PublicationSetID: p.PublicationSetID,
		ArtifactType: typ, Status: "ACTIVE", Label: map[string]string{"it": label}}
}

func TestCSVTermNeedsItalianLabel(t *testing.T) {
	for _, v := range []struct {
		label string
		want  bool
	}{
		{`{}`, false}, {`{"en":"Title"}`, false}, {`{"it":"  "}`, false}, {`{"it":"Titolo"}`, true},
	} {
		var term csvCatalogTerm
		if err := json.Unmarshal([]byte(`{"label":`+v.label+`}`), &term); err != nil {
			t.Fatal(err)
		}
		if term.reviewable() != v.want {
			t.Errorf("etichetta %s: %t", v.label, !v.want)
		}
	}
}

func TestCSVReviewMixedCorrections(t *testing.T) {
	d, items, reading := csvFixture(t)
	first, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.State, first.Reading = "CHANGES_REQUESTED", &reading
	first.Feedback = []CSVFeedback{
		{Section: "FIELD", Target: items[1].Name, Comment: "Esplicita la dipendenza dal codice."},
		{Section: "FIELD", Target: items[0].Name, Comment: "È il codice della sede."},
	}
	if got := d.WithCSVReviewCorrection(items, first); len(got.CSVReviewColumns) != 2 {
		t.Fatal(got.CSVReviewColumns)
	}
	code := &items[0]
	code.Search = code.Search.CSVReformulate(code.Name, "codice sede", time.Now(), &TableChangeOutcome{})
	if code.Search.Stage != BatchPublished {
		t.Fatal("search rejected")
	}
	hit := *code.Disposition.Publication
	hit.SemanticID, hit.RevisionID = "urn:fixture:CodiceSede", uuid.NewString()
	code.Disposition.Publication = &hit
	fixtureMeaning(code)
	d.Revision++
	got := d.WithCSVReviewCorrection(items, first)
	if len(got.CSVReviewColumns) != 1 || got.CSVReviewColumns[0].Name != items[1].Name || got.CSVPlan != nil {
		t.Fatal(got.CSVReviewColumns)
	}
	reading.Answer = "Ho corretto il codice e dichiarato la dipendenza."
	reading.Fields = map[string]CSVField{items[1].Name: {DependsOn: []string{code.Name}}}
	second, err := BuildCSV(d, items, reading, &first)
	if err != nil || second.Revision != 2 {
		t.Fatal(err, second.Revision)
	}
	leaves := previewObject(second.Basis)["plan"].(csvObject)["leaves"].([]any)
	if leaves[0].(csvObject)["target"].(csvObject)["propertyIri"] != hit.SemanticID ||
		leaves[1].(csvObject)["target"].(csvObject)["propertyIri"] != items[1].Disposition.Publication.SemanticID ||
		leaves[1].(csvObject)["dependsOn"].([]any)[0] != code.Name {
		t.Fatal(leaves)
	}
}

func TestCSVReviewCorrectionReusesPlanAfterPropertyChange(t *testing.T) {
	d, items, reading := csvFixture(t)
	previous, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	previous.State, previous.Reading = "CHANGES_REQUESTED", &reading
	previous.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "Per questa colonna intendevo un altro codice."}}
	pending := d.WithCSVReviewCorrection(items, previous)
	if len(pending.CSVReviewColumns) != 1 || pending.CSVReviewColumns[0].Ordinal != items[0].Ordinal || pending.CSVPlan != nil {
		t.Fatal("la proprietà risolta deve poter cambiare")
	}
	newProperty := *items[0].Disposition.Publication
	newProperty.SemanticID, newProperty.RevisionID = "urn:fixture:CodiceAlternativo", uuid.NewString()
	items[0].Disposition.Publication = &newProperty
	fixtureMeaning(&items[0])
	d.Revision++
	corrected := d.WithCSVReviewCorrection(items, previous)
	if len(corrected.CSVReviewColumns) != 0 || corrected.CSVPlan == nil {
		t.Fatal("la correzione non è stata riproposta")
	}
	replacement, err := BuildCSV(d, items, *corrected.CSVPlan, &previous)
	if err != nil || replacement.Revision != previous.Revision+1 {
		t.Fatal("la proposta corretta non segue la revisione THS", err)
	}
	leaves := previewObject(replacement.Basis)["plan"].(csvObject)["leaves"].([]any)
	if leaves[0].(csvObject)["target"].(csvObject)["propertyIri"] != newProperty.SemanticID {
		t.Fatal("la proposta riusa la proprietà precedente")
	}
}
