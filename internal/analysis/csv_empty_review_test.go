package analysis

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestEmptyCorrectionPauses(t *testing.T) {
	d, items, reading := reviewFixture(t)
	prev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.State, prev.OwnerVersion, prev.Reading = "CHANGES_REQUESTED", 9, &reading
	prev.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[1].Name}}
	d.CSVState = prev.State
	p := d.RowClass.Pipeline
	reopened, _, err := p.reopenMeanings(items, &prev)
	if err != nil {
		t.Fatal(err)
	}
	p.Stage, p.Columns[1].Stage = 8, 8
	d.RowClass.Pipeline = restartPipeline(t, p)
	got := d.WithCSVReviewCorrection(reopened, prev)
	if len(got.CSVReviewColumns) != 1 || got.CSVReviewColumns[0].Name != items[1].Name {
		t.Error("empty column not surfaced")
	}
	if _, err := d.citedPlan(meaningContinuation(), reopened, &prev); err == nil {
		t.Error("automatic continuation accepted")
	}
	if _, err := d.citedPlan(emptyContinuation(), reopened, &prev); err != nil {
		t.Fatal(err)
	}
}

func TestSafeFeedbackSearch(t *testing.T) {
	o := newCardOwner(t, false)
	o.publish()
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	name := o.store.items[2].Name
	o.page["reviewFeedback"] = []csvObject{{"section": "FIELD", "target": name, "comment": "Il numero di " + name + " che contiene, quindi è un numero. PRIVATO"}}
	rev, err := o.step(nil)
	if err != nil {
		t.Fatal(err)
	}
	p := o.store.draft.RowClass.Pipeline
	if _, _, err = p.reopenMeanings(o.store.items, &rev); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(rev.Feedback)
	if strings.Contains(string(raw), "PRIVATO") || p.Columns[2].Intent != "numero di "+name {
		t.Fatal("missing safe count hint", p.Columns[2].Intent)
	}
}

func TestVisibilitySchema(t *testing.T) {
	r := CSVRevision{Basis: json.RawMessage(`{"plan":{"leaves":[{"action":"EXCLUDE","field":"skip"},{"action":"INCLUDE","field":"z","dataAccessLabel":"OPEN","target":{"propertyIri":"urn:z"}},{"action":"INCLUDE","field":"a","dataAccessLabel":"OPEN","target":{"propertyIri":"urn:a"}},{"action":"INCLUDE","field":"b","dataAccessLabel":"OPEN","target":{"propertyIri":"urn:b"}}]}}`)}
	v, ok := r.visibility(previewObject([]byte(`{"publicColumns":2,"publicColumnOrdinals":[1,3]}`)), "")
	if !ok || strings.Join(v.PublicNames, ",") != "z,b" || strings.Join(v.RestrictedNames, ",") != "a" || strings.Join(v.ExcludedNames, ",") != "skip" {
		t.Fatal(v)
	}
	for _, body := range []string{`{"publicColumns":1}`, `{"publicColumns":1,"publicColumnOrdinals":[0]}`, `{"publicColumns":1,"publicColumnOrdinals":["private"]}`} {
		v, ok := r.visibility(previewObject([]byte(body)), "")
		if !ok || len(v.PublicNames)+len(v.RestrictedNames) > 0 || len(v.ExcludedNames) != 1 {
			t.Fatal(v)
		}
	}
}

func TestInvalidHeldDetail(t *testing.T) {
	for _, reasons := range []string{`[{"code":"KEY_MISSING","count":1}]`, `[{"code":"PRIVATE","count":2}]`, `[{"code":"KEY_REPEATED","count":1},{"code":"KEY_REPEATED","count":1}]`} {
		out := csvOutcome([]byte(`{"rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":60,"entered":58,"held":2,"excluded":0,"identicalCopies":0,"notRecords":0,"reasons":` + reasons + "}}"))
		if out == nil || out.Held != 2 || len(out.Reasons) > 0 {
			t.Fatal(out)
		}
	}
}

func TestEmptyCorrectionDelivery(t *testing.T) {
	o := newCardOwner(t, false)
	o.catalog = func(csvObject) []csvCatalogTerm { return []csvCatalogTerm{} }
	o.request(t)
	o.serve()
	o.search(t)
	o.store.restart(t)
	d := o.store.draft.WithCSVReviewCorrection(o.store.items, *o.store.rev)
	if len(d.CSVReviewColumns) != 1 || d.CSVReviewColumns[0].Ordinal != 2 || d.CSVPlan == nil {
		t.Fatal("missing pause after restart", d.CSVReviewColumns)
	}
	for _, automatic := range []CSVReading{meaningContinuation(), *d.CSVPlan} {
		if err := o.propose(automatic); err == nil || o.proposals != 1 || o.store.draft.Terms != nil {
			t.Fatal("automatic proposal", err, o.proposals)
		}
	}
	// A correction with no new offer still needs the class proof for PROPOSE.
	confirmed := d.PlanOffer(*d.CSVPlan)
	candidates := o.store.draft.RowClass.Candidates
	o.store.draft.RowClass.Candidates = nil
	if err := o.propose(confirmed); !errors.Is(err, ErrProfile) {
		t.Fatal("missing class proof", err)
	}
	o.store.draft.RowClass.Candidates = candidates
	o.deliver(t, confirmed)
	if len(o.store.rev.MeaningOffers.Columns[2].Options) != 0 {
		t.Fatal("unexpected offer")
	}
}

func TestProjectedFeedbackSearch(t *testing.T) {
	for _, hint := range []string{"COUNT", "UNKNOWN", ""} {
		t.Run("hint_"+hint, func(t *testing.T) {
			o := newCardOwner(t, false)
			o.publish()
			o.recheck(previewObject(o.origin.Basis), nil)
			o.attest(t, "CHANGES_REQUESTED")
			name := o.store.items[2].Name
			f := csvObject{"section": "FIELD", "target": name}
			if hint != "" {
				f["searchHint"] = hint
			}
			o.page["reviewFeedback"] = []csvObject{f}
			rev, err := o.step(nil)
			if err != nil {
				t.Fatal(err)
			}
			want := fieldQuestion(name, "")
			if hint == "COUNT" {
				want = countQuestion(name)
			}
			if len(rev.Feedback) != 1 || rev.Feedback[0].Comment != want {
				t.Fatalf("feedback %v, want %s", rev.Feedback, want)
			}
			p := o.store.draft.RowClass.Pipeline
			if _, _, err = p.reopenMeanings(o.store.items, &rev); err != nil {
				t.Fatal(err)
			}
			if hint == "COUNT" && p.Columns[2].Intent != "numero di "+name {
				t.Fatal(p.Columns[2].Intent)
			}
		})
	}
}
