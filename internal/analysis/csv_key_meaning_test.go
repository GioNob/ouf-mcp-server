package analysis

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Published in the fixture for the first column.
const keyProperty = "urn:geo:key"

// localCard is a card whose key only tells the rows apart, by choice of the
// person. The search may have found a property for it before. The second result
// is that property, as the worker of the search records it.
func localCard(t *testing.T, found bool, compound ...string) (*cardOwner, TableDisposition) {
	t.Helper()
	t.Setenv(localSetting, "true")
	var known TableDisposition
	card := cardOwnerWith(t, false, func(o *cardOwner) {
		item := &o.store.items[0]
		item.Search.PublishedSearch, item.Search.Intent = true, item.Name
		s := &csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
		s.addFit(*item.Disposition.Preferred, "Codice", nil)
		if known = s.disposition(*item); known.ReasonCode != CSVMeaningRequired {
			t.Fatal("fixture")
		}
		if !found {
			s.Fits = nil
			item.Search.Assessments, item.Search.Sources, item.Search.Options = nil, nil, nil
			item.Disposition = TableDisposition{}
		}
		item.Disposition = s.disposition(*item)
		o.store.draft.RowClass.Pipeline.Columns[0] = s
		o.cmd.Reading.Fields = map[string]CSVField{item.Name: {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
		if len(compound) > 0 {
			o.cmd.Reading.Key = compound
			other := &o.store.items[3]
			other.Search.PublishedSearch = true
			o.cmd.Reading.Fields[other.Name] = o.cmd.Reading.Fields[item.Name]
		}
	}, compound...)
	card.catalog = func(csvObject) []csvCatalogTerm { return []csvCatalogTerm{} }
	return card, known
}

// search runs the search of the reopened column until it ends.
func (o *cardOwner) search(t *testing.T) {
	t.Helper()
	c := o.c
	c.Store = &correctionStore{pipelineStore: pipelineStore{o.store}, o: o, t: t}
	sum, _ := c.Manifest.Checksum()
	for range 40 {
		o.store.restart(t)
		if _, err := c.AdvanceCSVSearch(o.ctx, o.i, sum, o.store.draft); err != nil {
			t.Fatal(err)
		}
		p := o.store.draft.RowClass.Pipeline
		if p.Retry.Stop != "" {
			t.Fatal("search stopped", p.Retry.Stop)
		}
		if p.Review != nil && !p.Pending() {
			o.serve()
			return
		}
		p.Retry.Due = time.Time{}
	}
	t.Fatal("search without an end")
}

func (o *cardOwner) propose(reading CSVReading) error {
	d := o.store.draft
	_, err := o.step(&CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: reading})
	return err
}

func (o *cardOwner) proposed(t *testing.T) csvObject {
	t.Helper()
	return propertyTarget(previewObject(o.store.rev.MeaningOffers.Columns[0].Options[0].Leaf))
}

// In the card the person wants a real meaning for the key that only told the
// rows apart. The agent may continue the plan or write it again.
func TestKeyGetsAMeaningAfterTheCard(t *testing.T) {
	for name, continued := range map[string]bool{"continued plan": true, "new plan": false} {
		t.Run(name, func(t *testing.T) {
			o, _ := localCard(t, true)
			if o.proposed(t)["role"] != "LOCAL_KEY" {
				t.Fatal("fixture")
			}
			o.requestOn(t, 0)
			o.search(t)
			if p := o.store.draft.RowClass.Pipeline; len(p.Columns[0].Fits) != 1 {
				t.Fatal("a property that nobody refused is lost", p.Columns[0].Cause)
			}
			plan := meaningContinuation()
			if !continued {
				plan = CSVReading{Grain: "Una riga per oggetto", Reason: "Il codice ha un significato proprio.", Key: o.cmd.Reading.Key}
			}
			o.deliver(t, plan)
			if got := o.proposed(t); got["propertyIri"] != keyProperty {
				t.Fatal("the key has no meaning", got)
			}
		})
	}
}

func TestCompoundKeyGetsOneMeaningAfterTheCard(t *testing.T) {
	o, _ := localCard(t, true, "codice", "note")
	other := func() csvObject {
		return propertyTarget(previewObject(o.store.rev.MeaningOffers.Columns[3].Options[0].Leaf))
	}
	if o.proposed(t)["role"] != "LOCAL_KEY" || other()["role"] != "LOCAL_KEY" {
		t.Fatal("expected two local components")
	}
	o.requestOn(t, 0)
	o.search(t)
	o.deliver(t, meaningContinuation())
	if o.proposed(t)["propertyIri"] != keyProperty || other()["role"] != "LOCAL_KEY" {
		t.Fatal("only codice should have changed", o.proposed(t), other())
	}
	var model struct {
		Plan struct{ Groups []CSVGroup }
	}
	if json.Unmarshal(o.store.rev.Basis, &model) != nil || len(model.Plan.Groups) != 1 || Digest(model.Plan.Groups[0].Key) != Digest([]string{"codice", "note"}) {
		t.Fatal("lost the joint key")
	}
}

// The first search finds nothing. The person may search with other words, or
// keep the key as it is, and neither choice closes the practice.
func TestKeyWithoutAMeaningKeepsBothChoices(t *testing.T) {
	refused := func(t *testing.T, o *cardOwner, reading CSVReading) *CSVKeyPropertyError {
		t.Helper()
		var key *CSVKeyPropertyError
		if err := o.propose(reading); !errors.As(err, &key) || key.LocalPlan == nil || key.Cause != nil || len(key.Search.Open) == 0 {
			t.Fatal("no choice for the person", err, key)
		}
		return key
	}
	start := func(t *testing.T) (*cardOwner, TableDisposition, CSVReading) {
		t.Helper()
		o, known := localCard(t, false)
		o.requestOn(t, 0)
		o.search(t)
		return o, known, CSVReading{Grain: "Una riga per oggetto", Reason: "Il codice ha un significato proprio.", Key: o.cmd.Reading.Key}
	}
	t.Run("other words", func(t *testing.T) {
		o, known, plan := start(t)
		refused(t, o, meaningContinuation())
		refused(t, o, plan)
		item := &o.store.items[0]
		outcome := TableChangeOutcome{Status: "RECORDED"}
		item.Search = item.Search.CSVReformulate(item.Name, "sigla ufficiale", time.Now(), &outcome)
		if outcome.Status != "RECORDED" {
			t.Fatal(outcome)
		}
		item.Search.PublishedSearch, item.Disposition = true, known
		o.store.draft.Revision++
		o.search(t)
		o.deliver(t, meaningContinuation())
		if got := o.proposed(t); got["propertyIri"] != keyProperty {
			t.Fatal("the other words were ignored", got)
		}
	})
	t.Run("as before", func(t *testing.T) {
		o, _, plan := start(t)
		o.deliver(t, *refused(t, o, plan).LocalPlan)
		if o.proposed(t)["role"] != "LOCAL_KEY" {
			t.Fatal("not local")
		}
	})
}
