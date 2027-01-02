package analysis

import "testing"

// prefer leaves in the draft the destination that an earlier rule had chosen
// for the third column. The current rule puts the other one first.
func (o *cardOwner) prefer(t *testing.T, iri string) {
	t.Helper()
	item := &o.store.items[2]
	for _, fit := range o.store.draft.RowClass.Pipeline.Columns[2].Fits {
		if c := fit.Candidate; c.TermRef == iri {
			pub, _ := o.store.draft.Start.CSV.livePublication(c.Published, c.TermRef)
			item.Disposition = csvChoice(c, pub, nil, CSVMeaningText{Label: fit.Label}, csvMeaningProvisional, provisionalReason)
			return
		}
	}
	t.Fatal("no such meaning", iri)
}

// The rule that orders the offers moved while the proofs were being repeated.
// The journal follows the new plan and the card is presented once more.
func TestCSVPlanMovedWhileCheckingAgain(t *testing.T) {
	for name, vocabulary := range map[string]bool{"literal": false, "vocabulary": true} {
		t.Run(name, func(t *testing.T) {
			o := newCardOwner(t, vocabulary)
			o.secondMeaning(t)
			o.prefer(t, o.alternateKey)
			o.outdated()
			r := o.again(t)
			if o.store.draft.Terms != nil {
				t.Fatal("open journal")
			}
			if got := offeredProofs(r, 2); len(got) != 2 {
				t.Fatal("both meanings stay on the card", got)
			}
		})
	}
}

// The same plan twice means that the difference is not in the choices.
func TestCSVPlanMovedOnlyOnce(t *testing.T) {
	o := newCardOwner(t, false)
	moved := &planMoved{items: o.store.items, reading: *o.store.rev.Reading}
	j := newCSVTerms(CSVCommand{}, o.store.draft.Start.CSV.Pin, o.store.rev.Started, 0)
	j.Stage = "READY"
	if !j.followPlan(moved) || j.Stage != "PIN" || !j.Renew {
		t.Fatal(j.Stage, j.Renew)
	}
	j.Stage = "READY"
	if j.followPlan(moved) || j.Stage != "READY" {
		t.Fatal("the journal would never end", j.Stage)
	}
}
