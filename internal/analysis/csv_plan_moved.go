package analysis

import "slices"

// planMoved carries the plan of a proposal whose terms are not the ones that
// the journal proved. The offers are ordered by rules and by proofs, and both
// can move while a journal is open: a rule changes with a release, a meaning
// loses its confirmation. The choice of a column then falls on another offer.
//
//	READY --same terms----------------> proposal
//	READY --other terms, plan moved---> PIN, the same journal on the new plan
//	READY --other terms, same plan----> ErrProfile, repeating cannot help
type planMoved struct {
	items   []TableReviewItem
	reading CSVReading
}

func (*planMoved) Error() string { return ErrProfile.Error() }
func (*planMoved) Unwrap() error { return ErrProfile }

// followPlan sends the journal back to prove the columns of the new plan. It
// reports false when the journal had already proved exactly those.
func (j *CSVTerms) followPlan(p *planMoved) bool {
	if j.Stage != "READY" {
		return false
	}
	next := make([]TableDisposition, len(p.items))
	for n, item := range p.items {
		next[n] = item.Disposition
	}
	if slices.EqualFunc(j.Provisional, next, sameChoice) {
		return false
	}
	if j.transitionTerms(reconcileTerms) != saveTerms {
		return false
	}
	j.Provisional, j.Linked = next, nil
	j.Command.Reading = p.reading.detached(p.items)
	return true
}

func sameChoice(a, b TableDisposition) bool {
	if a.Kind != b.Kind || (a.Preferred == nil) != (b.Preferred == nil) {
		return false
	}
	return a.Preferred == nil || a.Preferred.TermRef == b.Preferred.TermRef && slices.Equal(a.Preferred.Path, b.Preferred.Path)
}
