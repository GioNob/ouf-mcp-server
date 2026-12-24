package analysis

import (
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The owner found the proof of a column out of date. Permissions, catalog or
// rules moved after Semantic had examined it. The proposal itself is not
// wrong, so nobody is asked anything: the columns are examined again on the
// current pin and the same choices are presented with new proofs.
//
//	VERIFYING ------STALE with this reason----> STALE, new terms journal
//	SENT_UNCERTAIN -422 with this reason------> REFUSED, new terms journal
//	SENT_UNCERTAIN -the same, dispatch lost---> settled first, see csv_settle.go
//	journal PIN ----every column examined-----> READY, next proposal by itself
//	STALE with a new pin ---------------------> ReplacementPin, the catalog moved
//
// The first repetition starts at once. When the next proof is out of date too
// and the pin has not moved, repeating cannot be the whole remedy: each
// further journal starts after a longer wait and never gives up before the
// mandate. A passed check, a new pin or a command of the person end the series.

// StaleProof reports a proposal that only needs new proofs.
func (r CSVRevision) StaleProof() bool {
	return (r.State == "STALE" || r.State == CSVRefused) && slices.Equal(r.Reasons, []string{TableAssessBindingStale})
}

// The same outdated proposal always opens the same journal.
func (r CSVRevision) proofRecheckKey(analysis string) string {
	return csvCommandKey([]any{"CSV_PROOF_STALE", analysis, r.CommandKey, r.BasisHash})
}

// RecheckProofs opens the journal that examines every column again. It must
// be saved together with the refusal, or a restart would lose the way out.
func (r *CSVRevision) RecheckProofs(d TableDraft, now time.Time) bool {
	s := d.Start
	if !r.StaleProof() || !liveCSV(s.CSV) || r.Reading == nil {
		return false
	}
	j := newCSVTerms(CSVCommand{AnalysisID: s.ID, CommandKey: r.proofRecheckKey(s.ID), Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: *r.Reading}, s.CSV.Pin, r.Started, r.Attempts)
	j.restoreRevision(*r)
	j.resumeCatalog(r.CatalogBudgets, s.CSV.Pin)
	j.Serial, j.ServiceWait, j.RenewAll = 1, true, true
	j.StaleProofs = r.StaleProofs + 1
	if r.Receipt != "" {
		j.StaleProofs = 1
	}
	j.transitionTerms(reconcileTerms)
	if j.StaleProofs > 1 {
		later := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return now.UTC() }, Backoff: batchBackoff(j.StaleProofs - 1)})
		j.Due = later.Due()
	}
	r.Terms = j
	return true
}

// pinChanged ends a series of outdated proofs: the next one has a new cause.
func (j *CSVTerms) pinChanged(previous, pin CSVPin) {
	if previous.Catalog != pin.Catalog || previous.Generation != pin.Generation {
		j.StaleProofs = 0
	}
}

// Rechecking reports a journal that only repeats the check of the columns.
func (j CSVTerms) Rechecking() bool {
	return j.RenewAll && (j.Stage == "PIN" || j.Stage == "ASSESS" || j.Stage == "READY")
}

// StaleAgain tells the person why the repetition itself is waiting.
func (j CSVTerms) StaleAgain() bool {
	return j.StaleProofs > 1 && j.Stage == "PIN" && j.ConsecutiveFailures == 0 && !j.Due.IsZero()
}

// CSVOpensTerms lists the only refusals that may open a journal by themselves,
// without a new command of the person.
func CSVOpensTerms(head *CSVRevision, next CSVRevision) bool {
	if next.Terms == nil || next.ReplacementPin != nil {
		return true
	}
	if head == nil || head.State == next.State {
		return false
	}
	if next.State == CSVRefused && head.State == CSVPrepared && !head.DispatchOpen && !head.EarlierUnknown {
		return true
	}
	return next.StaleProof() && next.Terms.Command.CommandKey == next.proofRecheckKey(next.Terms.Command.AnalysisID)
}
