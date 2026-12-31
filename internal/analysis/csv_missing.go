package analysis

import (
	"context"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// CSVMissingStep tells what follows a search that found no visible rows. UDP
// gives the same answer for a passing change and for a final one. Only the
// practice, read again, tells them apart.
//
//	practice                                        404       409
//	does not answer                                 WAIT      WAIT
//	published, with public columns or no number     WAIT      WAIT
//	the load goes on                                LOADING   LOADING
//	the load is held                                HELD      HELD
//	published, no public column                     RESERVED  WAIT
//	withdrawn, revoked or stopped                   STOPPED   STOPPED
//	not of this person, or another publication      UNKNOWN   UNKNOWN
type CSVMissingStep int

const (
	CSVMissingWait CSVMissingStep = iota
	CSVMissingLoading
	CSVMissingHeld
	CSVMissingReserved
	CSVMissingStopped
	CSVMissingUnknown
)

type CSVMissing struct {
	Step       CSVMissingStep
	AnalysisID string
	Pin        CSVPin
	Revision   CSVRevision // Of a stopped practice, only to say why.
	Summary    CSVSummary
}

// CSVMissing reads the practice of a publication whose rows were not found.
// Nothing is saved. Changing means that UDP announced a new generation.
func (c Coordinator) CSVMissing(ctx context.Context, i orchestration.Identity, practice, source, publication, canonical string, changing bool) CSVMissing {
	s, r, err := c.csvSaved(ctx, i, practice, source)
	if err != nil {
		if passing, _ := orchestration.StoreFault(err); passing {
			return CSVMissing{}
		}
		return CSVMissing{Step: CSVMissingUnknown}
	}
	out := CSVMissing{AnalysisID: s.ID}
	if r, err = c.CSVObserve(ctx, i, s, r); err != nil {
		out.Summary.readFailure(err)
		if !out.Summary.Passing {
			out.Step = CSVMissingUnknown
		}
		return out
	}
	switch {
	case r.State == "VISIBLE" && r.PublicationRef == publication && r.CanonicalType == canonical:
		out.Summary = c.csvSummary(ctx, i, s, r)
		if n := out.Summary.PublicColumns; n != nil && *n == 0 && !changing {
			out.Step = CSVMissingReserved
		}
	case r.Stopped():
		out.Step, out.Revision, out.Pin = CSVMissingStopped, r, s.CSV.Pin
	case r.State == "HELD":
		out.Step = CSVMissingHeld
	case r.State == "VISIBLE" || !r.Publishing():
		out.Step = CSVMissingUnknown
	default:
		out.Step = CSVMissingLoading
	}
	return out
}

// Stopped reports a practice that no wait can move.
func (r CSVRevision) Stopped() bool {
	switch r.State {
	case CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED":
		return true
	}
	return r.OwnerStopped()
}

// Preserve the absolute owner clock across the intervening UDP search.
func (s *CSVSummary) readFailure(err error) {
	s.Passing = passingRead(err)
	if s.Passing {
		s.RetryAt = mandateDecision(err).Due()
	}
}

func passingRead(err error) bool {
	return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Backoff: batchBackoff(1), Result: orchestration.Result{Decision: mandateDecision(err)}}).Action() == orchestration.Wait
}
