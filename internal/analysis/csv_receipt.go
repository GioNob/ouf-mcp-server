package analysis

import (
	"math"
	"math/rand/v2"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A dispatch whose answer did not come. The owner may still be working on it,
// or may have finished a moment after MCP stopped waiting.
//
//	SENT, slot open ----lease over, ledger without an outcome--> receipt read in the same step
//	SENT --receipt: the owner has the command------------------> VERIFYING or REFUSED
//	SENT --no receipt, or a failed read, before ResendAt-------> SENT, looks again a little later
//	SENT --no receipt after ResendAt---------------------------> the same command is sent again
//	SENT --failed read after ResendAt--------------------------> SENT, one more failure on the ladder
//
// Two clocks. ResendAt follows the ladder of the consecutive failures, which
// also counts the deliveries before this one. The looks start again at every
// dispatch and only read, so they cost no attempt.

const (
	firstLook   = 5 * time.Second
	longestLook = 15 * time.Minute
)

// lookPause grows by half each time: an answer is noticed after a further wait
// of about half the time that it took.
func lookPause(looks int) time.Duration {
	pause := time.Duration(min(float64(firstLook)*math.Pow(1.5, float64(max(looks, 1)-1)), float64(longestLook)))
	return min(longestLook, pause+time.Duration(rand.Int64N(int64(pause)/5+1)))
}

// Only these owner contracts allow the identical dispatch to serve as a
// receipt lookup. CSV assessment supplies the pinned profile in TableContext.
func repeatCSV(command string, pinned bool) bool {
	switch command {
	case csvOpen, TableRowClasses, BatchRequest: // csvRemote always supplies batch:<digest>
		return true
	case TableAssess, "ouf.semantic.discovery.assess":
		return pinned
	default:
		return false
	}
}

// Rebuild the two counters while walking the durable local admissions.
// The slot number always advances, including for a free look.
type csvAdmissions struct {
	Looks, Free int
}

func (a csvAdmissions) prepare(in *orchestration.Invocation, slot int) time.Duration {
	if repeatCSV(in.CapabilityID, len(in.TableContext) != 0) {
		in.CSVLookBackoff = lookPause(a.Looks + 1)
		in.CSVLookSlots = a.Free
	}
	return batchBackoff(slot - a.Free)
}

func (a *csvAdmissions) record(look bool) {
	if look {
		a.Looks++
		a.Free++
	} else {
		a.Looks = 0
	}
}

// awaiting reports a dispatch without an answer. After a restart only the open
// slot tells it.
func (r CSVRevision) awaiting() bool {
	return r.State == CSVUncertain && (r.Looks > 0 || r.DispatchOpen)
}

// unanswered counts one more failure and sets the time of the next dispatch.
func (r *CSVRevision) unanswered(now time.Time, decision orchestration.Decision) {
	r.climb(now, decision)
	if r.State == CSVUncertain {
		r.ResendAt = r.Due
		r.look(now, decision)
	}
}

// look schedules the next read of the receipt. An owner that asks for a longer
// pause gets it.
func (r *CSVRevision) look(now time.Time, decision orchestration.Decision) {
	r.Looks++
	r.Due = now.Add(lookPause(r.Looks))
	if r.ResendAt.After(now) {
		r.Due = minTime(r.Due, r.ResendAt)
	}
	r.Due = maxTime(r.Due, decision.Due())
}

func (r *CSVRevision) answered() { r.Looks, r.ResendAt = 0, time.Time{} }

// receiptDue keeps the dispatch clock across restarts and negative reads.
func (e *TableReviewEffect) receiptDue(now, ladder time.Time, decision orchestration.Decision) time.Time {
	if !now.Before(e.ResendAt) {
		e.ResendAt = maxTime(ladder, decision.Due())
	}
	r := CSVRevision{Looks: e.Looks, ResendAt: e.ResendAt}
	r.look(now, decision)
	e.Looks = r.Looks
	return r.Due
}

// looksAgain admits the checkpoint of a look: only the clock moves.
func (r CSVRevision) looksAgain(next CSVRevision) bool {
	return r.awaiting() && next.awaiting() && (r.DispatchOpen || !next.DispatchOpen) && next.Dispatches == r.Dispatches && next.Attempts == r.Attempts &&
		next.Looks == r.Looks+1 && next.EarlierUnknown == r.EarlierUnknown && next.ResendAt.Equal(r.ResendAt) && next.Due.After(r.Due)
}
