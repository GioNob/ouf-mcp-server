package analysis

import (
	"context"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A proposal stops only through stop and starts again only through resume, or
// by itself when it had stopped on an unexplained refusal (csv_settle.go).
//
//	PREPARED, SENT_UNCERTAIN, VERIFYING, owner states --stop--> HELD
//	HELD --resume, confirmed by a person--> the state where it stopped
//
// Resuming repeats reads and frozen commands. It never changes the proposal.
func (r *CSVRevision) stop(code string) {
	if r.Reading != nil && (r.State != "HELD" || r.observing()) {
		r.StoppedAt, r.StoppedReasons = r.State, r.Reasons
	}
	r.State, r.Reasons = "HELD", []string{code}
}

func (r CSVRevision) resumed(session CSVTermRecovery) CSVRevision {
	r.State, r.Reasons, r.Due = r.StoppedAt, r.StoppedReasons, time.Time{}
	r.StoppedAt, r.StoppedReasons, r.ConsecutiveFailures = "", nil, 0
	r.Recoveries = append(slices.Clone(r.Recoveries), session)
	r.Serial++
	return r
}

// RecoveryKey is empty when the stopped work has no safe continuation here.
func (r CSVRevision) RecoveryKey() string {
	slots := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Budget, Number: r.Dispatches, Limit: MaxRetryAttempts})
	if r.State != "HELD" || r.StoppedAt == "" || r.Reading == nil || r.DraftRevision == 0 || slots.Action() == orchestration.Stop ||
		len(r.Reasons) != 1 || r.Reasons[0] != orchestration.AttemptBudgetCode || !CanonicalUUID(r.CommandKey) {
		return ""
	}
	return batchReviewKey(r.CommandKey, Digest([]any{"CSV_RESUME", r.Intent, r.Serial, r.Attempts}))
}

// ownWork separates the states where MCP must finish within its budget from
// those where a person or another service decides the pace. Without a saved
// reading, so with missing terms off, every state keeps the one-day budget.
func (r CSVRevision) ownWork() bool {
	if r.Reading == nil && r.Terms == nil {
		return true
	}
	switch r.State {
	case CSVPrepared, CSVUncertain, "VERIFYING", "CSV_TERMS":
		return true
	case "HELD":
		return r.Terms != nil
	}
	return false
}

func (c Coordinator) resumeCSV(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, r CSVRevision, cmd CSVCommand) (CSVRevision, error) {
	store, ok := c.Store.(CSVStore)
	if !ok || i.ActorType != "HUMAN" || i.PrincipalID == "" || i.Delegation == "" || cmd.ExpectedRevision != d.Revision || cmd.Action != "PROPOSE" {
		return CSVRevision{}, ErrScope
	}
	pin := d.Start.CSV.Pin
	intent := cmd.intentHash(pin, true)
	frozen := cmd
	frozen.Reading = *r.Reading
	if frozen.intentHash(pin, true) != intent {
		return CSVRevision{}, ErrKeyReuse
	}
	if err := VerifyTableMandate(ctx, d.Start); err != nil {
		return CSVRevision{}, err
	}
	now := time.Now().UTC()
	end := minTime(now.Add(batchBudget), time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs))
	next := r.resumed(CSVTermRecovery{Intent: intent, Actor: i.PrincipalID, Reason: r.Reasons[0], DecisionRef: cmd.CommandKey, PriorAttempts: r.chargedAttempts(), Limit: MaxRetryAttempts, Started: now, Deadline: end})
	return next, store.SaveCSV(ctx, IdentityScope(i), sum, d, &r, next)
}
