package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/jackc/pgx/v5"
)

type claimQueue int

const (
	batchQueue claimQueue = iota
	tableQueue
	reviewQueue
)

// The oldest-first queues lock their mandate before the savepoint. Never
// commit a partial claim (a fence, for example) along with a failure.
func guardClaim(ctx context.Context, tx pgx.Tx, id string, now time.Time, queue claimQueue, claim func() error) (bool, error) {
	var failures int
	var started time.Time
	err := tx.QueryRow(ctx, `select claim_failures,coalesce(claim_started,$2)
 from ouf_mcp.analysis_batch_mandate where analysis_id=$1
 and (claim_reason='' or claim_after<=$2) for update skip locked`, id, now).Scan(&failures, &started)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, "savepoint before_claim"); err != nil {
		return false, err
	}
	if failures > 0 && !now.Before(started.Add(24*time.Hour)) {
		err = orchestration.ErrAttemptBudget
	} else {
		err = claim()
	}
	if err == nil {
		if failures > 0 {
			_, err = tx.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_failures=0,claim_started=null,claim_after=null,claim_reason='' where analysis_id=$1`, id)
		}
		return true, err
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	var due time.Time
	reason := "ANALYSIS_CHECKPOINT_INVALID"
	transient, _ := orchestration.StoreFault(err)
	var scan pgx.ScanArgError
	var sql interface{ SQLState() string }
	switch {
	case errors.Is(err, orchestration.ErrAttemptBudget):
		reason = orchestration.AttemptBudgetCode
	case transient:
		due = analysis.NextClaimRetry(now, started, failures+1)
		reason = orchestration.StoreUnavailable
		if due.IsZero() {
			reason = orchestration.AttemptBudgetCode
		}
	case errors.Is(err, analysis.ErrProfile), errors.Is(err, analysis.ErrScope):
		reason = analysis.TableErrorCode(err)
	case errors.As(err, &scan), errors.Is(err, analysis.ErrConflict), errors.Is(err, pgx.ErrNoRows):
	case errors.As(err, &sql) && (sql.SQLState() == "22P02" || sql.SQLState() == "22003"):
	default:
		// Infrastructure and transaction failures must not condemn a file.
		return false, err
	}
	if _, err = tx.Exec(ctx, "rollback to savepoint before_claim"); err != nil {
		return false, err
	}
	switch {
	case queue == reviewQueue && due.IsZero():
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set reason_code=$2,revision=revision+1,
 semantic_due=null,fence=null,lease_until=null where analysis_id=$1`, id, reason)
	case queue == tableQueue && due.IsZero():
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='BLOCKED',reason_code=$2,revision=revision+1,
 due_at=null,fence=null,lease_until=null,arguments_hash=null,current_ordinals=null where analysis_id=$1`, id, reason)
	default:
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_started=$2,claim_failures=$3,claim_after=$4,claim_reason=$5 where analysis_id=$1`, id, started, failures+1, batchTimestamp(due), reason)
	}
	if err != nil {
		return false, err
	}
	return false, tx.Commit(ctx)
}
