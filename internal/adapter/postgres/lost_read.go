package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// The admitted class describes the call that actually ran. A command with
// a stable key can still have committed. Never infer absence from that key.
// A read leaves nothing half done: ten minutes cover the longest gateway call and a few
// receipt polls. Until then an equivalent question of the same person stays blocked.
const readClass = `ta.operation_class in ('READ','SEARCH')`
const automaticRead = readClass + `
 and ta.state in ('UNKNOWN','UNRESOLVED') and ta.unknown_since is not null
 and coalesce(ta.backend_request_id,'')<>''
 and ta.dispatch_state='UNKNOWN' and ta.recovery_reason not in ('INVALID_OWNER_EVIDENCE','INVALID_RECOVERY_IDENTITY')
 and not exists(select from ouf_mcp.owner_evidence_inbox e where e.attempt_id=ta.attempt_id and e.evidence_state='VERIFIED')`

const readDeadline = `ta.unknown_since + interval '10 minutes'`
const dueRead = automaticRead + ` and ` + readDeadline + ` <= $1
 and (ta.recovery_lease_until is null or ta.recovery_lease_until <= $1)`

type lostRead struct{ ID, Window, Group uuid.UUID }

func (s *Store) CloseLostReads(ctx context.Context, now time.Time, limit int) (int, error) {
	rows, err := s.pool.Query(ctx, `select ta.attempt_id,ac.budget_window_id,ac.equivalence_group_id
 from ouf_mcp.tool_attempt ta join ouf_mcp.attempt_admission_context ac using(attempt_id)
 where `+dueRead+` order by ta.unknown_since,ta.attempt_id limit $2`, now, limit)
	if err != nil {
		return 0, err
	}
	batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lostRead])
	if err != nil {
		return 0, err
	}
	count := 0
	var first error
	for _, row := range batch {
		changed, e := s.closeLostRead(ctx, now, row)
		if e != nil && first == nil {
			first = e
		}
		if changed {
			count++
		}
		if ctx.Err() != nil {
			return count, ctx.Err()
		}
	}
	return count, first
}

func (s *Store) closeLostRead(ctx context.Context, now time.Time, c lostRead) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Same lock order as owner compensation. Recheck after waiting for a peer.
	if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where budget_window_id=$1 for update`, c.Window); err != nil {
		return false, err
	}
	if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.retry_guard where equivalence_group_id=$1 for update`, c.Group); err != nil {
		return false, err
	}
	// Evidence ingress locks the attempt for share. Take a new snapshot
	// after acquiring this lock so a concurrent receipt wins.
	if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.tool_attempt where attempt_id=$1 for update`, c.ID); err != nil {
		return false, err
	}
	var state string
	if err = tx.QueryRow(ctx, `select state from ouf_mcp.tool_attempt ta where attempt_id=$2 and `+dueRead, now, c.ID).Scan(&state); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	// UNKNOWN still holds calls and bytes. UNRESOLVED already paid them.
	if state == "UNKNOWN" {
		if err = chargeUnknown(ctx, tx, c.ID, c.Window); err != nil {
			return false, err
		}
	}
	var objects int64
	if err = tx.QueryRow(ctx, `update ouf_mcp.budget_reservation set actual_distinct_objects=reserved_distinct_objects_max,
 actual_unresolved_object_debt_max=0 where attempt_id=$1 and budget_window_id=$2 and state='RECONCILED'
 and actual_unresolved_object_debt_max=reserved_distinct_objects_max returning reserved_distinct_objects_max`, c.ID, c.Window).Scan(&objects); err != nil {
		return false, err
	}
	if objects > 0 {
		if err = execOne(ctx, tx, `update ouf_mcp.budget_object_debt set debt_state='RESOLVED',charged_at_maximum=true,
  resolved_at=$4,lock_version=lock_version+1 where attempt_id=$1 and budget_window_id=$2 and debt_state='ACTIVE' and debt_amount=$3`, c.ID, c.Window, objects, now); err != nil {
			return false, err
		}
		if err = execOne(ctx, tx, `update ouf_mcp.budget_window set consumed_distinct_objects=consumed_distinct_objects+$2,
  current_unresolved_object_debt_total=current_unresolved_object_debt_total-$2
  where budget_window_id=$1 and current_unresolved_object_debt_total>=$2`, c.Window, objects); err != nil {
			return false, err
		}
	}
	if err = execOne(ctx, tx, `update ouf_mcp.retry_guard set blocking_attempts=blocking_attempts-1,updated_at=$2
 where equivalence_group_id=$1 and blocking_attempts>0`, c.Group, now); err != nil {
		return false, err
	}
	if err = execOne(ctx, tx, `update ouf_mcp.tool_attempt set state='FAILED',outcome_code='READ_RESPONSE_LOST_NO_CHANGE',
 completed_at=$2,recovery_reason='',recovery_owner=null,recovery_lease_until=null,outcome_revision=outcome_revision+1,lock_version=lock_version+1
 where attempt_id=$1 and state=$3`, c.ID, now, state); err != nil {
		return false, err
	}
	if err = execOne(ctx, tx, `insert into ouf_mcp.audit_event(audit_event_id,event_type,actor_type,attempt_id,safe_detail)
 values($1,'READ_RESPONSE_LOST_NO_CHANGE','MAINTENANCE_WORKER',$2,jsonb_build_object('chargedObjects',$3::bigint))`, uuid.New(), c.ID, objects); err != nil {
		return false, err
	}
	err = tx.Commit(ctx)
	return err == nil, err
}
