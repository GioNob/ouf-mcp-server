package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) SourceAPIDispatchReturned(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `update ouf_mcp.tool_attempt set outcome_code='SOURCE_API_RECEIPT_REQUIRED'
		where attempt_id=$1 and capability_id='ouf.source.api.prepare' and state='RUNNING'`, id)
	if err == nil && tag.RowsAffected() != 1 {
		return orchestration.ErrIdempotencyOutcomeUnknown
	}
	return err
}

// Record the returned attempt and its earliest authorized receipt read
// together. A late worker cannot postpone a different admission generation.
func (s *Store) PauseRowProject(ctx context.Context, id uuid.UUID, until time.Time) error {
	tag, err := s.pool.Exec(ctx, `with returned as (
 update ouf_mcp.tool_attempt set outcome_code='SOURCE_API_RECEIPT_REQUIRED'
 where attempt_id=$1 and capability_id='ouf.source.api.prepare' and state='RUNNING'
 returning service_principal_id,principal_id,tenant_id,idempotency_key)
 update ouf_mcp.source_api_intent i set not_before=greatest(i.not_before,$2)
 from returned a where (i.service_principal_id,i.principal_id,i.tenant_id,i.admission_key::text)=
 (a.service_principal_id,a.principal_id,a.tenant_id,a.idempotency_key)`, id, until)
	if err == nil && tag.RowsAffected() != 1 {
		return orchestration.ErrIdempotencyOutcomeUnknown
	}
	return err
}

// sourceAPIRetryable is a closed generation that left no effect at the owner:
// nobody knows its outcome, it never left MCP, or the fault was a brief one.
// Any other FAILED attempt is a refusal of the owner.
const sourceAPIRetryable = `(a.state='UNRESOLVED' or a.state='FAILED' and (a.dispatch_state='NOT_DISPATCHED' or a.outcome_code in
 ('ONB_API_SOURCE_UNAVAILABLE','SOURCE_UNAVAILABLE','SOURCE_RATE_LIMITED','SOURCE_API_RECEIPT_ABSENT','DISPATCH_NOT_STARTED')))`

func (s *Store) SourceAPIIntent(ctx context.Context, i orchestration.Identity, key string, args json.RawMessage) (orchestration.SourceAPIIntent, error) {
	var out orchestration.SourceAPIIntent
	scope := []any{i.ServicePrincipalID, i.PrincipalID, i.TenantID, key}
	if args != nil {
		_, err := s.pool.Exec(ctx, `insert into ouf_mcp.source_api_intent
			(service_principal_id,principal_id,tenant_id,command_key,arguments,admission_key)
			values ($1,$2,$3,$4,$5,$6) on conflict do nothing`, append(scope, args, key)...)
		if err != nil {
			return out, err
		}
	}
	var matches bool
	err := s.pool.QueryRow(ctx, `select arguments,admission_key::text,deadline,not_before,generation,
		exists (select from ouf_mcp.tool_attempt a where a.service_principal_id=$1 and a.principal_id=$2 and a.tenant_id=$3
		 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=intent.admission_key::text),
		exists (select from ouf_mcp.tool_attempt a where a.service_principal_id=$1 and a.principal_id=$2 and a.tenant_id=$3
		 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=intent.admission_key::text
		 and (a.state='RUNNING' and a.outcome_code='SOURCE_API_RECEIPT_REQUIRED' or `+sourceAPIRetryable+`)),
		exists (select from ouf_mcp.tool_attempt a where a.service_principal_id=$1 and a.principal_id=$2 and a.tenant_id=$3
		 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=intent.admission_key::text
		 and a.state='FAILED' and not `+sourceAPIRetryable+`),
		(select a.codelist_abstention from ouf_mcp.tool_attempt a where a.service_principal_id=$1 and a.principal_id=$2 and a.tenant_id=$3
		 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=intent.admission_key::text and a.state='FAILED' and a.owner_status=422),
		($5::jsonb is null or arguments=$5::jsonb) from ouf_mcp.source_api_intent intent
		where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and command_key=$4`,
		append(scope, args)...).Scan(&out.Arguments, &out.AdmissionKey, &out.Deadline, &out.NotBefore, &out.Generation, &out.HasAttempt, &out.Recoverable, &out.Refused, &out.CodelistAbstention, &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err == nil && !matches {
		return orchestration.SourceAPIIntent{}, orchestration.ErrIdempotencyConflict
	}
	return out, err
}

func (s *Store) AdvanceSourceAPI(ctx context.Context, i orchestration.Identity, key, previous string, notBefore time.Time) error {
	if err := s.SettleSourceAPIDispatch(ctx, i, key, previous, orchestration.AttemptOutcome{Code: "SOURCE_API_RECEIPT_ABSENT"}); err != nil {
		return err
	}
	return s.advanceSourceAPIIntent(ctx, i, key, previous, notBefore)
}

// SettleSourceAPIDispatch only closes the returned attempt of this generation.
// Native recovery retains ownership of any UNKNOWN reservation.
func (s *Store) SettleSourceAPIDispatch(ctx context.Context, i orchestration.Identity, key, previous string, outcome orchestration.AttemptOutcome) error {
	// The caller captured this generation before its authorized receipt lookup.
	var id uuid.UUID
	var charge orchestration.Cost
	err := s.pool.QueryRow(ctx, `select a.attempt_id,r.reserved_tool_calls,r.reserved_result_bytes
		from ouf_mcp.source_api_intent i join ouf_mcp.tool_attempt a
		on (a.service_principal_id,a.principal_id,a.tenant_id)=(i.service_principal_id,i.principal_id,i.tenant_id)
		and a.idempotency_key=i.admission_key::text join ouf_mcp.budget_reservation r using(attempt_id)
		where i.service_principal_id=$1 and i.principal_id=$2 and i.tenant_id=$3 and i.command_key=$4 and i.admission_key=$5
		and a.capability_id='ouf.source.api.prepare' and a.state='RUNNING' and a.outcome_code='SOURCE_API_RECEIPT_REQUIRED'`,
		i.ServicePrincipalID, i.PrincipalID, i.TenantID, key, previous).Scan(&id, &charge.ToolCalls, &charge.ResultBytes)
	if err == nil {
		return s.Reconcile(ctx, id, charge, outcome)
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	return nil
}

func (s *Store) advanceSourceAPIIntent(ctx context.Context, i orchestration.Identity, key, previous string, notBefore time.Time) error {
	tag, err := s.pool.Exec(ctx, `update ouf_mcp.source_api_intent set generation=least(generation+1,128),
		admission_key=$6,not_before=greatest(transaction_timestamp(),$7)
		where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and command_key=$4 and admission_key=$5
		and not_before <= transaction_timestamp()
		and exists (select from ouf_mcp.tool_attempt a where a.service_principal_id=$1 and a.principal_id=$2
		 and a.tenant_id=$3 and a.capability_id='ouf.source.api.prepare' and a.idempotency_key=$5::uuid::text
		 and `+sourceAPIRetryable+`)`,
		i.ServicePrincipalID, i.PrincipalID, i.TenantID, key, previous, uuid.NewString(), notBefore)
	if err == nil && tag.RowsAffected() != 1 {
		return orchestration.ErrSourceAPIBudget
	}
	return err
}

// Claim the logical read in the same transaction as its admission. A second
// process sees either the active attempt or its reconciled retry schedule.
func reserveSourceAPIRead(ctx context.Context, tx pgx.Tx, in orchestration.AdmissionRequest) (*orchestration.SourceAPIReadBudget, error) {
	if in.SourceAPIReadKey == "" {
		return nil, errors.New("missing source API read identity")
	}
	scope := []any{in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID, in.CapabilityID, in.SourceAPIReadKey}
	_, err := tx.Exec(ctx, `insert into ouf_mcp.source_api_read_budget
		(service_principal_id,principal_id,tenant_id,capability_id,operation_key)
		values ($1,$2,$3,$4,$5) on conflict do nothing`, scope...)
	if err != nil {
		return nil, err
	}
	var b orchestration.SourceAPIReadBudget
	var busy bool
	var now time.Time
	const where = ` where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and capability_id=$4 and operation_key=$5`
	err = tx.QueryRow(ctx, `select attempts,deadline,not_before,exhausted,outcome_code,clock_timestamp(),
		active_attempt is not null and not exists (select from ouf_mcp.tool_attempt a where a.attempt_id=b.active_attempt
		and a.state='FAILED' and a.outcome_code='DISPATCH_NOT_STARTED')
		from ouf_mcp.source_api_read_budget b`+where+" for update", scope...).
		Scan(&b.Attempts, &b.Deadline, &b.NotBefore, &b.Exhausted, &b.Code, &now, &busy)
	if err != nil {
		return nil, err
	}
	if busy {
		// Only the holder can settle this read. Polling spends no attempts
		// and does not change either the stored deadline or the owner floor.
		if poll := now.Add(time.Duration(orchestration.PollIntervalSeconds) * time.Second); poll.After(b.NotBefore) {
			b.NotBefore = poll
		}
	}
	if !b.NotBefore.Add(in.AttemptTimeout).Before(b.Deadline) && now.Before(b.NotBefore) {
		b.Deadline = b.NotBefore.Add(24 * time.Hour)
	}
	if b.Exhausted || now.Before(b.NotBefore) {
		return nil, &b
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.source_api_read_budget set attempts=least(attempts+1,128),recovered_attempt=null,active_attempt=$6`+where, append(scope, in.AttemptID)...)
	b.Attempts = min(b.Attempts+1, 128)
	return &b, err
}
