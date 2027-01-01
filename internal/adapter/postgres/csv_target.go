package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Project the latest revision, including requests saved before this worker
// existed. The short claim serializes wakeups only. SaveCSV still fences each
// effect by draft, owner version, serial and active mandate.
func (s *Store) ClaimCSVTarget(ctx context.Context, now time.Time) (analysis.CSVTargetWake, error) {
	var q analysis.CSVTargetWake
	q.Fence = uuid.NewString()
	err := s.pool.QueryRow(ctx, `with candidate as (
 select d.analysis_id,p.service_principal_id,p.principal_id,p.tenant_id,
 p.profile#>>'{csv,pin,practiceRef}' practice, r.checkpoint c,
 case when r.checkpoint->>'State'='CHANGES_REQUESTED' then r.checkpoint#>>'{MeaningTargets,requestId}'
 when r.checkpoint->>'State' in ('PREPARED','SENT_UNCERTAIN') then r.checkpoint->>'RefreshedBy' else '' end request,
 d.row_work->'targetWake' w
 from ouf_mcp.analysis_table_draft d
 join ouf_mcp.profile_analysis p using(analysis_id)
 join ouf_mcp.analysis_batch_mandate m using(analysis_id)
 cross join lateral (select checkpoint from ouf_mcp.csv_row_revision where analysis_id=d.analysis_id order by revision desc limit 1) r
 where d.phase='DRAFT' and d.csv_terms is null and d.reason_code='' and d.arguments_hash is null
 and m.state='ACTIVE' and (d.lease_until is null or d.lease_until<=$1)
 and (r.checkpoint->>'State'<>'IN_REVIEW' or coalesce((d.row_class#>>'{pipeline,LiveUntil}')::timestamptz,'-infinity')<=$1)
 and r.checkpoint ? 'MeaningOffers' and coalesce(r.checkpoint#>>'{Continuation,terminal}','false')<>'true'
 and coalesce(r.checkpoint->>'TargetHeld','false')<>'true'
 and (r.checkpoint->>'State' in ('IN_REVIEW','PASS','VERIFYING')
 or r.checkpoint->>'State'='CHANGES_REQUESTED' and r.checkpoint ? 'MeaningTargets'
 or r.checkpoint->>'State' in ('PREPARED','SENT_UNCERTAIN') and r.checkpoint ? 'RefreshedBy')
 and (r.checkpoint->>'Due')::timestamptz<=$1
 and (d.row_work#>>'{targetWake,serial}' is distinct from r.checkpoint->>'Serial'
 or d.row_work#>>'{targetWake,revision}' is distinct from r.checkpoint->>'Revision'
 or (d.row_work#>>'{targetWake,due}')::timestamptz<=$1)
 order by (d.row_work#>>'{targetWake,due}')::timestamptz nulls first,d.analysis_id
 limit 1 for update of d skip locked
 )
 update ouf_mcp.analysis_table_draft d set row_work=jsonb_set(d.row_work,'{targetWake}',
 jsonb_build_object('fence',$2::text,'due',$3::timestamptz,'serial',c->'Serial','revision',c->'Revision',
 'failures',coalesce(w->'failures','0'::jsonb)))
 from candidate where d.analysis_id=candidate.analysis_id
 returning d.analysis_id,service_principal_id,principal_id,tenant_id,practice,request,
 (c->>'Serial')::bigint,(c->>'Revision')::bigint,coalesce((w->>'failures')::int,0)`, now, q.Fence, now.Add(analysis.BatchLease)).Scan(&q.AnalysisID, &q.Scope.Service, &q.Scope.Principal, &q.Scope.Tenant, &q.PracticeRef, &q.RequestID, &q.Serial, &q.Revision, &q.Failures)
	if errors.Is(err, pgx.ErrNoRows) {
		return analysis.CSVTargetWake{}, nil
	}
	return q, err
}

func (s *Store) FinishCSVTarget(ctx context.Context, q analysis.CSVTargetWake, due time.Time) error {
	// Serialize with SaveCSV before reading the latest checkpoint. A chat
	// can advance the revision without replacing the wake fence.
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var current bool
	err = tx.QueryRow(ctx, `select phase='DRAFT' and csv_terms is null and reason_code='' and arguments_hash is null
 from ouf_mcp.analysis_table_draft where analysis_id=$1 and row_work#>>'{targetWake,fence}'=$2 for update`, q.AnalysisID, q.Fence).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) && q.StopReason == "" {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return analysis.ErrConflict
	}
	if err != nil {
		return err
	}
	head, err := csvHead(ctx, tx, q.AnalysisID)
	if err != nil {
		return err
	}
	if !current || head == nil || head.Serial != q.Serial || head.Revision != q.Revision {
		return analysis.ErrConflict
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_work=jsonb_set(row_work,'{targetWake}',
 ((row_work->'targetWake')-'fence') || jsonb_build_object('due',$3::timestamptz,'failures',$4::int,'stopReason',$5::text))
 where analysis_id=$1 and row_work#>>'{targetWake,fence}'=$2`, q.AnalysisID, q.Fence, batchTimestamp(due), q.Failures, q.StopReason)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
