package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func seedTableReviewEffects(ctx context.Context, tx pgx.Tx, id, service string, now time.Time) error {
	_, err := tx.Exec(ctx, `with seeded as (
 update ouf_mcp.analysis_table_item set effect=jsonb_build_object('stage',
  case disposition->>'kind' when 'CANDIDATE' then 'ADOPT' else 'PROPOSE' end),effect_due=$2
 where analysis_id=$1 and disposition->>'kind' in ('CANDIDATE','PROPOSE') returning ordinal
 ) update ouf_mcp.analysis_table_draft set semantic_work='{"stage":"CONTEXT"}',semantic_due=$2,review_actor_service=$3
 where analysis_id=$1 and exists(select from seeded)`, id, now, service)
	return err
}

func resumeTableReview(ctx context.Context, tx pgx.Tx, draft analysis.TableDraft, service string, now time.Time) error {
	tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set reason_code='',semantic_due=$2
  where analysis_id=$1 and review_actor_service=$3 and reason_code=$4`, draft.AnalysisID, now, service, analysis.TableBatchDisabled)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return analysis.ErrScope
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set effect=effect-'code',effect_due=$2
  where analysis_id=$1 and effect->>'code'=$3`, draft.AnalysisID, now, analysis.TableBatchDisabled)
	return err
}

func resubmitTableReview(ctx context.Context, tx pgx.Tx, draft analysis.TableDraft, service string, command analysis.TableCommand, now time.Time) error {
	if draft.Reason != "" || !draft.SemanticPrepared || command.ResubmitBatchID != draft.SemanticBatchID ||
		!analysis.CanonicalUUID(command.ResubmitBatchID) || draft.CatalogHash != analysis.TableCatalogHash() {
		return analysis.ErrConflict
	}
	var effect analysis.TableReviewEffect
	err := tx.QueryRow(ctx, `select semantic_work from ouf_mcp.analysis_table_draft
 where analysis_id=$1 and review_actor_service=$2 and fence is null`, draft.AnalysisID, service).Scan(&effect)
	if errors.Is(err, pgx.ErrNoRows) {
		return analysis.ErrScope
	}
	if err != nil {
		return err
	}
	effect.Stage, effect.PreviousBatchID, effect.Sent = "RESUBMIT", effect.BatchID, false
	effect.PriorBatchIDs = append(effect.PriorBatchIDs, effect.BatchID)
	// Scope the owner command to this explicit action and its predecessor. Keep
	// the original work budget and retain past submissions in command receipts.
	key := uuid.NewSHA1(uuid.NameSpaceOID, []byte(analysis.Digest([]any{"table-review-resubmit.v1", draft.AnalysisID, effect.PreviousBatchID, command.Key})))
	key[6] = key[6]&0x0f | 0x40
	effect.CommandKey = key.String()
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set semantic_work=$2,semantic_due=$3 where analysis_id=$1`,
		draft.AnalysisID, effect, now)
	return err
}

func resumeTableReviewAssessment(ctx context.Context, tx pgx.Tx, draft analysis.TableDraft, service string, now time.Time) error {
	tag, err := tx.Exec(ctx, `with refreshed as (
 update ouf_mcp.analysis_table_item i set effect=effect-'code',effect_due=$3
 from ouf_mcp.analysis_table_draft d where d.analysis_id=$1 and d.review_actor_service=$2 and d.fence is null
 and i.analysis_id=d.analysis_id and i.ordinal=(d.semantic_work->>'staleOrdinal')::int
 and i.effect->>'code'='TABLE_ASSESSMENT_REFRESHED'
 and (i.effect->'refreshedAssessment'->>'expiresAt')::timestamptz>$3 returning i.ordinal
 ) update ouf_mcp.analysis_table_draft d set reason_code='',semantic_work=semantic_work-'staleOrdinal',semantic_due=$3
 where analysis_id=$1 and exists(select from refreshed)`, draft.AnalysisID, service, now)
	if err == nil && tag.RowsAffected() != 1 {
		err = analysis.ErrConflict
	}
	return err
}

func (s *Store) ClaimTableReviewEffect(ctx context.Context, scope analysis.Scope, id, checksum string, now time.Time) (analysis.TableReviewJob, error) {
	var job analysis.TableReviewJob
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return job, err
	}
	defer tx.Rollback(ctx)
	var review string
	var effect []byte
	var locked bool
	if err = tx.QueryRow(ctx, `select pg_try_advisory_xact_lock($1)`, batchWorkerAdmissionLock).Scan(&locked); err != nil || !locked {
		return job, err
	}
	err = tx.QueryRow(ctx, `select d.review_id::text,d.semantic_work
 from ouf_mcp.analysis_table_draft d join ouf_mcp.profile_analysis p using(analysis_id)
 where d.analysis_id=$1 and p.principal_id=$2 and p.tenant_id=$3 and d.review_actor_service=$4
 and d.phase='SUBMITTED' and d.semantic_due<=$5 and (d.lease_until is null or d.lease_until<=$5)
 and not exists(select from ouf_mcp.analysis_table_draft live where live.lease_until>$5 and live.phase<>'DRAFT')
 for update of d skip locked`, id, scope.Principal, scope.Tenant, scope.Service, now).Scan(&review, &effect)
	if errors.Is(err, pgx.ErrNoRows) {
		return job, nil
	}
	if err != nil {
		return job, err
	}
	ok, err := guardClaim(ctx, tx, id, now, reviewQueue, func() error {
		if json.Unmarshal(effect, &job.Effect) != nil {
			return analysis.ErrProfile
		}
		var err error
		job.Draft, err = readTableHead(ctx, tx, scope, "", review, checksum, false)
		if err != nil {
			return err
		}
		job.Ordinal = -1
		if job.Effect.Stage == "COLLECT" {
			err = tx.QueryRow(ctx, `select ordinal,disposition,effect from ouf_mcp.analysis_table_item
  where analysis_id=$1 and effect_due<=$2 and claim_reason='' order by effect_due,ordinal limit 1`, id, now).
				Scan(&job.Ordinal, &job.Disposition, &job.Effect)
			var scan pgx.ScanArgError
			invalid := errors.As(err, &scan) && scan.ColumnIndex > 0
			if invalid {
				// Keep the effect and its key for reconciliation. Other
				// effects may be collected, but submission needs all of them.
				if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set claim_reason='ANALYSIS_CHECKPOINT_INVALID'
 where analysis_id=$1 and ordinal=$2`, id, job.Ordinal); err != nil {
					return err
				}
			}
			if invalid || errors.Is(err, pgx.ErrNoRows) {
				// A submitted review cannot be declared complete without its
				// effects. Repair an early clock or stop for reconciliation.
				_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set semantic_due=q.ready,
 reason_code=case when q.ready is null then coalesce(q.held,'ANALYSIS_REVIEW_EFFECT_MISSING') else '' end,
 revision=revision+1,fence=null,lease_until=null from
 (select min(effect_due) filter(where claim_reason='') ready,min(nullif(claim_reason,'')) held
  from ouf_mcp.analysis_table_item where analysis_id=$1 and effect_due is not null) q where analysis_id=$1`, id)
				job = analysis.TableReviewJob{}
				return err
			}
			if err != nil {
				return err
			}
		}
		job.Fence, job.Until = uuid.NewString(), now.Add(analysis.BatchLease)
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set fence=$2,lease_until=$3 where analysis_id=$1`, id, job.Fence, job.Until)
		return err
	})
	if !ok || err != nil {
		return analysis.TableReviewJob{}, err
	}
	return job, tx.Commit(ctx)
}

func tableReviewFence(ctx context.Context, tx pgx.Tx, job analysis.TableReviewJob, now time.Time, active bool) error {
	return tableFence(ctx, tx, analysis.TableWork{Start: job.Draft.Start, Fence: job.Fence, Revision: job.Draft.Revision}, now, active)
}

func (s *Store) BeginTableReviewEffect(ctx context.Context, job analysis.TableReviewJob, now time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = tableReviewFence(ctx, tx, job, now, true); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_batch_usage set provider_dispatches=provider_dispatches+1
 where analysis_id=$1 and provider_dispatches<provider_limit`, job.Draft.AnalysisID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return analysis.ErrBatchDispatchBudget
	}
	if job.Ordinal >= 0 {
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set effect=$3 where analysis_id=$1 and ordinal=$2`,
			job.Draft.AnalysisID, job.Ordinal, job.Effect)
	} else {
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set semantic_work=$2 where analysis_id=$1`, job.Draft.AnalysisID, job.Effect)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	return err
}

func (s *Store) FinishTableReviewEffect(ctx context.Context, job analysis.TableReviewJob, d orchestration.Decision, now time.Time) error {
	if !d.Valid() {
		return analysis.ErrInvalid
	}
	due, code := d.Due(), d.BlockCode()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = tableReviewFence(ctx, tx, job, now, code == ""); err != nil {
		return err
	}
	id := job.Draft.AnalysisID
	head := job.Effect
	if job.Ordinal >= 0 {
		job.Effect.Code = code
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set effect=$3,effect_due=$4 where analysis_id=$1 and ordinal=$2`,
			id, job.Ordinal, job.Effect, batchTimestamp(due))
		if err != nil {
			return err
		}
		var next *time.Time
		var held string
		err = tx.QueryRow(ctx, `select semantic_work,q.ready,coalesce(q.held,'')
   from ouf_mcp.analysis_table_draft cross join
   (select min(effect_due) filter(where claim_reason='') ready,min(nullif(claim_reason,'')) held
    from ouf_mcp.analysis_table_item where analysis_id=$1 and effect_due is not null) q
   where analysis_id=$1`, id).Scan(&head, &next, &held)
		if err != nil {
			return err
		}
		if next != nil {
			due = *next
		} else {
			due = time.Time{}
			if code == "" {
				code = held
			}
		}
		if code == "" && next == nil {
			var batch string
			err = tx.QueryRow(ctx, `select coalesce(min(effect->>'batchId'),'' ) from ouf_mcp.analysis_table_item
   where analysis_id=$1 and effect->>'batchId' is not null`, id).Scan(&batch)
			if err != nil {
				return err
			}
			head.Stage, head.BatchID = "DONE", batch
			if batch != "" {
				head.Stage, due = "SUBMIT", now
			}
		}
		if code == analysis.TableAssessBindingStale {
			head.StaleOrdinal = &job.Ordinal
		}
	}
	if code != "" {
		due = time.Time{}
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set semantic_work=$2,semantic_due=$3,reason_code=$4,
  semantic_required=case when $2::jsonb->>'stage'='DONE' and coalesce($2::jsonb->>'batchId','')='' then 0 else semantic_required end,
  revision=revision+1,fence=null,lease_until=null where analysis_id=$1`, id, head, batchTimestamp(due), code)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return err
}

func (s *Store) TableConfirmationItems(ctx context.Context, scope analysis.Scope, review, checksum string, revision int64) (analysis.TableDraft, []analysis.TableReviewItem, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return analysis.TableDraft{}, nil, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, "", review, checksum, false)
	if err != nil {
		return draft, nil, err
	}
	if draft.Revision != revision || draft.Phase != "SUBMITTED" || draft.Reason != "" || draft.SemanticReviewRequired && !draft.SemanticPrepared {
		return draft, nil, analysis.ErrConflict
	}
	items, err := tableReviewItems(ctx, tx, draft.AnalysisID)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return draft, items, err
}

func tableReviewItems(ctx context.Context, tx pgx.Tx, id string) ([]analysis.TableReviewItem, error) {
	rows, err := tx.Query(ctx, `select ordinal,name,coalesce(metadata->>'accessLabel',''),coalesce(metadata->>'intent',''),disposition,effect,(metadata->>'invalidCount')::bigint,
		`+tableSearchSQL+`||jsonb_build_object('stage',case when $2 then work->'stage' end,
		  'sources',case when $2 then work->'sources' end,
          'requestId',work->'requestId','unverifiableTerms',work->'unverifiableTerms',
		  'options',case when $2 and work#>'{options,0,retainedTarget}' is not null then work->'options' end,
		  'assessments',case when $2 and disposition->'alternatives' is not null then work->'assessments' end)
		from ouf_mcp.analysis_table_item where analysis_id=$1 order by ordinal`, id, manifest.CSVMissingTermsEnabled())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (analysis.TableReviewItem, error) {
		var out analysis.TableReviewItem
		err := row.Scan(&out.Ordinal, &out.Name, &out.AccessLabel, &out.OriginalIntent, &out.Disposition, &out.Effect, &out.InvalidCount, &out.Search)
		return out, err
	})
}

func confirmTableMapping(ctx context.Context, tx pgx.Tx, draft *analysis.TableDraft, proof []analysis.TableVerifiedPublication) error {
	if draft.Reason != "" || draft.SemanticReviewRequired && !draft.SemanticPrepared {
		return analysis.ErrConflict
	}
	items, err := tableReviewItems(ctx, tx, draft.AnalysisID)
	if err != nil {
		return err
	}
	mapping, err := analysis.CompileTableMapping(*draft, items, proof)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set compiled_mapping=$2,confirmed_publications=$3 where analysis_id=$1`, draft.AnalysisID, mapping, proof)
	return err
}

func (s *Store) ReadConfirmedTableMapping(ctx context.Context, scope analysis.Scope, id, checksum string) (json.RawMessage, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	draft, err := readTableHead(ctx, tx, scope, id, "", checksum, false)
	if err != nil {
		return nil, err
	}
	if draft.Phase != "CONFIRMED" || draft.CatalogHash != analysis.TableCatalogHash() {
		return nil, analysis.ErrConflict
	}
	var body json.RawMessage
	err = tx.QueryRow(ctx, `select compiled_mapping from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&body)
	return body, err
}
