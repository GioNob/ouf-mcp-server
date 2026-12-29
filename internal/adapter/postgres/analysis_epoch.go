package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/jackc/pgx/v5"
)

// ReadEpochStage reads what the analysis still has to do.
func (s *Store) ReadEpochStage(ctx context.Context, scope analysis.Scope, id string) (analysis.EpochStage, error) {
	var stage analysis.EpochStage
	err := s.pool.QueryRow(ctx, `select coalesce((select checkpoint->>'State' from ouf_mcp.csv_row_revision r where r.analysis_id=p.analysis_id order by revision desc limit 1),''),
 (select csv_terms from ouf_mcp.analysis_table_draft d where d.analysis_id=p.analysis_id)
 from ouf_mcp.profile_analysis p where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4`,
		id, scope.Service, scope.Principal, scope.Tenant).Scan(&stage.State, &stage.Terms)
	if errors.Is(err, pgx.ErrNoRows) {
		err = analysis.ErrScope
	}
	return stage, err
}

// MoveBatchEpoch saves the version that SettleEpoch accepted, together with
// the work that the previous one had stopped. The row lock and the comparison
// with the version just read let only one caller write.
func (s *Store) MoveBatchEpoch(ctx context.Context, scope analysis.Scope, checksum string, start analysis.BatchStart, epoch string) (analysis.BatchStart, error) {
	if !analysis.ValidBatchHash(epoch) || start.Authority == "" {
		return start, analysis.ErrInvalid
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return start, err
	}
	defer tx.Rollback(ctx)
	if err = lockBatchAnalysis(ctx, tx, scope, start.ID); err != nil {
		return start, err
	}
	current, err := readBatchStart(ctx, tx, scope, start.ID, checksum)
	if err != nil {
		return start, err
	}
	if current.Authority != start.Authority {
		return start, analysis.ErrScope
	}
	if current.Epoch != start.Epoch || current.Epoch == epoch {
		return current, nil // Another caller settled it. SettleEpoch looks again.
	}
	if _, err = tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{currentEpoch}',to_jsonb($2::text)) where analysis_id=$1`, start.ID, epoch); err != nil {
		return start, err
	}
	if current.CSV != nil {
		if err = reopenRights(ctx, tx, current); err != nil {
			return start, err
		}
	}
	moved, err := readBatchStart(ctx, tx, scope, start.ID, checksum)
	if err != nil {
		return start, err
	}
	return moved, tx.Commit(ctx)
}

// reopenRights undoes only the stops whose cause was the policy. Choices,
// proposals, their keys and the retained evidence stay as they are.
func reopenRights(ctx context.Context, tx pgx.Tx, start analysis.BatchStart) error {
	var phase, reason string
	var class analysis.TableRowClass
	var terms *analysis.CSVTerms
	now := time.Now().UTC()
	err := tx.QueryRow(ctx, `select phase,reason_code,row_class,csv_terms from ouf_mcp.analysis_table_draft where analysis_id=$1 for update`, start.ID).Scan(&phase, &reason, &class, &terms)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if class.ReopenRights(now, start) {
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, start.ID, class); err != nil {
			return err
		}
	}
	if terms.ReopenRights() {
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, start.ID, terms); err != nil {
			return err
		}
	}
	if phase == "BLOCKED" && analysis.RightsStop(reason) {
		if err = resetClaim(ctx, tx, start.ID); err != nil {
			return err
		}
		// The block replaced the phase. The work left tells which one it was.
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft d set
 phase=case when `+unverifiedClass+` then 'ROW_CLASSES' when d.pending=0 then 'DRAFT' when coalesce(d.row_class->>'classRef','')='' or coalesce(d.row_work->>'classLookup','')<>'' then 'ROW_CLASSES' else 'DISCOVERY' end,
 reason_code='',revision=revision+1,fence=null,lease_until=null,
 due_at=case when `+unverifiedClass+` then clock_timestamp() when d.pending>0 then coalesce(case when coalesce(d.row_class->>'classRef','')<>'' and coalesce(d.row_work->>'classLookup','')='' then
 (select min(due_at) from ouf_mcp.analysis_table_item i where i.analysis_id=d.analysis_id) end,clock_timestamp()) end where d.analysis_id=$1`, start.ID); err != nil {
			return err
		}
	}
	head, err := csvHead(ctx, tx, start.ID)
	if err != nil || head == nil {
		return err
	}
	if next, ok := head.ReopenRights(); ok {
		_, err = tx.Exec(ctx, `update ouf_mcp.csv_row_revision set checkpoint=$3 where analysis_id=$1 and command_key=$2`, start.ID, head.CommandKey, next)
	}
	return err
}

// OpenTableAnalysis finds the work that this person can still go on with on
// the same profile. A proposal already sent comes first: the practice would
// refuse any other. Work whose mandate is over never covers the work still open.
func (s *Store) OpenTableAnalysis(ctx context.Context, scope analysis.Scope, checksum string, p analysis.Profile, authority string) (string, error) {
	rows, err := s.pool.Query(ctx, `select a.analysis_id,m.start_ref::text,m.mandate_ref::text,m.generation,m.mandate_binding from ouf_mcp.profile_analysis a
 join ouf_mcp.analysis_table_draft d using(analysis_id) join ouf_mcp.analysis_batch_mandate m using(analysis_id)
 left join lateral (select checkpoint->>'State' as state,checkpoint->'Continuation'->>'terminal' as terminal from ouf_mcp.csv_row_revision r where r.analysis_id=a.analysis_id order by revision desc limit 1) r on true
 where a.service_principal_id=$1 and a.principal_id=$2 and a.tenant_id=$3 and a.manifest_checksum=any($4::char(64)[])
 and a.profile->>'mode'='TABLE_DISCOVERY_V1' and a.profile ? 'csv' and a.profile->>'authorityBinding'=$5
 and a.profile->>'assetId'=$6 and a.profile->>'profileId'=$7 and a.profile->>'schemaHash'=$8 and a.profile->>'unitRef'=$9
 and m.state='ACTIVE' and d.phase<>'BLOCKED'
 and coalesce(r.terminal::boolean,coalesce(r.state,'') in ('VISIBLE','REJECTED','REVOKED','CANCELLED')) is false
 order by r.state is not null desc,a.created_at desc`,
		scope.Service, scope.Principal, scope.Tenant, manifest.AnalysisManifests(checksum), authority, p.AssetID, p.ProfileID, p.SchemaHash, p.UnitRef)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	now := time.Now().UnixMilli()
	for rows.Next() {
		var id string
		var m analysis.BatchMandate
		if err = rows.Scan(&id, &m.StartRef, &m.Ref, &m.Generation, &m.Binding); err != nil {
			return "", err
		}
		// Only the signed binding knows when the mandate ends.
		if now < m.BoundView().ExpiresAtMs {
			return id, nil
		}
	}
	return "", rows.Err()
}
