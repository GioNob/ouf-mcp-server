package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// A batch already binds the tenant, client, subject, issuer and signed unit.
// The remaining key is the owner's immutable onboardingVersionId. Serialize
// first writers and keep this metadata separate from table discovery progress.
func (s *Store) PinFileRowModel(ctx context.Context, scope analysis.Scope, checksum string, start analysis.BatchStart, version string) (string, error) {
	if !analysis.CanonicalUUID(version) || version == uuid.Nil.String() || start.Profile.UnitRef != "table:0" ||
		start.FileContracts.Model == "" || !start.FileContracts.Enabled() {
		return "", analysis.ErrProfile
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	if err = lockBatchAnalysis(ctx, tx, scope, start.ID); err != nil {
		return "", err
	}
	var state string
	err = tx.QueryRow(ctx, `select state from ouf_mcp.analysis_batch_mandate
		where analysis_id=$1 and mandate_ref=$2 and generation=$3 and mandate_binding=$4 for update`,
		start.ID, start.Mandate.Ref, start.Mandate.Generation, start.Mandate.Binding).Scan(&state)
	if err != nil {
		return "", err
	}
	current, err := readBatchStart(ctx, tx, scope, start.ID, checksum)
	if err != nil {
		return "", err
	}
	if (state != "ACTIVE" && state != "EXPIRED") || !current.Seeded || current.Profile != start.Profile ||
		current.Authority != start.Authority || current.Epoch != start.Epoch || current.FileContracts != start.FileContracts ||
		current.Mandate.StartBinding != start.Mandate.StartBinding || current.Revision != start.Revision {
		return "", analysis.ErrConflict
	}
	var id string
	err = tx.QueryRow(ctx, `select coalesce(profile->'fileModels'->>$2::text,'')
		from ouf_mcp.profile_analysis where analysis_id=$1 for update`, start.ID, version).Scan(&id)
	if err != nil {
		return "", err
	}
	if id == "" {
		id = uuid.NewString()
		tag, err := tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{fileModels}',
			coalesce(profile->'fileModels','{}'::jsonb) || jsonb_build_object($2::text,$3::text))
			where analysis_id=$1 and not (coalesce(profile->'fileModels','{}'::jsonb) ? $2::text)
			and jsonb_typeof(coalesce(profile->'fileModels','{}'::jsonb))='object'`, start.ID, version, id)
		if err != nil {
			return "", err
		}
		if tag.RowsAffected() != 1 {
			return "", analysis.ErrConflict
		}
	}
	if !analysis.ValidBatchAttempt(id) || id == version {
		return "", analysis.ErrProfile
	}
	return id, tx.Commit(ctx)
}

func rowCommandReceipt(ctx context.Context, q planReceiptReader, scope analysis.Scope, id string, cmd analysis.RowCommand) (analysis.RowReceipt, bool, error) {
	var receipt analysis.RowReceipt
	var intent, ref string
	err := q.QueryRow(ctx, `select request_hash,result_ref from ouf_mcp.tool_attempt
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3 and capability_id='ouf.source.analysis.decide'
 and operation_class='COMMAND' and idempotency_key=$4 and state='SUCCEEDED'`, scope.Service, scope.Principal, scope.Tenant, cmd.Key).Scan(&intent, &ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return receipt, false, nil
	}
	if err != nil {
		return receipt, false, err
	}
	if intent != cmd.Intent {
		return receipt, true, analysis.ErrKeyReuse
	}
	var saved struct {
		ID      string
		Receipt analysis.RowReceipt
	}
	if json.Unmarshal([]byte(ref), &saved) != nil || saved.ID != id || saved.Receipt.Revision < 1 {
		return receipt, true, analysis.ErrProfile
	}
	return saved.Receipt, true, nil
}

func (s *Store) RowCommandReceipt(ctx context.Context, scope analysis.Scope, id string, cmd analysis.RowCommand) (analysis.RowReceipt, bool, error) {
	return rowCommandReceipt(ctx, s.pool, scope, id, cmd)
}

// All owner I/O precedes the transaction. The profile revision fences late
// readers independently of the immutable owner revision in RowProgress.
func (s *Store) SaveRowProgress(ctx context.Context, scope analysis.Scope, checksum string, start analysis.BatchStart, p analysis.RowProgress, cmd analysis.RowCommand) (analysis.RowReceipt, error) {
	var zero analysis.RowReceipt
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback(ctx)
	if cmd.Key != "" {
		if _, err = tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, analysis.Digest([]any{scope, cmd.Key})); err != nil {
			return zero, err
		}
	}
	if err = lockBatchAnalysis(ctx, tx, scope, start.ID); err != nil {
		return zero, err
	}
	var state string
	err = tx.QueryRow(ctx, `select state from ouf_mcp.analysis_batch_mandate where analysis_id=$1 and mandate_ref=$2 and generation=$3 and mandate_binding=$4 for update`, start.ID, start.Mandate.Ref, start.Mandate.Generation, start.Mandate.Binding).Scan(&state)
	if err != nil {
		return zero, err
	}
	if state != "ACTIVE" || time.Now().UnixMilli() >= start.Mandate.BoundView().ExpiresAtMs {
		return zero, analysis.ErrScope
	}
	current, err := readBatchStart(ctx, tx, scope, start.ID, checksum)
	if err != nil {
		return zero, err
	}
	if current.Row == nil || current.Authority != start.Authority || current.Epoch != start.Epoch {
		return zero, analysis.ErrScope
	}
	if cmd.Key != "" {
		if receipt, found, err := rowCommandReceipt(ctx, tx, scope, start.ID, cmd); found || err != nil {
			return receipt, err
		}
	}
	if analysis.Digest(p.CodelistProposals) != analysis.Digest(current.Row.CodelistProposals) || p.SchemaColumns != current.Row.SchemaColumns || p.Contracts != current.Row.Contracts || p.ModelID != current.Row.ModelID || current.Row.PracticeRef != "" && p.PracticeRef != current.Row.PracticeRef ||
		p.OwnerVersion < current.Row.OwnerVersion || start.Revision != current.Revision ||
		p.ColumnCount < 0 || p.ColumnCount > 1024 || current.Profile.ColumnCount > 0 && p.ColumnCount != current.Profile.ColumnCount ||
		(p.Current.Revision == 0) != (p.ColumnCount == 0) {
		return zero, analysis.ErrConflict
	}
	// The checkpoint and the undispatched generation must survive together.
	// A crash before Reserve is distinguishable from a missing owner receipt.
	if p.Mutation != nil {
		args, err := p.MutationArguments(start)
		if err != nil {
			return zero, err
		}
		tag, err := tx.Exec(ctx, `insert into ouf_mcp.source_api_intent
   (service_principal_id,principal_id,tenant_id,command_key,arguments,admission_key)
   values ($1,$2,$3,$4,$5,$4) on conflict do nothing`, scope.Service, scope.Principal, scope.Tenant, p.Mutation.CommandKey, args)
		if err != nil {
			return zero, err
		}
		if tag.RowsAffected() != 1 {
			return zero, analysis.ErrKeyReuse
		}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return zero, err
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(jsonb_set(profile,'{row}',$3::jsonb),'{columnCount}',to_jsonb($4::integer)),revision=revision+1
 where analysis_id=$1 and revision=$2 and profile->>'mode'='API_SCHEMA_V1'`, start.ID, start.Revision, raw, p.ColumnCount)
	if err != nil {
		return zero, err
	}
	if tag.RowsAffected() != 1 {
		return zero, analysis.ErrConflict
	}
	if cmd.Key != "" {
		ref, err := json.Marshal(struct {
			ID      string
			Receipt analysis.RowReceipt
		}{start.ID, p.Current})
		if err != nil {
			return zero, err
		}
		_, err = tx.Exec(ctx, `insert into ouf_mcp.tool_attempt
   (attempt_id,service_principal_id,principal_id,tenant_id,capability_id,operation_class,manifest_checksum,
   idempotency_key,request_hash,correlation_id,state,dispatch_state,completed_at,outcome_code,result_ref)
   values($1,$2,$3,$4,'ouf.source.analysis.decide','COMMAND',$5,$6,$7,$8,'SUCCEEDED','NOT_DISPATCHED',transaction_timestamp(),'SUCCEEDED',$9)`,
			uuid.New(), scope.Service, scope.Principal, scope.Tenant, checksum, cmd.Key, cmd.Intent, uuid.New(), string(ref))
		if err != nil {
			return zero, err
		}
	}
	return p.Current, tx.Commit(ctx)
}
