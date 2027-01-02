package postgres

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

// ClaimOpenDataOffer arbitrates across replicas in one autocommitted statement.
func (s *Store) ClaimOpenDataOffer(ctx context.Context, key [32]byte) (bool, error) {
	tag, err := s.pool.Exec(ctx, `insert into ouf_mcp.csv_open_data_offer(scope_practice_hash)
 values($1) on conflict do nothing`, key[:])
	return tag.RowsAffected() == 1, err
}

func csvPropertyRefused(ctx context.Context, tx pgx.Tx, scope analysis.Scope, start analysis.BatchStart, r analysis.CSVRevision) (bool, error) {
	key, hash := r.HeldProposalClaim(start)
	if key == "" {
		return false, nil
	}
	var proven bool
	err := tx.QueryRow(ctx, `select exists(select from ouf_mcp.idempotency_claim c join ouf_mcp.tool_attempt a on a.attempt_id=c.attempt_id
		where c.service_principal_id=$1 and c.principal_id=$2 and c.tenant_id=$3 and c.owner='onboarding'
		and c.capability_id='ouf.managed-source.onboarding.review.prepare' and c.operation_class='COMMAND'
		and c.idempotency_key=$4 and c.request_hash=$5 and a.owner_status=422 and a.owner_code='CSV_NATIVE_PROPERTY'
		and a.state<>'SUCCEEDED')`, scope.Service, scope.Principal, scope.Tenant, key, hash).Scan(&proven)
	return proven, err
}

func csvState(ctx context.Context, tx pgx.Tx, id string) (string, error) {
	var state string
	err := tx.QueryRow(ctx, `select checkpoint->>'State' from ouf_mcp.csv_row_revision where analysis_id=$1 order by revision desc limit 1`, id).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return state, err
}

func csvCanSave(head, prev *analysis.CSVRevision, next analysis.CSVRevision) bool {
	return analysis.CSVCanSave(head, prev, next)
}
func csvHead(ctx context.Context, tx pgx.Tx, id string) (*analysis.CSVRevision, error) {
	var rev analysis.CSVRevision
	err := tx.QueryRow(ctx, `select checkpoint from ouf_mcp.csv_row_revision where analysis_id=$1 order by revision desc limit 1`, id).Scan(&rev)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &rev, err
}

// CSVHead reads the last proposal in any phase of the draft.
func (s *Store) CSVHead(ctx context.Context, scope analysis.Scope, id string) (*analysis.CSVRevision, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var owned bool
	if err = tx.QueryRow(ctx, `select exists(select 1 from ouf_mcp.profile_analysis where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4)`, id, scope.Service, scope.Principal, scope.Tenant).Scan(&owned); err != nil {
		return nil, err
	}
	if !owned {
		return nil, analysis.ErrScope
	}
	return csvHead(ctx, tx, id)
}

// CSVProposalDraft includes work before the first accepted dispatch. The
// publication lookup below must still require a sent proposal.
func (s *Store) CSVProposalDraft(ctx context.Context, scope analysis.Scope, practice, source, profile string) (string, bool, error) {
	var id string
	var model bool
	err := s.pool.QueryRow(ctx, `select min(analysis_id::text),bool_or(has_model) from
 (select analysis_id, exists(select 1 from ouf_mcp.csv_row_revision r
 where r.analysis_id=profile_analysis.analysis_id) as has_model
 from ouf_mcp.profile_analysis
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
 and profile#>>'{csv,pin,practiceRef}'=$4 and profile#>>'{csv,pin,sourceId}'=$5
 and profile#>>'{csv,pin,profileHash}'=$6 limit 2) p
 having count(*)=1`, scope.Service, scope.Principal, scope.Tenant, practice, source, profile).Scan(&id, &model)
	return id, model, err
}

// A search selector has no analysis ID. Never guess between matching practices.
// An analysis that sent nothing has no part in the publication.
func (s *Store) CSVAnalysis(ctx context.Context, scope analysis.Scope, practice, source string) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `select min(analysis_id::text) from
 (select analysis_id from ouf_mcp.profile_analysis
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
 and profile#>>'{csv,pin,practiceRef}'=$4 and profile#>>'{csv,pin,sourceId}'=$5
 and exists(select 1 from ouf_mcp.csv_row_revision r where r.analysis_id=profile_analysis.analysis_id
 and (r.revision>1 or coalesce(r.checkpoint->>'Delivery','') not in ($6,$7))) limit 2) p
 having count(*)=1`, scope.Service, scope.Principal, scope.Tenant, practice, source, analysis.DeliveryPrepared, analysis.DeliveryRefused).Scan(&id)
	return id, err
}

func (s *Store) CSVSnapshot(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return analysis.TableDraft{}, nil, nil, err
	}
	defer tx.Rollback(ctx)
	d, err := readTableHead(ctx, tx, scope, id, "", sum, false)
	if err != nil {
		return d, nil, nil, err
	}
	if d.Start.CSV == nil || d.Phase != "DRAFT" {
		return d, nil, nil, analysis.ErrConflict
	}
	items, err := tableReviewItems(ctx, tx, id)
	if err != nil {
		return d, nil, nil, err
	}
	rev, err := csvHead(ctx, tx, id)
	if err != nil {
		return d, nil, nil, err
	}
	if rev != nil && rev.State == "HELD" {
		d.CSVPropertyRefused, err = csvPropertyRefused(ctx, tx, scope, d.Start, *rev)
		if err != nil {
			return d, nil, nil, err
		}
	}
	return d, items, rev, tx.Commit(ctx)
}

func (s *Store) SaveCSV(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, prev *analysis.CSVRevision, next analysis.CSVRevision) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	id := d.AnalysisID
	current, err := readTableHead(ctx, tx, scope, id, "", sum, true)
	if err != nil {
		return err
	}
	m := current.Start.Mandate
	// A pending adoption prevents any new proposal. It can only cancel
	// an automatic return, under the same checkpoint fence below.
	cancelReturn := prev != nil && prev.State == analysis.CSVRefused && prev.KeyAgain && next.State == analysis.CSVRefused && !next.KeyAgain
	if current.Start.CSV == nil || current.Start.CSV.ModelID != d.Start.CSV.ModelID || current.Revision != d.Revision || current.Phase != "DRAFT" || current.AdoptionPending && !cancelReturn || time.Now().Before(current.LeaseUntil) || m.State != "ACTIVE" || m.Binding != d.Start.Mandate.Binding || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs {
		return analysis.ErrConflict
	}
	head, err := csvHead(ctx, tx, id)
	if err != nil {
		return err
	}
	if head != nil && head.State == "HELD" && next.State == analysis.CSVRefused {
		proven, e := csvPropertyRefused(ctx, tx, scope, current.Start, *head)
		if e != nil {
			return e
		}
		if !proven {
			return analysis.ErrConflict
		}
	}
	if current.Start.CSV.ReviewMeanings() != (next.MeaningOffers != nil) {
		return analysis.ErrConflict
	}
	if next.Access != nil && (!current.Start.CSV.Pin.HasColumnAccess() || next.NewProposal()) {
		return analysis.ErrConflict
	}
	if !csvCanSave(head, prev, next) || next.ReplacementPin != nil && (next.State != "STALE" || !current.Start.CSVSuccessor(*next.ReplacementPin) || next.PreviousPin == nil || analysis.Digest(*next.PreviousPin) != analysis.Digest(current.Start.CSV.Pin)) {
		return analysis.ErrConflict
	}
	if current.Terms != nil && (d.Terms == nil || d.Terms.Serial != current.Terms.Serial) {
		return analysis.ErrConflict
	}
	if next.NewProposal() {
		if next.RefreshedBy != "" || head != nil && head.MeaningTargets != nil {
			if head == nil || !head.ValidTargetProposal(current, next) || current.Terms != nil || d.RowClass.ClassRef != current.RowClass.ClassRef || d.CatalogHash != current.CatalogHash {
				return analysis.ErrConflict
			}
			// The proposal key is the owner's requestId. The existing unique
			// (analysis_id, command_key) fence covers retries and lost commits.
			// Keep the new FITs on the same draft for later corrections.
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, id, d.RowClass); err != nil {
				return err
			}
		}
		if j := current.Terms; j != nil {
			if j.Stage != "READY" || j.Command.CommandKey != next.CommandKey || j.Intent != next.Intent || j.OwnerVersion != next.OwnerVersion || j.Attempts != next.Attempts || !j.Started.Equal(next.Started) {
				return analysis.ErrConflict
			}
			// Copy from the fenced journal in the same transaction that clears it.
			next.TermHistory, next.Recoveries = j.History, j.Recoveries
		}
		// The local sequence includes refused commands. Their owner revision
		// is still available for the correction. Keep every consumed key.
		tag, err := tx.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) select $1,coalesce(max(revision),0)+1,$2,$3 from ouf_mcp.csv_row_revision where analysis_id=$1 on conflict do nothing`, id, next.CommandKey, next)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return analysis.ErrKeyReuse
		}
		update := "update ouf_mcp.analysis_table_draft set revision=revision+1 where analysis_id=$1"
		if current.Terms != nil {
			update = "update ouf_mcp.analysis_table_draft set revision=revision+1,csv_terms=null where analysis_id=$1"
		}
		_, err = tx.Exec(ctx, update, id)
		if err != nil {
			return err
		}
	} else {
		_, err = tx.Exec(ctx, `update ouf_mcp.csv_row_revision set checkpoint=$3 where analysis_id=$1 and command_key=$2`, id, next.CommandKey, next)
		if err != nil {
			return err
		}
	}
	if next.Terms != nil {
		if current.Terms != nil || !analysis.CSVOpensTerms(head, next) {
			return analysis.ErrConflict
		}
		// Preserve the selected paths until the exact published revisions
		// have been reassessed against the replacement catalog.
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2 where analysis_id=$1`, id, next.Terms); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if pin := next.ReplacementPin; pin != nil {
		// Invalidate all derived choices atomically with the new release. Keep
		// both the previous basis and the consumed attempt and time budgets.
		if _, err = tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv,pin}',$2::jsonb) where analysis_id=$1`, id, pin); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set
 disposition='{"kind":"OPEN","reasonCode":"EVIDENCE_PENDING"}',due_at=null,
 work=work-ARRAY['stage','requestId','requestHash','discoveryBinding','completedCount','ownerEnd','options','assessments','sources','intent','assessmentPending','assessmentRevision','assessmentDigest','publishedSearch']
 where analysis_id=$1`, id); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',revision=revision+1,
 catalog_hash=$2,row_class='{}',pending=total,semantic_required=0,due_at=clock_timestamp(),
 reason_code='',fence=null,lease_until=null,current_ordinals=null,arguments_hash=null where analysis_id=$1`, id, strings.TrimPrefix(pin.Catalog.Hash, "sha256:")); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// CSVForAssets only resolves files on the current owner-authorized page.
// Ambiguous histories must never select an arbitrary analysis.
func (s *Store) CSVForAssets(ctx context.Context, scope analysis.Scope, assets []string) (map[string]string, error) {
	// A file can be opened again once its analysis is closed: the last one is
	// in use. Several worksheets are several works, and none stands for the file.
	rows, err := s.pool.Query(ctx, `select asset,min(analysis_id) from (
  select distinct on (asset,unit) asset,unit,analysis_id from (
   select profile#>>'{csv,pin,assetId}' asset,profile#>>'{csv,pin,unitProfileRef,unitRef}' unit,analysis_id::text,created_at
   from ouf_mcp.profile_analysis
   where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
   and profile#>>'{csv,pin,assetId}'=any($4::text[])) work
  order by asset,unit,created_at desc,analysis_id) used
 group by 1 having count(*)=1`, scope.Service, scope.Principal, scope.Tenant, assets)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := map[string]string{}
	for rows.Next() {
		var asset, id string
		if err := rows.Scan(&asset, &id); err != nil {
			return nil, err
		}
		ids[asset] = id
	}
	return ids, rows.Err()
}
