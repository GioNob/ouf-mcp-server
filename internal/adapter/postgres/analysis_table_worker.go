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

// A catalog refresh keeps the selected reference but removes the old
// candidates. A block can hide ROW_CLASSES even when no column is due.
const unverifiedClass = `(coalesce(d.row_class->>'classRef','')<>''
 and not coalesce(d.row_class->'candidates' @> jsonb_build_array(jsonb_build_object('classRef',d.row_class->>'classRef')),false))`

func (s *Store) ClaimTableWork(ctx context.Context, checksum string, now time.Time, limit int) (analysis.TableWork, error) {
	var job analysis.TableWork
	if limit < 1 || limit > analysis.BatchMaxItems {
		return job, analysis.ErrInvalid
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return job, err
	}
	defer tx.Rollback(ctx)
	var locked bool
	if err = tx.QueryRow(ctx, `select pg_try_advisory_xact_lock($1)`, batchWorkerAdmissionLock).Scan(&locked); err != nil || !locked {
		return job, err
	}
	var id string
	var rowWork []byte
	err = tx.QueryRow(ctx, `select d.analysis_id,p.service_principal_id,p.principal_id,p.tenant_id,
   d.revision,d.phase,d.catalog_hash,coalesce(d.row_class->>'classRef',''),d.row_work,d.csv_terms is null and not exists(select from ouf_mcp.csv_row_revision cr where cr.analysis_id=d.analysis_id)
 from ouf_mcp.analysis_table_draft d
 join ouf_mcp.profile_analysis p using(analysis_id)
 join ouf_mcp.analysis_batch_mandate m using(analysis_id)
 where ((d.phase in ('ROW_CLASSES','DISCOVERY') and d.due_at<=$1)
   or (d.phase='BLOCKED' and d.reason_code=$2 and m.state='ACTIVE'))
 and d.reason_code<>'CSV_CHECK_CATALOG' and (m.claim_reason='' or m.claim_after<=$1)
 and (d.lease_until is null or d.lease_until<=$1) and m.state<>'PENDING'
 and not exists(select from ouf_mcp.analysis_table_draft live where live.lease_until>$1 and live.phase<>'DRAFT')
 order by greatest(d.due_at,d.lease_until,m.claim_after),d.analysis_id limit 1 for update of d,m skip locked`, now, orchestration.DiscoveryFrameWait).Scan(
		&id, &job.Scope.Service, &job.Scope.Principal, &job.Scope.Tenant, &job.Revision, &job.Phase, &job.CatalogHash, &job.ClassRef, &rowWork, &job.BeforePlan)
	if errors.Is(err, pgx.ErrNoRows) {
		return job, nil
	}
	if err != nil {
		return job, err
	}
	ok, err := guardClaim(ctx, tx, id, now, tableQueue, func() error {
		var err error
		job.Start, err = readBatchStart(ctx, tx, job.Scope, id, checksum)
		if err != nil {
			return err
		}
		if job.Phase == "BLOCKED" {
			// Older workers cleared the draft clock, but kept each pending
			// column's clock, work and budget. Requeue once under the same lock.
			_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft d set
 phase=case when not `+unverifiedClass+` and exists(select from ouf_mcp.analysis_table_item where analysis_id=$1 and due_at is not null)
 then 'DISCOVERY' else 'ROW_CLASSES' end, reason_code='', revision=revision+1, due_at=$2
 where analysis_id=$1 and phase='BLOCKED' and reason_code=$3`, id, now.Add(time.Duration(orchestration.PollIntervalSeconds)*time.Second), orchestration.DiscoveryFrameWait)
			if err != nil {
				return err
			}
			job = analysis.TableWork{}
			return nil
		}
		switch job.Phase {
		case "ROW_CLASSES":
			var state analysis.TableWorkState
			if err = json.Unmarshal(rowWork, &state); err != nil {
				return analysis.ErrProfile
			}
			state.Stage = analysis.TableRowClasses
			job.Columns = []analysis.TableWorkItem{{Ordinal: -1, State: state}}
		case "DISCOVERY":
			rows, e := tx.Query(ctx, `select ordinal,name,metadata,work
   from ouf_mcp.analysis_table_item where analysis_id=$1 and due_at<=$2 and claim_reason='' order by due_at,ordinal limit $3`, id, now, limit)
			if e != nil {
				return e
			}
			var invalid int
			job.Columns, e = pgx.CollectRows(rows, func(row pgx.CollectableRow) (analysis.TableWorkItem, error) {
				col, err := scanTableWorkItem(row)
				invalid = col.Ordinal
				return col, err
			})
			if e != nil {
				var scan pgx.ScanArgError
				if !errors.As(e, &scan) || scan.ColumnIndex < 2 {
					return e
				}
				if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set claim_reason='ANALYSIS_CHECKPOINT_INVALID'
 where analysis_id=$1 and ordinal=$2`, id, invalid); err != nil {
					return err
				}
				job = analysis.TableWork{}
				return refreshTableQueue(ctx, tx, id, 0)
			}
			n := 1
			for n < len(job.Columns) && job.Columns[0].State.Stage == analysis.BatchPublished &&
				job.Columns[n].State.Stage == analysis.BatchPublished {
				n++
			}
			if len(job.Columns) > 0 {
				job.Columns = job.Columns[:n]
			}
		}
		if len(job.Columns) == 0 {
			// A stale draft clock cannot bring forward a pending column. Repair
			// both the count and the clock under the same revision fence.
			job = analysis.TableWork{}
			return refreshTableQueue(ctx, tx, id, 0)
		}
		if b := job.Start.CSV; b != nil && b.Pin.TypedColumns != nil && job.Columns[0].State.Stage == analysis.TableAssess {
			// Read declared identities under the same draft fence as the work.
			col := &job.Columns[0]
			item := analysis.TableReviewItem{Ordinal: col.Ordinal, Name: col.Name}
			if err = tx.QueryRow(ctx, `select disposition from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`, id, col.Ordinal).Scan(&item.Disposition); err != nil {
				return err
			}
			var reading analysis.CSVReading
			if !job.BeforePlan {
				draft := analysis.TableDraft{AnalysisID: id}
				if err = readCSVTerms(ctx, tx, &draft); err != nil {
					return err
				}
				if draft.Terms != nil {
					reading = draft.Terms.Command.Reading
				} else if prev, e := csvHead(ctx, tx, id); e != nil {
					return e
				} else if prev != nil && prev.Reading != nil {
					reading = *prev.Reading
				}
			}
			col.CSVTextOnly = reading.TextOnly(item)
		}
		job.Fence, job.Lease = uuid.NewString(), now.Add(analysis.BatchLease)
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set fence=$2,lease_until=$3,arguments_hash=null,current_ordinals=null
 where analysis_id=$1`, id, job.Fence, job.Lease)
		return err
	})
	if !ok || err != nil {
		return analysis.TableWork{}, err
	}
	return job, tx.Commit(ctx)
}

// A damaged checkpoint stays pending, with its input intact. Process every
// readable sibling before requiring intervention, never report a false DRAFT.
func refreshTableQueue(ctx context.Context, tx pgx.Tx, id string, semantic int) error {
	_, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft d set
 phase=case when q.pending=0 then 'DRAFT' when q.ready is null then 'BLOCKED' else 'DISCOVERY' end,
 reason_code=case when q.pending>0 and q.ready is null then 'ANALYSIS_CHECKPOINT_INVALID' else '' end,
 due_at=q.ready,pending=q.pending,semantic_required=semantic_required+$2,revision=revision+1,
 fence=null,lease_until=null,arguments_hash=null,current_ordinals=null
 from (select min(due_at) filter(where claim_reason='') as ready,count(*) as pending
 from ouf_mcp.analysis_table_item where analysis_id=$1 and due_at is not null) q where d.analysis_id=$1`, id, semantic)
	return err
}

func scanTableWorkItem(row pgx.CollectableRow) (analysis.TableWorkItem, error) {
	var item analysis.TableWorkItem
	err := row.Scan(&item.Ordinal, &item.Name, &item.Metadata, &item.State)
	return item, err
}

func (s *Store) TableProfileSummary(ctx context.Context, job analysis.TableWork) ([]analysis.TableWorkItem, error) {
	rows, err := s.pool.Query(ctx, `select ordinal,name,metadata,'{}'::jsonb from ouf_mcp.analysis_table_item
 where analysis_id=$1 order by ordinal limit 1024`, job.Start.ID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanTableWorkItem)
}

func tableFence(ctx context.Context, tx pgx.Tx, job analysis.TableWork, now time.Time, active bool) error {
	var found bool
	err := tx.QueryRow(ctx, `select m.state='ACTIVE' and m.generation=$5 and m.mandate_ref::text=$6
  from ouf_mcp.analysis_table_draft d join ouf_mcp.analysis_batch_mandate m using(analysis_id)
  where d.analysis_id=$1 and d.fence=$2 and d.lease_until>greatest($3,clock_timestamp()) and d.revision=$4 for update of d,m`,
		job.Start.ID, job.Fence, now, job.Revision, job.Start.Mandate.Generation, job.Start.Mandate.Ref).Scan(&found)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && active && !found) {
		return analysis.ErrFenced
	}
	return err
}

func (s *Store) BeginTableDispatch(ctx context.Context, job analysis.TableWork, hash string, now time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = tableFence(ctx, tx, job, now, true); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_batch_usage set provider_dispatches=provider_dispatches+1
 where analysis_id=$1 and provider_dispatches<provider_limit`, job.Start.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return analysis.ErrBatchDispatchBudget
	}
	ordinals := make([]int, 0, len(job.Columns))
	for _, col := range job.Columns {
		ordinals = append(ordinals, col.Ordinal)
		query := `update ouf_mcp.analysis_table_item set work=$2 where analysis_id=$1 and ordinal=$3`
		args := []any{job.Start.ID, col.State, col.Ordinal}
		if col.Ordinal < 0 {
			query = `update ouf_mcp.analysis_table_draft set row_work=$2 where analysis_id=$1`
			args = args[:2]
		}
		if _, err = tx.Exec(ctx, query, args...); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set arguments_hash=$2,current_ordinals=$3 where analysis_id=$1`,
		job.Start.ID, hash, ordinals)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return err
}

func (s *Store) FinishTableWork(ctx context.Context, job analysis.TableWork, results []analysis.TableWorkResult, now time.Time) error {
	if len(results) != len(job.Columns) || len(results) == 0 {
		return analysis.ErrInvalid
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	for i, r := range results {
		if r.Ordinal != job.Columns[i].Ordinal {
			return analysis.ErrInvalid
		}
	}
	var block string
	for _, r := range results {
		if r.BlockCode != "" {
			block = r.BlockCode
			break
		}
	}
	if err = tableFence(ctx, tx, job, now, block == ""); err != nil {
		return err
	}
	id := job.Start.ID
	if results[0].CheckCatalog && block == "" {
		// BeginTableDispatch charged every member under this fence. Restore
		// their retry counters atomically with the delegated probe.
		for _, result := range results {
			if !result.CheckCatalog {
				return analysis.ErrConflict
			}
			if result.Ordinal < 0 {
				_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_work=$2 where analysis_id=$1`, id, result.State)
			} else {
				_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3 where analysis_id=$1 and ordinal=$2`, id, result.Ordinal, result.State)
			}
			if err != nil {
				return err
			}
		}
		r := results[0]
		check := analysis.CSVCatalogCheck{Ordinal: r.Ordinal, Started: r.State.Started, Attempts: r.State.Attempts, Refusal: r.Refusal}
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set reason_code=$2,revision=revision+1,
 row_work=jsonb_set(row_work,'{catalogCheck}',$3::jsonb),due_at=$4,
 fence=null,lease_until=null,arguments_hash=null,current_ordinals=null where analysis_id=$1`, id, analysis.CSVCheckCatalog, check, r.Due)
	} else if block != "" {
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='BLOCKED',reason_code=$2,revision=revision+1,
   fence=null,lease_until=null,due_at=null,arguments_hash=null,current_ordinals=null where analysis_id=$1`, id, block)
	} else if job.Phase == "ROW_CLASSES" {
		result := results[0]
		if result.RowClass != nil {
			exactLookup := result.State.ClassLookup != ""
			keepClass := job.ClassRef != "" && exactLookup && len(result.RowClass.Candidates) == 0
			result.State.ClassLookup = ""
			phase := "CLASS_CHOICE"
			if !exactLookup && result.RowClass.ClassRef != "" && result.RowClass.ClassRef == job.ClassRef && job.Start.CSV != nil {
				// Publish the class and derive the next phase from the actual
				// queue in this transaction, with a single revision increment.
				if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set catalog_hash=$2,row_class=$3,row_work=$4 where analysis_id=$1`,
					id, result.CatalogHash, result.RowClass, result.State); err != nil {
					return err
				}
				if err = refreshTableQueue(ctx, tx, id, 0); err != nil {
					return err
				}
				return tx.Commit(ctx)
			}
			if len(result.RowClass.Candidates) == 0 {
				phase = "DRAFT"
				if keepClass {
					// The requested alternative was absent. Only fall back to
					// the former class if its evidence survived the lookup.
					var refresh bool
					if err = tx.QueryRow(ctx, `select `+unverifiedClass+` from ouf_mcp.analysis_table_draft d where analysis_id=$1`, id).Scan(&refresh); err != nil {
						return err
					}
					if refresh {
						phase = "ROW_CLASSES"
					}
				}
			}
			_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase=$2,catalog_hash=$3,row_class=case when $6 then row_class else $4 end,
   pending=case when $2='DRAFT' then 0 else pending end,revision=revision+1,row_work=$5,
   fence=null,lease_until=null,due_at=case when $2='ROW_CLASSES' then clock_timestamp() end,arguments_hash=null,current_ordinals=null where analysis_id=$1`,
				id, phase, result.CatalogHash, result.RowClass, result.State, keepClass)
			if err == nil && phase == "DRAFT" && !keepClass {
				err = reopenWithoutClass(ctx, tx, id, job.ClassRef, job.Start.CSV != nil && manifest.CSVMissingTermsEnabled())
			}
		} else {
			_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_work=$2,due_at=$3,revision=revision+1,
   fence=null,lease_until=null,arguments_hash=null,current_ordinals=null where analysis_id=$1`, id, result.State, result.Due)
		}
	} else {
		semantic := 0
		for _, r := range results {
			if job.BeforePlan && job.Start.CSV != nil && manifest.CSVMissingTermsEnabled() && r.State.Stage == analysis.BatchRequest && r.State.PublishedSearch && r.State.RequestID == "" && r.State.ConsecutiveFailures == 0 && !r.Due.IsZero() && job.Columns[0].State.Stage != analysis.BatchRequest {
				r.Due = time.Time{}
				r.Disposition = analysis.TableDisposition{Kind: "OPEN", ReasonCode: analysis.CSVLocalMiss, Alternatives: r.State.Assessments}
			}
			if r.Disposition.Kind == "CANDIDATE" || r.Disposition.Kind == "PROPOSE" {
				semantic++
			}
			_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,due_at=$4,
    disposition=coalesce($5::jsonb,disposition) where analysis_id=$1 and ordinal=$2`,
				id, r.Ordinal, r.State, batchTimestamp(r.Due), tableDispositionOrNil(r.Disposition))
			if err != nil {
				return err
			}
		}
		err = refreshTableQueue(ctx, tx, id, semantic)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	return err
}

func tableDispositionOrNil(d analysis.TableDisposition) any {
	if d.Kind == "" {
		return nil
	}
	return d
}

func tableDispatchEvidence(ctx context.Context, tx pgx.Tx, q analysis.BatchEvidenceRequest, proof analysis.BatchEvidence, now time.Time) (analysis.BatchEvidence, error) {
	var ordinals []int
	var phase, classRef string
	err := tx.QueryRow(ctx, `select phase,current_ordinals,lease_until,coalesce(row_class->>'classRef','') from ouf_mcp.analysis_table_draft
 where analysis_id=$1 and fence=$2 and arguments_hash=$3 and lease_until>greatest($4,clock_timestamp())`,
		q.AnalysisID, q.AttemptID, q.ArgumentsHash, now).Scan(&phase, &ordinals, &proof.LeaseUntil, &classRef)
	if errors.Is(err, pgx.ErrNoRows) {
		return proof, nil
	}
	if err != nil {
		return proof, err
	}
	stage := analysis.BatchStageForOperation(q.Operation)
	if q.TableDiscoveryVersion == 1 && stage != analysis.BatchStatus && stage != analysis.BatchCandidates {
		proof.WorkRef = analysis.Digest([]string{q.AnalysisID, q.Operation, q.ArgumentsHash})
	}
	if phase == "ROW_CLASSES" {
		proof.Bound = stage == analysis.TableRowClasses && len(ordinals) == 1 && ordinals[0] == -1
		return proof, nil
	}
	if phase != "DISCOVERY" || len(ordinals) == 0 || (len(ordinals) > 1 && stage != analysis.BatchPublished) {
		return proof, nil
	}
	rows, err := tx.Query(ctx, `select ordinal,work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=any($2::int[])`, q.AnalysisID, ordinals)
	if err != nil {
		return proof, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var ordinal int
		var state analysis.TableWorkState
		if err = rows.Scan(&ordinal, &state); err != nil {
			return proof, err
		}
		if stage != state.Stage {
			return proof, nil
		}
		switch stage {
		case analysis.BatchRequest:
			proof.DiscoveryArgumentsHash = q.ArgumentsHash
		case analysis.BatchStatus, analysis.BatchCandidates:
			if q.RequestID != state.RequestID || !analysis.ValidBatchHash(state.RequestHash) || state.DiscoveryBinding == "" {
				return proof, nil
			}
			proof.DiscoveryArgumentsHash, proof.DiscoveryBinding = state.RequestHash, state.DiscoveryBinding
		}
		if proof.DiscoveryArgumentsHash != "" {
			// Status and candidates must match the workRef in Gateway's
			// signed receipt for the original discovery request.
			if q.TableDiscoveryVersion == 1 {
				proof.WorkRef = analysis.Digest([]string{q.AnalysisID, "semantic.discovery.request", proof.DiscoveryArgumentsHash})
			} else {
				proof.WorkRef = state.DiscoveryWorkRef(q.AnalysisID, classRef, ordinal)
			}
		}
		count++
	}
	proof.Bound = count == len(ordinals)
	return proof, rows.Err()
}

// No class was found. Open the columns, but keep every choice of the person
// while a live CSV draft waits for a change to its missing terms.
func reopenWithoutClass(ctx context.Context, tx pgx.Tx, id, class string, live bool) error {
	_, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition='{"kind":"OPEN","reasonCode":"ROW_CLASS_REQUIRED"}',
 due_at=case when $3 then null else due_at end
 where analysis_id=$1 and ($2::text='' and not $3 or disposition->>'kind' is distinct from 'EXCLUDE')
 and not ($3 and exists(select from ouf_mcp.analysis_table_draft where analysis_id=$1 and csv_terms->>'Stage'='CHANGE'))`, id, class, live)
	return err
}
