package postgres

import (
	"context"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

// The worker has released its lease. The draft revision fences simultaneous
// readers and a change to the mandate invalidates the probe.
func (s *Store) SaveCSVCatalogCheck(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, b *analysis.CSVBinding) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	id := d.AnalysisID
	head, err := readTableHead(ctx, tx, scope, id, "", sum, true)
	if err != nil {
		return err
	}
	// The head has no practice state while the proofs are being renewed, and
	// the catalog can change again in that window.
	state, err := csvState(ctx, tx, id)
	if err != nil {
		return err
	}
	correction := head.Start.CSV.ReviewMeanings() && state == "CHANGES_REQUESTED"
	var targets *analysis.CSVRevision
	if check := d.CatalogCheck; check != nil && check.TargetRequest != "" {
		origin, e := csvHead(ctx, tx, id)
		if e != nil {
			return e
		}
		targets = origin
		if !correction || origin == nil || origin.MeaningTargets == nil || origin.Serial != check.TargetSerial || origin.MeaningTargets.RequestID != check.TargetRequest || origin.TargetHeld || origin.TargetStop != "" || b == nil || b.Pin.Catalog.PublicationSetID != origin.MeaningTargets.PublicationSetID {
			return analysis.ErrConflict
		}
	}
	pipeline := b != nil && head.Phase == "DRAFT" && head.Reason == "" && head.Terms == nil && !head.AdoptionPending && (correction || head.CSVState == "" && head.RowClass.Pipeline.Pending())
	if head.Revision != d.Revision || d.CatalogCheck == nil ||
		head.Start.CSV == nil || head.Start.CSV.ModelID != d.Start.CSV.ModelID || head.Start.Mandate.Binding != d.Start.Mandate.Binding ||
		head.Start.Mandate.Generation != d.Start.Mandate.Generation || time.Now().Before(head.LeaseUntil) {
		return analysis.ErrConflict
	}
	if !pipeline && (head.Reason != analysis.CSVCheckCatalog || head.CatalogCheck == nil ||
		!head.CatalogCheck.Started.Equal(d.CatalogCheck.Started) || head.CatalogCheck.Attempts > d.CatalogCheck.Attempts) {
		return analysis.ErrConflict
	}
	if b == nil && d.Reason == "" {
		err = refuseCSVCandidate(ctx, tx, head, d.CatalogCheck.Attempts, d.Due)
	} else if b == nil {
		if d.Phase != "BLOCKED" && (d.Reason != analysis.CSVCheckCatalog || d.Phase != head.Phase || d.Due.IsZero()) {
			return analysis.ErrConflict
		}
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1,phase=$2,reason_code=$3,due_at=$4,
 row_work=jsonb_set(row_work,'{catalogCheck}',$5::jsonb) where analysis_id=$1`, id, d.Phase, d.Reason, batchTimestamp(d.Due), d.CatalogCheck)
	} else {
		m := head.Start.Mandate
		if m.State != "ACTIVE" || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs || !head.Start.CSVSuccessor(b.Pin) || b.ModelID != head.Start.CSV.ModelID || b.PracticeVersion < head.Start.CSV.PracticeVersion {
			return analysis.ErrConflict
		}
		items, e := tableReviewItems(ctx, tx, id)
		if e != nil {
			return e
		}
		pending := 0
		for _, item := range items {
			if item.Disposition.Kind == "EXCLUDE" {
				continue
			}
			for _, path := range d.CatalogCheck.Rejected[item.Ordinal] {
				if !slices.Contains(item.Search.RejectedMeanings, path) {
					item.Search.RejectedMeanings = append(item.Search.RejectedMeanings, path)
				}
			}
			state := item.Search.RepinCSV(item, b.Pin)
			if item.Ordinal == d.CatalogCheck.Ordinal {
				state.Attempts = max(d.CatalogCheck.Attempts, state.Attempts)
			}
			if targets != nil {
				if v, ok := targets.ReusedDisposition(head, item, *b, time.Now()); ok {
					state.Options, state.Sources = nil, nil
					state.Assessments = append([]analysis.TableCandidate{*v.Preferred}, v.Alternatives...)
					if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,disposition=$4,due_at=null where analysis_id=$1 and ordinal=$2`, id, item.Ordinal, state, v); err != nil {
						return err
					}
					continue
				}
			}
			if correction && item.Disposition.Kind == "OPEN" && item.Disposition.ReasonCode != "EVIDENCE_PENDING" {
				// There is no proof to renew. A correction searches again only
				// for the requested columns, once the others are verified.
				state.PublishedSearch = item.Search.PublishedSearch
				if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,due_at=null where analysis_id=$1 and ordinal=$2`, id, item.Ordinal, state); err != nil {
					return err
				}
				continue
			}
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,due_at=$4,
 disposition='{"kind":"OPEN","reasonCode":"EVIDENCE_PENDING"}' where analysis_id=$1 and ordinal=$2`, id, item.Ordinal, state, d.Due); err != nil {
				return err
			}
			pending++
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, b); err != nil {
			return err
		}
		// pending counts columns only. The retained class reference is a
		// lookup hint until the new catalog returns its candidate evidence.
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1,
 phase='ROW_CLASSES',reason_code='',due_at=$2,
 row_work=case when $6::int<0 then jsonb_set(row_work-'catalogCheck','{attempts}',to_jsonb($7::int))
 else row_work-'catalogCheck' end,row_class=$3,catalog_hash=$4,pending=$5,semantic_required=0 where analysis_id=$1`, id, d.Due, d.RowClass, d.CatalogHash, pending, d.CatalogCheck.Ordinal, d.CatalogCheck.Attempts)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// The catalog did not change, so waiting cannot help. Leave every other
// column and the total budget untouched.
func refuseCSVCandidate(ctx context.Context, tx pgx.Tx, head analysis.TableDraft, attempts int, now time.Time) error {
	id, ordinal := head.AnalysisID, head.CatalogCheck.Ordinal
	if ordinal < 0 {
		row := analysis.TableRowClass{TriedClasses: head.RowClass.TriedClasses, Reason: analysis.CSVCandidateRefused, Refusal: head.CatalogCheck.Refusal}
		if err := reopenWithoutClass(ctx, tx, id, "", true); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DRAFT',reason_code='',revision=revision+1,due_at=null,pending=0,row_class=$2,
 row_work=jsonb_set(row_work-'catalogCheck','{attempts}',to_jsonb($3::int)) where analysis_id=$1`, id, row, attempts)
		return err
	}
	var state analysis.TableWorkState
	if err := tx.QueryRow(ctx, `select work from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal=$2`, id, ordinal).Scan(&state); err != nil {
		return err
	}
	state.Attempts = max(attempts, state.Attempts)
	r := analysis.RefuseCSVCandidate(head.Start.CSV, ordinal, state, now)
	if _, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$3,due_at=$4,disposition=coalesce($5::jsonb,disposition) where analysis_id=$1 and ordinal=$2`,
		id, ordinal, r.State, batchTimestamp(r.Due), tableDispositionOrNil(r.Disposition)); err != nil {
		return err
	}
	resolved, semantic := 0, 0
	if r.Due.IsZero() {
		resolved = 1
	}
	if r.Disposition.Kind == "CANDIDATE" {
		semantic = 1
	}
	_, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set reason_code='',revision=revision+1,pending=pending-$2,semantic_required=semantic_required+$3,
 phase=case when pending=$2 then 'DRAFT' else phase end,row_work=row_work-'catalogCheck',
 due_at=(select min(due_at) from ouf_mcp.analysis_table_item where analysis_id=$1) where analysis_id=$1`, id, resolved, semantic)
	return err
}
