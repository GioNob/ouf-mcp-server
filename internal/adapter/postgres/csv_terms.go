package postgres

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

func readCSVTerms(ctx context.Context, tx pgx.Tx, d *analysis.TableDraft) error {
	err := tx.QueryRow(ctx, `select csv_terms from ouf_mcp.analysis_table_draft where analysis_id=$1`, d.AnalysisID).Scan(&d.Terms)
	if d.Terms != nil && d.Terms.Active() {
		d.CSVState = "TERMS"
	}
	return err
}

// SaveCSVKey keeps the key that the person confirmed. It is no proposal: the
// revision and the terms stay as they are.
func (s *Store) SaveCSVKey(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	head, err := readTableHead(ctx, tx, scope, d.AnalysisID, "", sum, true)
	if err != nil {
		return err
	}
	if d.ConfirmedKey == nil || head.Phase != "DRAFT" || head.Start.CSV == nil || head.Revision != d.Revision || head.Start.CSV.ModelID != d.Start.CSV.ModelID || head.AdoptionPending {
		return analysis.ErrConflict
	}
	if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_work=jsonb_set(row_work,'{confirmedKey}',$2::jsonb) where analysis_id=$1`, d.AnalysisID, d.ConfirmedKey); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// DropCSVPlan gives back a plan that was ready, after an answer that cannot
// change. The name is checked under the lock: a newer plan stays. It is no
// proposal, so the revision stays too. A draft that cannot take a proposal now
// keeps its plan for later.
func (s *Store) DropCSVPlan(ctx context.Context, scope analysis.Scope, sum string, plan analysis.CSVPlanRef) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	head, err := readTableHead(ctx, tx, scope, plan.AnalysisID, "", sum, true)
	if err != nil {
		return err
	}
	m := head.Start.Mandate
	if !head.HasCSVPlan(plan) || time.Now().Before(head.LeaseUntil) || m.State != "ACTIVE" || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs {
		return nil
	}
	head.DropCSVPlan()
	if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, plan.AnalysisID, head.RowClass); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// The serial fences even two callers holding the same draft revision. An
// admission is still required for every effect outside this transaction.
func (s *Store) SaveCSVTerms(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, j analysis.CSVTerms) error {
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
	m := head.Start.Mandate
	if head.Phase != "DRAFT" || head.Start.CSV == nil || head.Revision != d.Revision || head.Start.CSV.ModelID != d.Start.CSV.ModelID || head.AdoptionPending || time.Now().Before(head.LeaseUntil) || m.State != "ACTIVE" || m.Binding != d.Start.Mandate.Binding || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs {
		return analysis.ErrConflict
	}
	if old := head.Terms; old != nil {
		if old.Serial+1 != j.Serial || !old.Started.Equal(j.Started) || old.Attempts > j.Attempts || old.Active() && old.Intent != j.Intent {
			return analysis.ErrConflict
		}
	} else if j.Serial != 1 || head.CSVState != "" && !analysis.CSVEditable(head.CSVState) {
		return analysis.ErrConflict
	}
	head.TakeCSVPlan(j)
	if j.Installs(head.Terms) {
		if j.Pin == nil || j.OwnerVersion < head.Start.CSV.PracticeVersion {
			return analysis.ErrProfile
		}
		if !head.Start.CSVSuccessor(*j.Pin) && analysis.Digest(head.Start.CSV.Pin) != analysis.Digest(*j.Pin) {
			return analysis.ErrEpochChanged
		}
		items, err := tableReviewItems(ctx, tx, id)
		if err != nil {
			return err
		}
		previous := head.Start.CSV.Pin
		if err = j.Install(&head, items); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, head.Start.CSV); err != nil {
			return err
		}
		if previous.SearchVersion() != j.Pin.SearchVersion() {
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item
                set work=(work-'searchedIntents') || jsonb_build_object('searchCatalog',$2::text)
                where analysis_id=$1`, id, j.Pin.SearchVersion()); err != nil {
				return err
			}
		}
		for _, item := range items {
			if !j.NeedsTerm(item) {
				continue
			}
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3,work=(work-ARRAY['stage','requestId','requestHash','discoveryBinding','completedCount','ownerEnd','options','assessments','sources','assessmentPending','assessmentRevision','assessmentDigest']) || jsonb_build_object('meaningOrigin',$4::jsonb) where analysis_id=$1 and ordinal=$2`, id, item.Ordinal, item.Disposition, item.Search.MeaningOrigin); err != nil {
				return err
			}
		}
		j.Refreshed, j.Linked, j.Renewed = nil, nil, nil
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set csv_terms=$2,row_class=$3,catalog_hash=$4,
 semantic_required=case when $5 then (select count(*) from ouf_mcp.analysis_table_item where analysis_id=$1 and disposition->>'kind' in ('CANDIDATE','PROPOSE')) else semantic_required end where analysis_id=$1`, id, j, head.RowClass, head.CatalogHash, j.Installs(head.Terms))
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
