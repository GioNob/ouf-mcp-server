package postgres

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// No transaction spans consultation. A stale page cannot overwrite a choice.
// Read and write must cover the same rows: a missing label needs its sources to be completed.
const csvMeaningOpenSQL = `(disposition->>'kind' in ('CANDIDATE','PUBLISHED') and disposition->'preferred' is not null)`

func (s *Store) SaveCSVMeanings(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, ordinals []int) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	head, err := readTableHead(ctx, tx, scope, d.AnalysisID, "", sum, true)
	if err != nil {
		return err
	}
	if (head.Terms == nil) != (d.Terms == nil) || head.Terms != nil && head.Terms.Serial != d.Terms.Serial {
		return analysis.ErrConflict
	}
	m := head.Start.Mandate
	if head.Terms != nil && head.Terms.Active() || head.CSVState != "" && !analysis.CSVEditable(head.CSVState) || head.Revision != d.Revision || head.CatalogHash != d.CatalogHash || head.Start.CSV == nil || head.Phase != "DRAFT" || head.Reason != "" || head.AdoptionPending || time.Now().Before(head.LeaseUntil) || m.State != "ACTIVE" || m.Binding != d.Start.Mandate.Binding || m.Generation != d.Start.Mandate.Generation || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs {
		return analysis.ErrConflict
	}
	for _, ordinal := range ordinals {
		if len(d.Items) == 0 || ordinal < d.Items[0].Ordinal || ordinal-d.Items[0].Ordinal >= len(d.Items) {
			return analysis.ErrConflict
		}
		item := d.Items[ordinal-d.Items[0].Ordinal]
		if item.Ordinal != ordinal {
			return analysis.ErrConflict
		}
		tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2 and `+csvMeaningOpenSQL, d.AnalysisID, ordinal, item.Disposition)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return analysis.ErrConflict
		}
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1,row_class=$2,semantic_required=$3 where analysis_id=$1`, d.AnalysisID, d.RowClass, d.SemanticCount)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
