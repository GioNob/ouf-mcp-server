package postgres

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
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
	if head.Revision != d.Revision || head.Reason != analysis.CSVCheckCatalog || head.CatalogCheck == nil || d.CatalogCheck == nil ||
		head.Start.CSV == nil || head.Start.CSV.ModelID != d.Start.CSV.ModelID || head.Start.Mandate.Binding != d.Start.Mandate.Binding ||
		!head.CatalogCheck.Started.Equal(d.CatalogCheck.Started) || head.CatalogCheck.Attempts > d.CatalogCheck.Attempts || time.Now().Before(head.LeaseUntil) {
		return analysis.ErrConflict
	}
	if b == nil {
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
			state := item.Search.RepinCSV(item, b.Pin)
			if item.Ordinal == d.CatalogCheck.Ordinal {
				state.Attempts = max(d.CatalogCheck.Attempts, state.Attempts)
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
		_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1,phase='ROW_CLASSES',reason_code='',due_at=$2,
 row_work=case when $6::int<0 then jsonb_set(row_work-'catalogCheck','{attempts}',to_jsonb($7::int))
 else row_work-'catalogCheck' end,row_class=$3,catalog_hash=$4,pending=$5,semantic_required=0 where analysis_id=$1`, id, d.Due, d.RowClass, d.CatalogHash, pending, d.CatalogCheck.Ordinal, d.CatalogCheck.Attempts)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
