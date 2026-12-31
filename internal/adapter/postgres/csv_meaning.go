package postgres

import (
	"context"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// No transaction spans consultation. A stale page cannot overwrite a choice.
// Read and write must cover the same rows: a missing label needs its sources to be completed.
const csvMeaningOpenSQL = `(disposition->>'kind' in ('CANDIDATE','PUBLISHED') and disposition->'preferred' is not null)`

func (s *Store) SaveCSVMeanings(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, ordinals []int) error {
	return s.saveMeanings(ctx, scope, sum, d, ordinals, nil)
}

// SaveCSVLive fences the private cursor separately from the visible draft.
// V2 stores result, outbox and receipt together in the private pipeline. It never
// changes csv_row_revision, the issued challenge or its selections.
func (s *Store) SaveCSVLive(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, owner *analysis.CSVRevision, ordinals []int) error {
	if owner == nil || owner.State != "IN_REVIEW" {
		return analysis.ErrConflict
	}
	return s.saveMeanings(ctx, scope, sum, d, ordinals, owner)
}

func (s *Store) saveMeanings(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, ordinals []int, owner *analysis.CSVRevision) error {
	live := owner != nil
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
	if head.Terms != nil && head.Terms.Active() || !live && head.CSVState != "" && !analysis.CSVEditable(head.CSVState) || head.Revision != d.Revision || head.CatalogHash != d.CatalogHash || head.Start.CSV == nil || head.Phase != "DRAFT" || head.Reason != "" || head.AdoptionPending || time.Now().Before(head.LeaseUntil) || m.State != "ACTIVE" || m.Binding != d.Start.Mandate.Binding || m.Generation != d.Start.Mandate.Generation || time.Now().UnixMilli() >= m.BoundView().ExpiresAtMs {
		return analysis.ErrConflict
	}
	if live {
		p, old := d.RowClass.Pipeline, head.RowClass.Pipeline
		if old == nil || p == nil || p.LiveSerial != old.LiveSerial+1 || head.Terms != nil || p.Pending() || old.Pending() || p.Plan != nil || len(p.Dispatch) != 0 || d.CSVReplacement != nil || len(ordinals) > 1 || head.Start.CSV.ModelID != d.Start.CSV.ModelID || head.RowClass.ClassRef != d.RowClass.ClassRef || p.Version != head.Start.CSV.Pin.SearchVersion() {
			return analysis.ErrConflict
		}
		current, e := csvHead(ctx, tx, d.AnalysisID)
		if e != nil {
			return e
		}
		if current == nil || (current.State != "IN_REVIEW" || current.Serial != owner.Serial || current.Revision != owner.Revision || current.OwnerVersion != owner.OwnerVersion || current.Receipt != owner.Receipt || current.BasisHash != owner.BasisHash || current.MeaningOffersHash != owner.MeaningOffersHash || current.Closed() || !time.Now().Before(owner.ReviewEnd)) {
			return analysis.ErrConflict
		}
		if len(ordinals) == 0 {
			if _, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set row_class=$2 where analysis_id=$1`, d.AnalysisID, d.RowClass); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
		if len(d.Items) != 1 || d.Items[0].Disposition.ReasonCode != analysis.CSVMeaningRequired {
			return analysis.ErrConflict
		}
	}
	var confirmed any
	if replacement := d.CSVReplacement; replacement != nil {
		p := head.RowClass.Pipeline
		if p == nil || p.Plan == nil || head.Start.CSV.ModelID != d.Start.CSV.ModelID ||
			replacement.Before != (analysis.CSVPlanRef{AnalysisID: head.AnalysisID, CommandKey: p.Plan.Command.CommandKey, Revision: p.Plan.Revision}) {
			return analysis.ErrConflict
		}
		if key := replacement.ConfirmedKey; key != nil {
			confirmed = key
		}
	}
	// A correction can reopen even an excluded column. Check the owner
	// version and the field perimeter again under the draft lock.
	correction := false
	if p := d.RowClass.Pipeline; head.Start.CSV.ReviewMeanings() && head.CSVState == "CHANGES_REQUESTED" && p != nil && p.Review != nil {
		prev, e := csvHead(ctx, tx, d.AnalysisID)
		if e != nil {
			return e
		}
		if prev == nil || prev.OwnerVersion != p.Review.Version {
			return analysis.ErrConflict
		}
		perimeter := prev.TableScope()
		for _, n := range slices.Concat(ordinals, p.Dispatch) {
			if !perimeter.Opens(n) {
				return analysis.ErrConflict
			}
		}
		correction = true
	}
	for _, ordinal := range ordinals {
		idx := slices.IndexFunc(d.Items, func(item analysis.TableItem) bool { return item.Ordinal == ordinal })
		if idx < 0 {
			return analysis.ErrConflict
		}
		item := d.Items[idx]
		tag, err := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2 and (`+csvMeaningOpenSQL+` or disposition->>'kind'='OPEN' or ($4 and disposition->>'kind'='EXCLUDE')) and (not $5 or (disposition->>'kind'='OPEN' or disposition->>'reasonCode'=$6))`, d.AnalysisID, ordinal, item.Disposition, correction, live, analysis.CSVMeaningRequired)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return analysis.ErrConflict
		}
	}
	pending := 0
	if p := d.RowClass.Pipeline; p != nil {
		for _, n := range p.Dispatch {
			tag, e := tx.Exec(ctx, `update ouf_mcp.analysis_table_item set work=work||jsonb_build_object('stage',$3::text),due_at=clock_timestamp()
        where analysis_id=$1 and ordinal=$2 and due_at is null and (disposition->>'kind' in ('OPEN','CANDIDATE','PUBLISHED') or ($4 and disposition->>'kind'='EXCLUDE'))`, d.AnalysisID, n, analysis.BatchRequest, correction)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return analysis.ErrConflict
			}
			pending++
		}
	}
	_, err = tx.Exec(ctx, `update ouf_mcp.analysis_table_draft set revision=revision+1,row_class=$2,
    row_work=case when $4::jsonb is null then row_work else jsonb_set(row_work,'{confirmedKey}',$4::jsonb) end,
    semantic_required=(select count(*) from ouf_mcp.analysis_table_item where analysis_id=$1 and due_at is null and disposition->>'kind' in ('CANDIDATE','PROPOSE')),
    phase=case when $3>0 then 'DISCOVERY' else phase end,pending=$3,due_at=case when $3>0 then clock_timestamp() end where analysis_id=$1`, d.AnalysisID, d.RowClass, pending, confirmed)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
