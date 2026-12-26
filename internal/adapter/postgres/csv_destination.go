package postgres

import (
	"context"
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5"
)

func openingMatches(s *analysis.CSVSelection, b *analysis.CSVBinding) bool {
	if s == nil {
		return b.ReaderRevision != nil && b.Destination == nil
	}
	return s.State == "OPENING" && s.Typed == (b.ReaderRevision != nil) && s.Selected != nil && b.Destination != nil && *s.Selected == *b.Destination
}

// EarlierCSVSelections matches the file, not the permissions it was opened with.
func (s *Store) EarlierCSVSelections(ctx context.Context, scope analysis.Scope, p analysis.Profile) ([]analysis.CSVSelection, error) {
	rows, err := s.pool.Query(ctx, `select coalesce(profile->'csvSelection',jsonb_build_object('Selected',profile->'csv'->'destination'))
 from ouf_mcp.profile_analysis where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
 and profile->>'mode'='TABLE_DISCOVERY_V1' and profile->>'assetId'=$4 and profile->>'unitRef'=$5
 and (profile ? 'csvSelection' or profile->'csv' ? 'destination')`,
		scope.Service, scope.Principal, scope.Tenant, p.AssetID, p.UnitRef)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (analysis.CSVSelection, error) {
		var raw []byte
		var out analysis.CSVSelection
		if err := row.Scan(&raw); err != nil {
			return out, err
		}
		return out, json.Unmarshal(raw, &out)
	})
}

// Lock in the same order as batch completion. Compare the whole opening,
// including its revision, so stale reads cannot supersede a human answer.
func (s *Store) SaveCSVSelection(ctx context.Context, scope analysis.Scope, start analysis.BatchStart, next analysis.CSVSelection) error {
	m := start.Mandate
	if !start.ReaderOpening || start.Selection == nil || next.Revision != start.Selection.Revision+1 || m.State != "ACTIVE" {
		return analysis.ErrConflict
	}
	old, err := json.Marshal(start.Selection)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = lockBatchAnalysis(ctx, tx, scope, start.ID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `update ouf_mcp.profile_analysis p set profile=jsonb_set(profile,'{csvSelection}',$3::jsonb)
 where analysis_id=$1 and profile->'csvSelection'=$2::jsonb and profile->>'readerOpening'='true'
 and profile->>'authorityBinding'=$4 and coalesce(profile->>'currentEpoch',profile->>'policyEpoch')=$5
 and exists(select from ouf_mcp.analysis_batch_mandate where analysis_id=$1 and state='ACTIVE'
 and mandate_ref=$6 and generation=$7 and mandate_binding=$8 and extract(epoch from clock_timestamp())*1000<$9 for share)`,
		start.ID, old, raw, start.Authority, start.Epoch, m.Ref, m.Generation, m.Binding, m.BoundView().ExpiresAtMs)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return analysis.ErrConflict
	}
	return tx.Commit(ctx)
}
