package postgres

import (
	"context"
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func openingMatches(s *analysis.CSVSelection, b *analysis.CSVBinding) bool {
	if s == nil {
		return b.ReaderRevision != nil && b.Destination == nil
	}
	return s.State == "OPENING" && s.Typed == (b.ReaderRevision != nil) && s.Selected != nil && b.Destination != nil && *s.Selected == *b.Destination
}

// EarlierCSVAsked uses profile_analysis_actor (migration 014) for the three
// identity keys. EXISTS stops at the first matching opening of this file.
// Keep the JSON predicates in sync with CSVSelection.WasAsked.
func (s *Store) EarlierCSVAsked(ctx context.Context, scope analysis.Scope, p analysis.Profile) (bool, error) {
	var asked bool
	err := s.pool.QueryRow(ctx, `select exists (
 select from ouf_mcp.profile_analysis
 where service_principal_id=$1 and principal_id=$2 and tenant_id=$3
 and profile->>'mode'='TABLE_DISCOVERY_V1' and profile->>'assetId'=$4 and profile->>'unitRef'=$5
 and case when profile ? 'csvSelection' then
    profile #>> '{csvSelection,Asked}' = 'true'
 or profile #>> '{csvSelection,Changed}' = 'true'
 or profile #> '{csvSelection,Hint}' <> 'null'::jsonb
 or jsonb_array_length(nullif(profile #> '{csvSelection,Lists}','null'::jsonb)) > 0
 or profile #>> '{csvSelection,Answer}' <> ''
 or profile #>> '{csvSelection,Selected,mode}' = 'REPLACE'
 else profile #>> '{csv,destination,mode}' = 'REPLACE' end
)`, scope.Service, scope.Principal, scope.Tenant, p.AssetID, p.UnitRef).Scan(&asked)
	return asked, err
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
