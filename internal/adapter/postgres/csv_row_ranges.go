package postgres

import (
	"context"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// SaveCSVCatalogCheck only accepts a suspended worker. Here the reader
// replaces the complete row class before page packing, with no worker lease.
func (s *Store) SaveCSVRowRanges(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft) error {
	m := d.Start.Mandate
	tag, err := s.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft d
 set row_class=$1, revision=d.revision+1
 from ouf_mcp.profile_analysis p join ouf_mcp.analysis_batch_mandate m using(analysis_id)
 where d.analysis_id=p.analysis_id and d.analysis_id=$2 and d.revision=$3
 and d.phase='CLASS_CHOICE' and d.catalog_hash=$4 and d.reason_code=''
 and (d.lease_until is null or d.lease_until<=clock_timestamp())
 and p.service_principal_id=$5 and p.principal_id=$6 and p.tenant_id=$7
 and p.manifest_checksum=any($8::char(64)[]) and p.profile->'csv' is not null
 and m.state='ACTIVE' and m.mandate_binding=$9 and m.generation=$10
 and clock_timestamp()<to_timestamp($11::double precision/1000)`,
		d.RowClass, d.AnalysisID, d.Revision, d.CatalogHash, scope.Service, scope.Principal,
		scope.Tenant, manifest.AnalysisManifests(sum), m.Binding, m.Generation, m.BoundView().ExpiresAtMs)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return analysis.ErrConflict
	}
	return nil
}
