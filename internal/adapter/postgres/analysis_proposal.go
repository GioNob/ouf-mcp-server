package postgres

import (
	"context"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// LinkProposal records a proposal command under a practice of the caller.
// A practice of another scope gets no link.
func (s *Store) LinkProposal(ctx context.Context, scope analysis.Scope, id, key string) error {
	_, err := s.pool.Exec(ctx, `insert into ouf_mcp.analysis_proposal(analysis_id,command_key)
		select analysis_id,$5 from ouf_mcp.profile_analysis
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4
		on conflict do nothing`, id, scope.Service, scope.Principal, scope.Tenant, key)
	return err
}

// PracticeProposals lists the proposals of a practice of the caller, oldest
// first, and whether more exist. Another scope gets ErrScope.
func (s *Store) PracticeProposals(ctx context.Context, scope analysis.Scope, id string, offset, limit int) ([]string, bool, error) {
	var owned bool
	err := s.pool.QueryRow(ctx, `select exists(select 1 from ouf_mcp.profile_analysis
		where analysis_id=$1 and service_principal_id=$2 and principal_id=$3 and tenant_id=$4)`,
		id, scope.Service, scope.Principal, scope.Tenant).Scan(&owned)
	if err != nil {
		return nil, false, err
	}
	if !owned {
		return nil, false, analysis.ErrScope
	}
	rows, err := s.pool.Query(ctx, `select command_key from ouf_mcp.analysis_proposal
		where analysis_id=$1 order by recorded_at,command_key limit $2 offset $3`, id, limit+1, offset)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	keys := make([]string, 0, limit)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, false, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if len(keys) > limit {
		return keys[:limit], true, nil
	}
	return keys, false, nil
}

var _ analysis.ProposalLinkStore = (*Store)(nil)
