package postgres

import (
	"context"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

func (s *Store) ReadProbe(ctx context.Context) (probe.State, error) {
	var state probe.State
	var since, due, lease *time.Time
	err := s.pool.QueryRow(ctx, `select generation, failures, outage_since, not_before, lease_until from ouf_mcp.iam_probe where singleton`).Scan(&state.Version, &state.Failures, &since, &due, &lease)
	if since != nil {
		state.Since = *since
	}
	if due != nil {
		state.Due = *due
	}
	if lease != nil {
		state.Lease = *lease
	}
	return state, err
}

func (s *Store) SaveProbe(ctx context.Context, state probe.State) (bool, error) {
	result, err := s.pool.Exec(ctx, `update ouf_mcp.iam_probe set generation=$1, failures=$2, outage_since=$3, not_before=$4, lease_until=$5
 where singleton and generation=$6`,
		state.Version, state.Failures, retryTimestamp(state.Since), retryTimestamp(state.Due), retryTimestamp(state.Lease), state.Version-1)
	return result.RowsAffected() == 1, err
}
