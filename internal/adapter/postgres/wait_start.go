package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// FirstWaitStart never moves an established clock. In a race the second
// statement gets a fresh snapshot after the winning insert commits.
func (s *Store) FirstWaitStart(ctx context.Context, id [32]byte, now time.Time) (time.Time, error) {
	var first time.Time
	err := s.pool.QueryRow(ctx, `insert into ouf_mcp.wait_start(operation_digest,first_seen)
 values ($1,$2) on conflict do nothing returning first_seen`, id[:], now).Scan(&first)
	if errors.Is(err, pgx.ErrNoRows) {
		err = s.pool.QueryRow(ctx, `select first_seen from ouf_mcp.wait_start where operation_digest=$1`, id[:]).Scan(&first)
	}
	return first, err
}
