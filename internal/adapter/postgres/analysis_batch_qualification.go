//go:build batchload

package postgres

import (
	"context"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BatchQualificationStore attaches qualification instrumentation to the real store.
func BatchQualificationStore(ctx context.Context, cfg *pgxpool.Config) (*Store, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// BatchQualificationPageSQL returns the offer statement with its arguments and the SUMMARY statement.
func BatchQualificationPageSQL(scope analysis.Scope, start analysis.BatchStart) (offer string, offerArgs []any, summary string) {
	return batchReadyColumnsSQL, batchReadyColumnsArgs(scope, start), batchSummaryPageSQL
}
