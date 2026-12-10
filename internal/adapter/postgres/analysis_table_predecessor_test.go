package postgres

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The return workflow also compiles this probe against the pinned dt2 source.
func TestDt2PredecessorDoesNotClaimTableMandate(t *testing.T) {
	dsn := os.Getenv("MCP_DT2_RETURN_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires the isolated dt2 predecessor-return database")
	}
	ctx := t.Context()
	store, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Now()
	var active int
	err = store.Pool().QueryRow(ctx, `select count(*) from ouf_mcp.analysis_batch_mandate m
 join ouf_mcp.analysis_table_draft d using(analysis_id)
 where m.state='ACTIVE' and m.control_due<=$1`, now).Scan(&active)
	if err != nil || active != 1 {
		t.Fatal("expected one active tabular mandate due for control", active, err)
	}
	job, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString())
	if err != nil || job.AnalysisID != "" {
		t.Fatal("predecessor claimed control work", job.AnalysisID, err)
	}
}
