package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestColumnMeaningWorkerHandoff(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, _, ctx := interactiveCSV(t)
	// Restore a practice that opted in at OPEN, even after a process restart.
	if err := json.Unmarshal([]byte(`{"columnMeaningRule":"D187-v1"}`), d.Start.CSV); err != nil {
		t.Fatal(err)
	}
	job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, CatalogHash: d.CatalogHash, BeforePlan: true, Lease: time.Now().Add(BatchLease),
		Columns: []TableWorkItem{{State: TableWorkState{Stage: BatchPublished}}}}
	store := new(tableWorkerFixtureStore)
	got, err := (BatchWorker{Manifest: snap}).tableWork(ctx, store, job, BatchLimits{})
	if err != nil || len(got) != 1 || !got[0].State.PublishedSearch || got[0].Disposition.ReasonCode != CSVLocalMiss || !got[0].Due.IsZero() || len(store.recorded.Columns) != 0 {
		t.Fatal("missing handoff to the column pipeline", err)
	}
}
