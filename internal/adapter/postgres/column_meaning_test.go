package postgres

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestColumnMeaningPostgresRestartAndFence(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	ctx, store, scope, sum, id, _, binding, _ := csvDraftFixture(t, false, true)
	binding.ColumnMeaningRule = "D187-v1"
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, id, binding); err != nil {
		t.Fatal(err)
	}
	head, _, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || head.Start.CSV.ColumnMeaningRule != binding.ColumnMeaningRule {
		t.Fatal("rule", err)
	}
	raw := []byte(`{"Stage":4,"Columns":{"0":{"Stage":4,"Truncated":true,"Batch":{"ID":"c0","Checked":1,"Revision":12,"Slot":129,"Result":{"intentId":"c0","state":"PROPOSALS","complete":true,"hasMore":false,"hits":[{"path":["urn:test:a","urn:test:p"]},{"path":["urn:test:b","urn:test:p"]}]}},"Fits":[{"Label":"Proposta","Search":{"Reasons":["LINK_LABEL"],"PathLabel":"a → Proposta"}}]}},"Wave":2}`)
	if err = json.Unmarshal(raw, &head.RowClass.Pipeline); err != nil {
		t.Fatal(err)
	}
	due := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Microsecond)
	head.RowClass.Pipeline.Retry.Due = due
	if err = store.SaveCSVMeanings(ctx, scope, sum, head, nil); err != nil {
		t.Fatal(err)
	}
	reopened := &Store{pool: store.pool}
	d, _, _, err := reopened.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || !d.RowClass.Pipeline.Pending() || d.RowClass.Pipeline.Wave != 2 || !d.RowClass.Pipeline.Retry.Due.Equal(due) {
		t.Fatal("checkpoint", err)
	}
	s := d.RowClass.Pipeline.Columns[0]
	if s == nil || !s.Truncated || s.Batch == nil || s.Batch.Checked != 1 || s.Batch.Revision != 12 || s.Batch.Slot != 129 || s.Batch.Result == nil || len(s.Batch.Result.Hits) != 2 || s.Batch.Result.Hits[1].Path[0] != "urn:test:b" || len(s.Fits) != 1 || s.Fits[0].Search == nil || s.Fits[0].Search.PathLabel != "a → Proposta" {
		t.Fatal("lost batch evidence")
	}
	if err = store.SaveCSVMeanings(ctx, scope, sum, head, nil); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale writer", err)
	}
}
