package postgres

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestAnalysisBatchPredecessorReturn(t *testing.T) {
	// Canonical manifest of deployed MCP #135, the pinned image in the D-080 workflow.
	const predecessorChecksum = "7fb977dc7761545a0377bae5758a222f797a09a621116e64a262e88af9e55780"
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	checksum, err := snapshot.Checksum()
	if err != nil || checksum == predecessorChecksum || manifest.AnalysisPredecessor(checksum) != predecessorChecksum {
		t.Fatalf("candidate manifest %s does not recognize deployed MCP #135: %v", checksum, err)
	}
	t.Run("candidate-reads-predecessor", func(t *testing.T) {
		ctx, store, scope, profile, _ := analysisFixture(t, 32)
		// Canonical payload from 362ad6a86dd9004768fbdf81b323768221d91f9e.
		f, err := os.Open("testdata/analysis-batch-predecessor-manifest.json.gz")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		r, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		payload, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		var predecessor manifest.Snapshot
		if err := json.Unmarshal(payload, &predecessor); err != nil {
			t.Fatal(err)
		}
		if err := store.EnsureManifest(ctx, predecessorChecksum, predecessor.Version, "mcp-manifest-v1", payload); err != nil {
			t.Fatal(err)
		}
		start := analysis.BatchStart{ID: analysis.BatchAnalysisID(scope, profile, ""), Profile: profile}
		saveBatchFixturePreview(t, ctx, store, scope, predecessorChecksum, start)
		if _, err := store.SaveBatchStart(ctx, scope, predecessorChecksum, uuid.NewString(), analysis.Digest(profile), start); err != nil {
			t.Fatal(err)
		}
		read, err := store.ReadBatch(ctx, scope, start.ID, checksum, nil)
		if err != nil || !read.Seeded || read.Profile != profile || read.Counts.Total != 32 {
			t.Fatalf("candidate read of predecessor data: %+v, %v", read, err)
		}
	})
	t.Run("predecessor-isolates-candidate", func(t *testing.T) {
		ctx, store, scope, profile, _ := analysisFixture(t, 32)
		profile.UnitRef = "table:0"
		start := analysis.BatchStart{ID: analysis.BatchAnalysisID(scope, profile, ""), Profile: profile}
		saveBatchFixturePreview(t, ctx, store, scope, checksum, start)
		if _, err := store.SaveBatchStart(ctx, scope, checksum, uuid.NewString(), analysis.Digest(profile), start); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordBatchChatCall(ctx, scope, start.ID, "plan", 128); err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReadBatch(ctx, scope, start.ID, predecessorChecksum, nil); !errors.Is(err, analysis.ErrProfile) {
			t.Fatalf("predecessor read of candidate batch: %v", err)
		}
		read, err := store.ReadBatch(ctx, scope, start.ID, checksum, nil)
		if err != nil || read.Usage == nil || read.Usage.Plan != 1 {
			t.Fatalf("candidate usage after predecessor read: %+v, %v", read.Usage, err)
		}
	})
}

func saveBatchFixturePreview(t *testing.T, ctx context.Context, s *Store, scope analysis.Scope, checksum string, start analysis.BatchStart) {
	t.Helper()
	for offset := 0; offset < start.Profile.ColumnCount; offset += 128 {
		page := make([]analysis.BatchPreviewColumn, min(128, start.Profile.ColumnCount-offset))
		for n := range page {
			name := fmt.Sprintf("school_%d", (offset+n)%42)
			page[n] = analysis.BatchPreviewColumn{Name: name, Intent: analysis.ColumnIntent(name), BatchColumnMetadata: analysis.BatchColumnMetadata{
				DataType: "string", Examples: []json.RawMessage{},
			}}
		}
		if err := s.SaveBatchPreviewPage(ctx, scope, start.ID, checksum, start.Epoch, start.Profile, offset, page); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProfileAnalysisBatchPostgresOfferQueryPlan(t *testing.T) {
	ctx, store, scope, profile, snapshot := analysisFixture(t, 1000)
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	id := analysis.BatchAnalysisID(scope, profile, "")
	start := analysis.BatchStart{ID: id, Profile: profile}
	saveBatchFixturePreview(t, ctx, store, scope, checksum, start)
	if _, err = store.SaveBatchStart(ctx, scope, checksum, uuid.NewString(), analysis.Digest(profile), start); err != nil {
		t.Fatal(err)
	}
	checkReady := func(first int) {
		t.Helper()
		_, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_column set state=
			case when ordinal between $2::int and $2::int+9 then 'READY_FOR_DECISION' else 'PENDING' end
			where analysis_id=$1`, id, first)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.pool.Exec(ctx, `analyze ouf_mcp.analysis_batch_column,ouf_mcp.analysis_column`); err != nil {
			t.Fatal(err)
		}
		plan := explainBatchQuery(t, ctx, store, batchReadyColumnsSQL, id)
		indexes := checkBatchPlan(t, plan, 8)
		if !slices.Contains(indexes, "analysis_batch_column_offer") || !slices.Contains(indexes, "analysis_column_pkey") ||
			!slices.Contains(indexes, "analysis_reformulation_budget_pkey") {
			t.Fatalf("ordinal %d used %v", first, indexes)
		}
		t.Logf("ordinal %d: %d rows, %v, %d shared hit blocks", first, plan.Rows, indexes, plan.Hits)
		pagePlan := explainBatchQuery(t, ctx, store, batchReadyPageColumnsSQL, id, first+2, first+9)
		pageIndexes := checkBatchPlan(t, pagePlan, 8)
		if !slices.Contains(pageIndexes, "analysis_batch_column_pkey") || !slices.Contains(pageIndexes, "analysis_column_pkey") ||
			!slices.Contains(pageIndexes, "analysis_reformulation_budget_pkey") {
			t.Fatalf("page starting at ordinal %d used %v", first+2, pageIndexes)
		}
	}
	checkReady(0)
	checkReady(990)
	// Include one relevant budget and many unrelated profiles to exercise the
	// same lookup against a populated budget table.
	_, err = store.pool.Exec(ctx, `insert into ouf_mcp.analysis_reformulation_budget
		(service_principal_id,principal_id,tenant_id,asset_id,profile_id,ordinal,used)
		select $1::text,$2::text,$3::text,$4::uuid,gen_random_uuid(),0,1 from generate_series(1,3000)
		union all select $1,$2,$3,$4,$5,990,1`,
		scope.Service, scope.Principal, scope.Tenant, profile.AssetID, profile.ProfileID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `analyze ouf_mcp.analysis_reformulation_budget`); err != nil {
		t.Fatal(err)
	}
	checkReady(990)
	// The active lookup must stay bounded even with retired offers.
	_, err = store.pool.Exec(ctx, `insert into ouf_mcp.analysis_batch_offer(analysis_id,batch_id,revision,items,retired_at)
		select $1,gen_random_uuid(),n,'[{}]'::jsonb,case when n<3000 then now() end from generate_series(0,3000) as n`, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `analyze ouf_mcp.analysis_batch_offer`); err != nil {
		t.Fatal(err)
	}
	plan := explainBatchQuery(t, ctx, store, batchActiveOfferSQL, id)
	if indexes := checkBatchPlan(t, plan, 1); !slices.Contains(indexes, "analysis_batch_active_offer") {
		t.Fatalf("active offer used %v", indexes)
	}
}

type batchQueryPlan struct {
	Node     string           `json:"Node Type"`
	Index    string           `json:"Index Name"`
	Relation string           `json:"Relation Name"`
	Rows     int              `json:"Actual Rows"`
	Removed  int              `json:"Rows Removed by Filter"`
	Hits     int              `json:"Shared Hit Blocks"`
	Plans    []batchQueryPlan `json:"Plans"`
}

func explainBatchQuery(t *testing.T, ctx context.Context, store *Store, query string, args ...any) batchQueryPlan {
	t.Helper()
	// Prefer the indexes even on small fixtures. The plan assertions still
	// require the expected indexes and reject any sequential scans.
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET LOCAL enable_seqscan = off"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL enable_bitmapscan = off"); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	err = tx.QueryRow(ctx, "explain (analyze,buffers,format json) "+query, args...).Scan(&raw)
	var plans []struct{ Plan batchQueryPlan }
	if err != nil || json.Unmarshal(raw, &plans) != nil || len(plans) != 1 {
		t.Fatalf("EXPLAIN failed: %s (%v)", raw, err)
	}
	return plans[0].Plan
}

func checkBatchPlan(t *testing.T, plan batchQueryPlan, maximum int) []string {
	t.Helper()
	if plan.Rows != maximum {
		t.Fatalf("expected %d result rows, got %+v", maximum, plan)
	}
	var indexes []string
	var visit func(batchQueryPlan)
	visit = func(node batchQueryPlan) {
		if node.Node == "Seq Scan" || node.Rows+node.Removed > maximum {
			t.Fatalf("unbounded scan at %s: %+v", node.Relation, node)
		}
		if node.Index != "" {
			indexes = append(indexes, node.Index)
		}
		for _, child := range node.Plans {
			visit(child)
		}
	}
	visit(plan)
	return indexes
}
