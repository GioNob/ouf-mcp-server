//go:build batchload

package kernel

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const loadWorkflow = "../../.github/workflows/analysis-batch-load.yml"

func readLoadReviewFile(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(string(raw), "\r\n", "\n")
}

func TestBatchLoadWorkflow(t *testing.T) {
	workflow := readLoadReviewFile(t, loadWorkflow)
	job, steps, ok := strings.Cut(workflow, "\n    steps:\n")
	if !ok || strings.Contains(job, "runner.") {
		t.Fatal("the runner context is available only after job setup")
	}
	if !strings.Contains(steps, "          OUF_BATCH_LOAD_REPORT_DIR: ${{ runner.temp }}\n") {
		t.Fatal("the smoke step must put reports in the runner's temporary directory")
	}
	limits := regexp.MustCompile(`timeout (\d+)s [^\n]+-test\.timeout=(\d+)s`).FindStringSubmatch(steps)
	if len(limits) != 3 {
		t.Fatal("the smoke step requires shell and test timeouts")
	}
	shell, _ := strconv.Atoi(limits[1])
	test, _ := strconv.Atoi(limits[2])
	if test <= 0 || test >= shell || shell >= 120 {
		t.Fatalf("invalid smoke timeouts: shell=%ds, test=%ds", shell, test)
	}
}

func TestBatchLoadFixtureConfiguration(t *testing.T) {
	literal := regexp.MustCompile(`(?mi)(?:https?|postgres(?:ql)?)://|\b(?:localhost|127(?:\.\d{1,3}){3})\b|\[::1\]|\bPOSTGRES_PASSWORD\s*:|\bpassword\s*=`)
	for _, file := range []string{loadWorkflow, "../../docs/ANALYSIS_BATCH_LOAD.md", "analysis_batch_load_test.go"} {
		if literal.MatchString(readLoadReviewFile(t, file)) {
			t.Errorf("%s contains a literal endpoint or fixture password", file)
		}
	}
	if regexp.MustCompile(`(?m)^\s+ports:`).MatchString(readLoadReviewFile(t, loadWorkflow)) {
		t.Fatal("the ephemeral PostgreSQL service must remain on the private job network")
	}
}

func TestBatchLoadCheckPlan(t *testing.T) {
	const relation = "analysis_batch_column"
	const index = "analysis_batch_column_offer"
	const rows = 4
	indexScan := loadPlanNode{NodeType: "Index Scan", Relation: relation, Index: index, Rows: rows, Loops: 1}
	bitmapScan := loadPlanNode{NodeType: "Bitmap Heap Scan", Relation: relation, Rows: rows, Loops: 1,
		Children: []loadPlanNode{{NodeType: "Bitmap Index Scan", Index: index}}}
	for _, tc := range []struct {
		name    string
		plan    loadPlanNode
		wantErr bool
	}{
		{name: "index scan", plan: indexScan},
		{name: "index only scan", plan: loadPlanNode{NodeType: "Index Only Scan", Relation: relation, Index: index, Rows: rows, Loops: 1}},
		{name: "bitmap pair", plan: bitmapScan},
		{name: "wrong index", wantErr: true, plan: loadPlanNode{
			NodeType: "Index Scan", Relation: relation, Index: "analysis_batch_column_due", Rows: rows, Loops: 1}},
		{name: "bitmap without index child", wantErr: true, plan: loadPlanNode{
			NodeType: "Bitmap Heap Scan", Relation: relation, Rows: rows, Loops: 1}},
		{name: "bitmap on wrong index", wantErr: true, plan: loadPlanNode{
			NodeType: "Bitmap Heap Scan", Relation: relation, Rows: rows, Loops: 1,
			Children: []loadPlanNode{{NodeType: "Bitmap Index Scan", Index: "analysis_batch_column_due"}}}},
		{name: "bitmap exceeds page bound", wantErr: true, plan: loadPlanNode{
			NodeType: "Bitmap Heap Scan", Relation: relation, Rows: rows, Loops: 1, Filtered: 3, Rechecked: 2,
			Children: bitmapScan.Children}},
		{name: "sequential scan", wantErr: true, plan: loadPlanNode{
			NodeType: "Seq Scan", Relation: relation, Rows: rows, Loops: 1}},
		{name: "sequential scan elsewhere", wantErr: true, plan: loadPlanNode{
			NodeType: "Nested Loop", Rows: rows, Loops: 1, Children: []loadPlanNode{
				bitmapScan, {NodeType: "Seq Scan", Relation: "profile_analysis", Rows: 1, Loops: 1}}}},
		{name: "scan without index elsewhere", wantErr: true, plan: loadPlanNode{
			NodeType: "Nested Loop", Rows: rows, Loops: 1, Children: []loadPlanNode{
				indexScan, {NodeType: "Index Scan", Relation: "profile_analysis", Rows: 1, Loops: 1}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkLoadPlan(tc.plan, relation, rows, 100)
			if (err != nil) != tc.wantErr {
				t.Fatalf("checkLoadPlan error = %v, want error = %v", err, tc.wantErr)
			}
		})
	}
}

func TestBatchLoadFullWindow(t *testing.T) {
	now := time.Date(2026, 11, 28, 20, 0, 0, 0, time.UTC)
	start, end, deadline := now.Add(-time.Minute), now.Add(2*time.Hour), now.Add(time.Hour)
	validID := uuid.NewString()
	for _, tc := range []struct {
		name, start, end, cloneID string
		deadline                  time.Time
		want                      bool
	}{
		{"inside", start.Format(time.RFC3339), end.Format(time.RFC3339), validID, deadline, true},
		{"before start", deadline.Format(time.RFC3339), end.Format(time.RFC3339), validID, deadline, false},
		{"at end", start.Format(time.RFC3339), now.Format(time.RFC3339), validID, deadline, false},
		{"no window", "", "", validID, deadline, false},
		{"no timeout", start.Format(time.RFC3339), end.Format(time.RFC3339), validID, time.Time{}, false},
		{"timeout past end", start.Format(time.RFC3339), end.Format(time.RFC3339), validID, end.Add(time.Second), false},
		{"no clone ID", start.Format(time.RFC3339), end.Format(time.RFC3339), "", deadline, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newFullLoadGuard(now, tc.deadline, tc.start, tc.end, tc.cloneID)
			if (err == nil) != tc.want {
				t.Fatalf("newFullLoadGuard error = %v, want accepted = %v", err, tc.want)
			}
		})
	}
}

func TestBatchLoadFullClone(t *testing.T) {
	db, err := postgres.Open(t.Context(), isolatedSummaryTestDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	conn, err := db.Pool().Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	guard := fullLoadGuard{start: time.Now().Add(-time.Minute), end: time.Now().Add(time.Minute), cloneID: uuid.NewString()}
	check := func(want bool) {
		t.Helper()
		err := guard.verifyClone(t.Context(), conn.Conn())
		if (err == nil) != want {
			t.Fatalf("verifyClone error = %v, want accepted = %v", err, want)
		}
	}
	check(false)
	if _, err := conn.Exec(t.Context(), "comment on database "+pgx.Identifier{conn.Conn().Config().Database}.Sanitize()+
		" is 'ouf-batch-load-clone:"+guard.cloneID+"'"); err != nil {
		t.Fatal(err)
	}
	check(true)
	if _, err := conn.Exec(t.Context(), "set default_transaction_read_only = on"); err != nil {
		t.Fatal(err)
	}
	check(false)
}

func TestBatchLoadCountsOnlyProductiveWorkerSteps(t *testing.T) {
	metrics := &loadMeasurements{}
	replies := []bool{true, true, false}
	calls := 0
	if err := runLoadQueue(t.Context(), metrics, func(ctx context.Context) (bool, error) {
		if calls == len(replies) {
			return false, errors.New("called RunOnce again after the queue went idle")
		}
		worked := replies[calls]
		calls++
		sample := ctx.Value(loadSampleKey{}).(*loadSample)
		sample.rows.Add(1)
		return worked, nil
	}); err != nil {
		t.Fatal(err)
	}
	samples := metrics.summarize()
	if calls != len(replies) || samples["WORKER_RUN_ONCE"]["db_rows"].Samples != 2 ||
		samples["WORKER_IDLE"]["db_rows"].Samples != 1 {
		t.Fatalf("queue calls = %d, measurements = %+v", calls, samples)
	}
}

type idleLoadClaims struct{ analysis.BatchWorkerStore }

func (idleLoadClaims) ClaimBatchWork(ctx context.Context, _ analysis.Scope, _, _, _ string, _ time.Time, _ int) (analysis.BatchWork, error) {
	return analysis.BatchWork{}, ctx.Err()
}

func TestBatchLoadCancelsPausedWorker(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	worker := analysis.BatchWorker{Store: idleLoadClaims{}, Manifest: snapshot}
	identity := loadIdentity("batch-load-test", "paused-worker")
	id := analysis.BatchAnalysisID(analysis.IdentityScope(identity), analysis.Profile{
		AssetID: uuid.NewString(), ProfileID: uuid.NewString(),
	}, "")
	cancelPausedLoadWorker(t, worker, id, identity)
}
