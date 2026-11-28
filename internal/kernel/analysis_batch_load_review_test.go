//go:build batchload

package kernel

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
		{"no time for disconnect", start.Format(time.RFC3339), end.Format(time.RFC3339), validID, now.Add(fullLoadDisconnectGrace), false},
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
	guard := fullLoadGuard{start: time.Now().Add(-time.Minute), cutoff: time.Now().Add(time.Minute), cloneID: uuid.NewString()}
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

func TestBatchLoadFullClosesSocketAtCutoff(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		t.Fatal("parse pool fixture configuration")
	}
	client, server := net.Pipe()
	defer server.Close()
	defer client.Close()
	cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) { return client, nil }
	guard := fullLoadGuard{cutoff: time.Now().Add(300 * time.Millisecond)}
	guard.configurePool(cfg)
	conn, err := cfg.ConnConfig.DialFunc(t.Context(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := server.SetReadDeadline(guard.cutoff.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("socket read after cutoff = %v, want EOF", err)
	}
	if _, err := cfg.ConnConfig.DialFunc(t.Context(), "", ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dial after cutoff = %v, want deadline exceeded", err)
	}
	ctx := cfg.ConnConfig.Tracer.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: "commit"})
	if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		t.Fatalf("commit after cutoff = %v, want deadline exceeded", context.Cause(ctx))
	}
}

func TestBatchLoadFullStopsRunningMigration(t *testing.T) {
	testBatchLoadRunningMigration(t, false)
}

func TestBatchLoadFullStopsMigrationDuringNetworkPartition(t *testing.T) {
	testBatchLoadRunningMigration(t, true)
}

type partitionedLoadConn struct {
	net.Conn
	partitioned *atomic.Bool
	closed      chan struct{}
	closeOnce   sync.Once
}

func (c *partitionedLoadConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.partitioned.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return n, err
}

func (c *partitionedLoadConn) Write(p []byte) (int, error) {
	if c.partitioned.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (c *partitionedLoadConn) Close() error {
	if !c.partitioned.Load() {
		return c.Conn.Close()
	}
	// Simulate a lost FIN while allowing the local pgx client to shut down.
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.SetReadDeadline(time.Now())
}

func testBatchLoadRunningMigration(t *testing.T, simulatePartition bool) {
	t.Helper()
	dsn := isolatedSummaryTestDSN(t)
	observer, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to isolated migration fixture")
	}
	defer observer.Close(context.Background())
	cloneID := uuid.NewString()
	if _, err = observer.Exec(t.Context(), "comment on database "+pgx.Identifier{observer.Config().Database}.Sanitize()+
		" is 'ouf-batch-load-clone:"+cloneID+"'"); err != nil {
		t.Fatal(err)
	}
	if _, err = observer.Exec(t.Context(), `create schema ouf_mcp;
		create table ouf_mcp.manifest_snapshot (manifest_checksum char(64) primary key)`); err != nil {
		t.Fatal(err)
	}
	lock, err := observer.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(context.Background())
	if _, err = lock.Exec(t.Context(), "lock table ouf_mcp.manifest_snapshot in access exclusive mode"); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("parse isolated migration fixture configuration")
	}
	cfg.MaxConns = 1
	var partitioned atomic.Bool
	if simulatePartition {
		dial := cfg.ConnConfig.DialFunc
		cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			t.Cleanup(func() { _ = conn.Close() })
			return &partitionedLoadConn{Conn: conn, partitioned: &partitioned, closed: make(chan struct{})}, nil
		}
	}
	now := time.Now()
	deadline := now.Add(4 * time.Second)
	guard, err := newFullLoadGuard(now, deadline, now.Add(-time.Minute).Format(time.RFC3339), deadline.Format(time.RFC3339Nano), cloneID)
	if err != nil {
		t.Fatal(err)
	}
	guard.configurePool(cfg)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pid := conn.Conn().PgConn().PID()
	conn.Release()
	migrationCtx, cancelMigration := context.WithCancel(t.Context())
	defer cancelMigration()
	migrated := make(chan error, 1)
	go func() { migrated <- postgres.Migrate(migrationCtx, pool) }()

	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	waitFor := func(ctx context.Context, query, description string) {
		t.Helper()
		poll := time.NewTicker(10 * time.Millisecond)
		defer poll.Stop()
		for {
			var ready bool
			if err := lock.QueryRow(ctx, query, pid).Scan(&ready); err != nil {
				t.Fatalf("%s: %v", description, err)
			}
			if ready {
				return
			}
			select {
			case <-poll.C:
			case <-ctx.Done():
				t.Fatal(description)
			}
		}
	}
	waitFor(ctx, `select exists (select 1 from pg_locks where pid=$1 and not granted
		and relation='ouf_mcp.manifest_snapshot'::regclass)`, "migration never reached the blocked DDL")
	lockCtx := ctx
	if simulatePartition {
		partitioned.Store(true)
		var cancelLockCheck context.CancelFunc
		lockCtx, cancelLockCheck = context.WithDeadline(ctx, guard.cutoff)
		defer cancelLockCheck()
	}
	waitFor(lockCtx, `select not exists (select 1 from pg_locks where pid=$1)`, "PostgreSQL retained migration locks at the deadline")
	select {
	case err := <-migrated:
		if err == nil {
			t.Fatal("the interrupted migration reported success")
		}
	case <-ctx.Done():
		t.Fatal("migration did not return by the deadline")
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var applied bool
	if err := observer.QueryRow(ctx, `select exists (select 1 from ouf_mcp.schema_migration)`).Scan(&applied); err != nil || applied {
		t.Fatalf("interrupted migration recorded changes: applied=%v, err=%v", applied, err)
	}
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
