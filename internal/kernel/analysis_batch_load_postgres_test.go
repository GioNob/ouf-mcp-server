//go:build batchload

package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const fullLoadDisconnectGrace = time.Second

type fullLoadGuard struct {
	start, cutoff time.Time
	cloneID       string
}

func newFullLoadGuard(now, deadline time.Time, start, end, cloneID string) (fullLoadGuard, error) {
	from, startErr := time.Parse(time.RFC3339, start)
	until, endErr := time.Parse(time.RFC3339, end)
	if startErr != nil || endErr != nil || !from.Before(until) {
		return fullLoadGuard{}, errors.New("full qualification requires an ordered RFC3339 window")
	}
	if now.Before(from) || !now.Before(until) {
		return fullLoadGuard{}, errors.New("full qualification is outside its approved window")
	}
	cutoff := deadline.Add(-fullLoadDisconnectGrace)
	if !cutoff.After(now) || deadline.After(until) {
		return fullLoadGuard{}, errors.New("full qualification requires a test timeout within its approved window with time for PostgreSQL to detect disconnection")
	}
	token, err := uuid.Parse(cloneID)
	if err != nil || token == uuid.Nil || token.String() != cloneID {
		return fullLoadGuard{}, errors.New("full qualification requires a canonical OUF_BATCH_LOAD_CLONE_ID UUID")
	}
	return fullLoadGuard{start: from, cutoff: cutoff, cloneID: cloneID}, nil
}

func (g fullLoadGuard) configurePool(cfg *pgxpool.Config) {
	// PostgreSQL checks for a closed socket even while a migration is running.
	const checkInterval = "100ms"
	cfg.ConnConfig.RuntimeParams["client_connection_check_interval"] = checkInterval
	cfg.ConnConfig.Tracer = fullLoadTracer{guard: g}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if err := g.verifyClone(ctx, conn); err != nil {
			return err
		}
		var interval string
		if err := conn.QueryRow(ctx, "show client_connection_check_interval").Scan(&interval); err != nil || interval != checkInterval {
			return errors.New("full qualification requires PostgreSQL client disconnection checks")
		}
		return nil
	}
	dial := cfg.ConnConfig.DialFunc
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithDeadline(ctx, g.cutoff)
		defer cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		// Close the underlying socket before the Go test timeout, even when pgx
		// is blocked awaiting a result or using a context without cancellation.
		timer := time.AfterFunc(time.Until(g.cutoff), func() { _ = conn.Close() })
		return &fullLoadConn{Conn: conn, timer: timer}, nil
	}
}

type fullLoadTracer struct {
	loadTracer
	guard fullLoadGuard
}

func (tr fullLoadTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if err := tr.guard.beforeQuery(ctx, conn); err != nil {
		// pgx checks the returned context before sending the query, including COMMIT.
		blocked, cancel := context.WithCancelCause(ctx)
		cancel(err)
		return blocked
	}
	return tr.loadTracer.TraceQueryStart(ctx, conn, data)
}

func (g fullLoadGuard) beforeQuery(ctx context.Context, conn *pgx.Conn) error {
	now := time.Now()
	// Leave room for the setup round trip, then bound both the time waiting for the
	// next command to arrive and its execution if the network stops carrying traffic.
	ms := min((g.cutoff.Sub(now) / 3).Milliseconds(), math.MaxInt32)
	if now.Before(g.start) || ms < 1 {
		return context.DeadlineExceeded
	}
	if conn.PgConn().TxStatus() == 'E' {
		// PostgreSQL rejects work in an aborted transaction. Let its rollback run
		// under the timeout already installed for the transaction.
		return ctx.Err()
	}
	setupCtx, cancel := context.WithDeadline(ctx, g.cutoff)
	defer cancel()
	// The transaction limit also bounds migrations sent as multi-statement SQL.
	_, err := conn.PgConn().Exec(setupCtx, fmt.Sprintf(`set statement_timeout = %[1]d;
		set idle_session_timeout = %[1]d;
		set idle_in_transaction_session_timeout = %[1]d;
		set transaction_timeout = %[1]d`, ms)).ReadAll()
	if err != nil {
		return err
	}
	if time.Until(g.cutoff) < 2*time.Duration(ms)*time.Millisecond {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

type fullLoadConn struct {
	net.Conn
	timer *time.Timer
}

func (conn *fullLoadConn) Close() error {
	conn.timer.Stop()
	return conn.Conn.Close()
}

func (g fullLoadGuard) verifyClone(ctx context.Context, conn *pgx.Conn) error {
	if now := time.Now(); now.Before(g.start) || !now.Before(g.cutoff) {
		return errors.New("full qualification is outside its approved window")
	}
	ctx, cancel := context.WithDeadline(ctx, g.cutoff)
	defer cancel()
	var valid bool
	err := conn.QueryRow(ctx, `select coalesce(shobj_description(oid, 'pg_database') = $1, false)
		and not pg_is_in_recovery() and current_setting('transaction_read_only') = 'off'
		from pg_database where datname = current_database()`, "ouf-batch-load-clone:"+g.cloneID).Scan(&valid)
	if err != nil || !valid {
		return errors.New("full qualification requires a writable database with the matching clone marker")
	}
	return nil
}

type loadQueueSample struct {
	Phase   string          `json:"phase"`
	At      time.Time       `json:"at"`
	Pending int64           `json:"pending_columns"`
	Running int64           `json:"running_columns"`
	Due     int64           `json:"due_columns"`
	AgeMS   loadPercentiles `json:"queued_analysis_age_ms"`
}

func readLoadQueue(ctx context.Context, store *postgres.Store, tenant, phase string, now time.Time) (loadQueueSample, error) {
	q := loadQueueSample{Phase: phase, At: now}
	rows, err := store.Pool().Query(ctx, `select count(*) filter(where b.state='PENDING'),
		count(*) filter(where b.state='RUNNING'),count(*) filter(where b.state='PENDING' and b.due_at<=$2),
		greatest(0,extract(epoch from ($2::timestamptz-p.created_at))*1000)::bigint
		from ouf_mcp.profile_analysis p join ouf_mcp.analysis_batch_column b using(analysis_id)
		where p.tenant_id=$1 and b.state in ('PENDING','RUNNING') group by p.analysis_id,p.created_at`, tenant, now)
	if err != nil {
		return q, err
	}
	defer rows.Close()
	var ages []int64
	for rows.Next() {
		var pending, running, eligible, age int64
		if err := rows.Scan(&pending, &running, &eligible, &age); err != nil {
			return q, err
		}
		q.Pending += pending
		q.Running += running
		q.Due += eligible
		ages = append(ages, age)
	}
	q.AgeMS = loadQuantiles(ages)
	return q, rows.Err()
}

type loadPlanNode struct {
	NodeType  string         `json:"Node Type"`
	Relation  string         `json:"Relation Name"`
	Index     string         `json:"Index Name"`
	Rows      float64        `json:"Actual Rows"`
	Loops     float64        `json:"Actual Loops"`
	Filtered  float64        `json:"Rows Removed by Filter"`
	Rechecked float64        `json:"Rows Removed by Index Recheck"`
	Children  []loadPlanNode `json:"Plans"`
}

func checkLoadPlan(root loadPlanNode, relation string, want, width int) error {
	if int(root.Rows) != want || root.Loops != 1 {
		return fmt.Errorf("returned %.0f rows in %.0f loops, want %d rows", root.Rows, root.Loops, want)
	}
	expectedIndexes := map[string]string{
		"analysis_batch_column":   "analysis_batch_column_offer",
		"analysis_column":         "analysis_column_pkey",
		"analysis_column_version": "analysis_column_version_pkey",
	}
	found := false
	var visit func(loadPlanNode) error
	visit = func(node loadPlanNode) error {
		if node.Relation != "" || node.NodeType == "Seq Scan" {
			var index string
			switch node.NodeType {
			case "Index Scan", "Index Only Scan":
				index = node.Index
			case "Bitmap Heap Scan":
				if len(node.Children) == 1 && node.Children[0].NodeType == "Bitmap Index Scan" {
					index = node.Children[0].Index
				}
			}
			expectedIndex := expectedIndexes[node.Relation]
			pageAccess := node.Relation == relation || node.Relation == "analysis_column"
			visited := int(math.Ceil((node.Rows + node.Filtered + node.Rechecked) * node.Loops))
			if index == "" || (expectedIndex != "" && index != expectedIndex) ||
				(pageAccess && (visited > loadPageWidth || visited >= width)) {
				return fmt.Errorf("unbounded page access to %s: %s (%s), %d rows", node.Relation, node.NodeType, index, visited)
			}
			found = found || node.Relation == relation
		}
		for _, child := range node.Children {
			if err := visit(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(root); err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("missing indexed access to %s", relation)
	}
	return nil
}

type loadPlanPage struct {
	name, id string
	scope    analysis.Scope
	first    int
}

func loadExplainPages(t *testing.T, store *postgres.Store, report *loadReport, checksum string, first, last loadPlanPage, width int) {
	t.Helper()
	ctx := t.Context()
	if _, err := store.Pool().Exec(ctx, `analyze ouf_mcp.analysis_batch_column,ouf_mcp.analysis_column,
		ouf_mcp.analysis_column_version,ouf_mcp.profile_analysis,ouf_mcp.analysis_counts`); err != nil {
		t.Fatal(err)
	}
	for _, page := range []loadPlanPage{first, last} {
		start, err := store.ReadBatchStart(ctx, page.scope, page.id, checksum)
		if err != nil {
			t.Fatal(err)
		}
		offerSQL, offerArgs, summarySQL := postgres.BatchQualificationPageSQL(page.scope, start)
		var seq int64
		if err := store.Pool().QueryRow(ctx, `select max(seq) from ouf_mcp.analysis_counts where analysis_id=$1`, page.id).Scan(&seq); err != nil {
			t.Fatal(err)
		}
		want := min(loadPageWidth, width-page.first)
		for _, statement := range []struct {
			kind, relation, sql string
			args                []any
		}{
			{"offer", "analysis_batch_column", offerSQL, offerArgs},
			{"summary", "analysis_column_version", summarySQL, []any{page.id, page.first - 1, width, loadPageWidth, seq}},
		} {
			var raw []byte
			name := statement.kind + "_" + page.name
			if err := store.Pool().QueryRow(ctx, "explain (analyze, buffers, format json) "+statement.sql, statement.args...).Scan(&raw); err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			report.Plans[name] = raw
			var data []struct{ Plan loadPlanNode }
			if err := json.Unmarshal(raw, &data); err != nil || len(data) != 1 {
				t.Errorf("%s: invalid EXPLAIN JSON: %v", name, err)
				continue
			}
			if err := checkLoadPlan(data[0].Plan, statement.relation, want, width); err != nil {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
}
