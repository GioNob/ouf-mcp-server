package postgres

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// databaseLine sits between the driver and PostgreSQL. It can refuse new
// connections, or lose the answer of a commit that the server has received.
type databaseLine struct {
	net.Listener
	target string
	mu     sync.Mutex
	lose   bool
	open   []net.Conn
}

func newDatabaseLine(t *testing.T, target string) *databaseLine {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	line := &databaseLine{Listener: l, target: target}
	t.Cleanup(line.stop)
	go line.serve(l)
	return line
}

func (l *databaseLine) serve(listener net.Listener) {
	for {
		client, err := listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", l.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		l.mu.Lock()
		l.open = append(l.open, client, server)
		l.mu.Unlock()
		go func() { _, _ = io.Copy(client, server) }()
		go func() {
			buf := make([]byte, 64<<10)
			for {
				n, err := client.Read(buf)
				if err != nil {
					_ = server.Close()
					return
				}
				l.mu.Lock()
				cut := l.lose && bytes.Contains(bytes.ToLower(buf[:n]), []byte("commit"))
				l.mu.Unlock()
				if cut {
					_ = client.Close() // The answer never arrives.
				}
				if _, err = server.Write(buf[:n]); err != nil || cut {
					return
				}
			}
		}()
	}
}

func (l *databaseLine) stop() {
	_ = l.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.open {
		_ = c.Close()
	}
	l.open = nil
}

func (l *databaseLine) restart(t *testing.T) {
	t.Helper()
	again, err := net.Listen("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	l.Listener = again
	go l.serve(again)
}

func requireStoreFault(t *testing.T, name string, err error, uncertain bool) {
	t.Helper()
	if found, unknown := orchestration.StoreFault(err); !found || unknown != uncertain {
		t.Errorf("%s: found=%v uncertain=%v err=%v", name, found, unknown, err)
	}
	if d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ColumnSearch, Err: err}); d.Action() != orchestration.Wait {
		t.Errorf("%s: action=%v", name, d.Action())
	}
}

// The errors come from the real driver and the real server.
func TestStoreFaultFromTheDriver(t *testing.T) {
	s, ctx, checksum := concurrencyFixture(t)
	config, err := pgconn.ParseConfig(os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	line := newDatabaseLine(t, net.JoinHostPort(config.Host, strconv.Itoa(int(config.Port))))
	host, port, _ := net.SplitHostPort(line.Addr().String())
	dsn := "postgres://" + config.User + ":" + config.Password + "@" + net.JoinHostPort(host, port) + "/" + s.Pool().Config().ConnConfig.Database + "?sslmode=disable"
	other, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	tenant := "tenant-fault-" + uuid.NewString()
	req := concurrencyRequest(checksum, tenant, "v1:hmac-sha256:"+hash64("fault"))
	if _, err = s.Reserve(ctx, req); err != nil {
		t.Fatal(err)
	}
	locked := func(run func(pgx.Tx)) {
		tx, err := s.Pool().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where tenant_id=$1 for update`, tenant); err != nil {
			t.Fatal(err)
		}
		run(tx)
	}
	locked(func(pgx.Tx) {
		tx, err := s.Pool().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err = tx.Exec(ctx, `set local lock_timeout='50ms'`); err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, `select 1 from ouf_mcp.budget_window where tenant_id=$1 for update`, tenant)
		requireStoreFault(t, "lock not available", err, false)
	})

	first, err := s.Pool().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	const touch = `update ouf_mcp.budget_window set tenant_id=tenant_id where tenant_id=$1`
	if _, err = first.Exec(ctx, `select count(*) from ouf_mcp.budget_window`); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Pool().Exec(ctx, touch, tenant); err != nil {
		t.Fatal(err)
	}
	_, err = first.Exec(ctx, touch, tenant)
	_ = first.Rollback(ctx)
	requireStoreFault(t, "serialization conflict", err, false)

	conn, err := s.Pool().Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pid := conn.Conn().PgConn().PID()
	ended := make(chan error, 1)
	go func() { _, err := conn.Exec(ctx, `select pg_sleep(30)`); ended <- err }()
	for range 100 {
		var busy bool
		if err = s.Pool().QueryRow(ctx, `select exists(select from pg_stat_activity where pid=$1 and wait_event='PgSleep')`, pid).Scan(&busy); err != nil {
			t.Fatal(err)
		}
		if busy {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err = s.Pool().Exec(ctx, `select pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	requireStoreFault(t, "shutdown", <-ended, false)
	conn.Release()

	// The commit reaches the server, its answer does not reach MCP.
	tx, err := other.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, touch, tenant); err != nil {
		t.Fatal(err)
	}
	line.mu.Lock()
	line.lose = true
	line.mu.Unlock()
	err = tx.Commit(ctx)
	requireStoreFault(t, "lost commit", err, true)
	// The same loss in an admission: the same key finds its own reservation.
	req.IdempotencyKey = uuid.NewString()
	_, err = other.Reserve(ctx, req)
	requireStoreFault(t, "lost admission", err, true)
	line.mu.Lock()
	line.lose = false
	line.mu.Unlock()
	var recorded uuid.UUID
	for range 100 { // The server ends the commit on its own.
		if err = s.Pool().QueryRow(ctx, `select attempt_id from ouf_mcp.idempotency_claim where idempotency_key=$1`, req.IdempotencyKey).Scan(&recorded); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if again, e := other.Reserve(ctx, req); err != nil || e != nil || again.AttemptID != recorded {
		t.Fatal("the lost admission was not found again", err, e, again.AttemptID, recorded)
	}

	// PostgreSQL is down, then it is back. The same command goes on.
	line.stop()
	req.IdempotencyKey = uuid.NewString()
	for range 3 {
		if _, err = other.Reserve(ctx, req); err == nil {
			t.Fatal("reserved without a database")
		}
	}
	requireStoreFault(t, "no connection", err, false)
	line.restart(t)
	if _, err = other.Reserve(ctx, req); err != nil {
		t.Fatal("the database is back", err)
	}
}

// What an unexplained refusal had closed opens again exactly once, also with
// two processes, and never after settling.
func TestCSVPostgresReopensUnexplainedRefusal(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, settled := range []bool{false, true} {
		ctx, s, scope, sum, id, _, _, _ := csvDraftFixture(t, true, false)
		prev := analysis.CSVRevision{Revision: 1, Serial: 5, State: "HELD", StoppedAt: analysis.CSVUncertain, Reasons: []string{analysis.ErrConflict.Error()}, Delivery: analysis.DeliveryUncertain, ServiceWait: settled,
			Reading: &analysis.CSVReading{Grain: "Riga"}, DraftRevision: 2, OwnerVersion: 3, Dispatches: 1, CommandKey: uuid.NewString(), Started: time.Now().UTC().Truncate(time.Microsecond)}
		if _, err := s.pool.Exec(ctx, `insert into ouf_mcp.csv_row_revision(analysis_id,revision,command_key,checkpoint) values($1,1,$2,$3)`, id, prev.CommandKey, prev); err != nil {
			t.Fatal(err)
		}
		d, _, head, err := s.CSVSnapshot(ctx, scope, id, sum)
		if err != nil || head == nil || head.ServiceWait != settled {
			t.Fatal("checkpoint", err)
		}
		next := *head
		next.State, next.StoppedAt, next.Reasons, next.ServiceWait = analysis.CSVUncertain, "", nil, true
		next.Serial++
		altered := next
		altered.Dispatches = 0
		if err = s.SaveCSV(ctx, scope, sum, d, head, altered); !errors.Is(err, analysis.ErrConflict) {
			t.Fatal("another change passed with the reopening", err)
		}
		start, results := make(chan struct{}), make(chan error, 2)
		for range 2 {
			go func() { <-start; results <- s.SaveCSV(ctx, scope, sum, d, head, next) }()
		}
		close(start)
		won := 0
		for range 2 {
			if err := <-results; err == nil {
				won++
			} else if !errors.Is(err, analysis.ErrConflict) {
				t.Fatal(err)
			}
		}
		if want := map[bool]int{false: 1, true: 0}[settled]; won != want {
			t.Fatal("reopened", won, "times, settled", settled)
		}
		if _, _, head, err = s.CSVSnapshot(ctx, scope, id, sum); err != nil || !settled && (head.State != analysis.CSVUncertain || !head.ServiceWait || head.CommandKey != prev.CommandKey) || settled && head.State != "HELD" {
			t.Fatal("restart", err, head.State)
		}
	}
}
