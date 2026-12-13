package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func emptyStartAddress(t *testing.T) string {
	t.Helper()
	s := httptest.NewUnstartedServer(nil)
	defer s.Listener.Close()
	return s.Listener.Addr().String()
}

// Model the trusted ingress header on the isolated listener only.
type catalogTransport struct{ *http.Transport }

func (c catalogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("X-OUF-Gateway-Verified", "true")
	return c.Transport.RoundTrip(r)
}

func emptyStartCatalog(t *testing.T, ctx context.Context, addr string, want int) {
	t.Helper()
	httpClient := &http.Client{Transport: catalogTransport{&http.Transport{}}, Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()
	client := mcp.NewClient(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: "http://" + addr + "/mcp", HTTPClient: httpClient, MaxRetries: -1}, nil)
	if err != nil {
		t.Fatal("native MCP discovery failed")
	}
	defer session.Close()
	list, err := session.ListTools(ctx, nil)
	if err != nil || len(list.Tools) != want || want == 0 {
		t.Fatal("native catalog differs from manifest")
	}
}

func emptyStartFile(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "private")
	if os.WriteFile(path, []byte(data), 0400) != nil {
		t.Fatal("fixture binding failed")
	}
	return path
}

// No ambient DSN is eligible for the destructive checksum fixture. All roles,
// data and listeners belong to this temporary cluster.
func TestEmptyStartNative(t *testing.T) {
	for _, tool := range []string{"initdb", "pg_ctl", "go"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("local %s required", tool)
		}
	}
	if os.Geteuid() == 0 {
		t.Skip("initdb requires a non-root account")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	root := t.TempDir()
	binary := filepath.Join(root, "ouf-mcp")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "../../../cmd/ouf-mcp")
	build.Env = append(os.Environ(), "GOPROXY=off", "GOTOOLCHAIN=local")
	if build.Run() != nil {
		t.Fatal("offline binary build failed")
	}

	admin, migration, app := uuid.NewString(), uuid.NewString(), uuid.NewString()
	data := filepath.Join(root, "data")
	host, port, _ := net.SplitHostPort(emptyStartAddress(t))
	init := exec.CommandContext(ctx, "initdb", "-D", data, "-U", "fixture_admin", "--no-locale", "--encoding=UTF8", "--auth=scram-sha-256", "--pwfile="+emptyStartFile(t, admin+"\n"))
	if init.Run() != nil {
		t.Fatal("temporary initdb failed")
	}
	options := "-h " + host + " -p " + port + " -c unix_socket_directories="
	start := exec.CommandContext(ctx, "pg_ctl", "-D", data, "-l", filepath.Join(root, "pg.log"), "-o", options, "-w", "-t", "15", "start")
	defer func() {
		if _, err := os.Stat(filepath.Join(data, "postmaster.pid")); os.IsNotExist(err) {
			return
		}
		if exec.Command("pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "15", "stop").Run() != nil {
			t.Error("temporary PostgreSQL failed to stop")
		}
	}()
	if start.Run() != nil {
		t.Fatal("isolated PostgreSQL failed to start")
	}
	binding := func(role, password string) string {
		u := url.URL{Scheme: "postgres", Host: net.JoinHostPort(host, port), Path: "/postgres", User: url.UserPassword(role, password), RawQuery: "sslmode=disable"}
		return u.String()
	}
	db, err := pgx.Connect(ctx, binding("fixture_admin", admin))
	if err != nil {
		t.Fatal("fixture database unavailable")
	}
	defer db.Close(context.Background())
	sql := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal("fixture SQL failed")
		}
	}
	// Pre-provision the existing NOLOGIN roles. ALTER FUNCTION OWNER needs
	// membership and CREATE for the recipient on the schema created by migrate.
	sql(fmt.Sprintf(`create role fixture_migration login password '%s';
 create role fixture_app login password '%s';
 create role ouf_mcp_retention_owner nologin;
 create role ouf_mcp_operational_audit_owner nologin;
 create role ouf_mcp_maintenance_role nologin;
 create role ouf_mcp_evidence_ingress_role nologin;
 create role ouf_mcp_compensation_role nologin;
 grant create on database postgres to fixture_migration;
 grant ouf_mcp_retention_owner,ouf_mcp_operational_audit_owner to fixture_migration;
 alter default privileges for role fixture_migration grant create on schemas to ouf_mcp_retention_owner,ouf_mcp_operational_audit_owner`, migration, app))

	migrateFile := emptyStartFile(t, binding("fixture_migration", migration))
	appFile := emptyStartFile(t, binding("fixture_app", app))
	var refresh atomic.Int32
	var tamper atomic.Bool
	mock := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token":
			if r.PostFormValue("client_secret") != "canary-secret" || r.PostFormValue("client_id") != "fixture-client" {
				w.WriteHeader(401)
				return
			}
			fmt.Fprint(w, `{"access_token":"canary-bearer","expires_in":120}`)
		case "/bundle":
			if r.Header.Get("Authorization") != "Bearer canary-bearer" {
				w.WriteHeader(401)
				return
			}
			refresh.Add(1)
			body := `{"bundleId":"fixture","version":1,"publishedAt":"2026-01-01T00:00:00Z","capabilities":[],"grants":[]}`
			digest := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
			if tamper.Load() {
				digest = strings.Repeat("0", 64)
			}
			fmt.Fprintf(w, `{"bundleId":"fixture","bundleVersion":1,"activatedAt":"2026-01-01T00:00:00Z","bundle":%s,"contentHash":"%s"}`, body, digest)
		default:
			t.Error("unexpected outbound request")
			w.WriteHeader(403)
		}
	}))
	defer mock.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: mock.Certificate().Raw})
	runtimeEnv := []string{
		"SSL_CERT_FILE=" + emptyStartFile(t, string(ca)), "SSL_CERT_DIR=" + t.TempDir(),
		"MCP_OIDC_TOKEN_ENDPOINT=" + mock.URL + "/token", "MCP_OIDC_CLIENT_ID=fixture-client",
		"MCP_OIDC_CLIENT_SECRET_FILE=" + emptyStartFile(t, "canary-secret"),
		"MCP_FINGERPRINT_KEY_FILE=" + emptyStartFile(t, strings.Repeat("canary-key", 4)),
		"MCP_GATEWAY_ENDPOINT=" + mock.URL + "/call", "MCP_GATEWAY_RECOVERY_ENDPOINT=" + mock.URL + "/recover",
		"MCP_AUTHORIZATION_BUNDLE_ENDPOINT=" + mock.URL + "/bundle", "MCP_AUTHORIZATION_BUNDLE_REFRESH=100ms",
	}
	command := func(args ...string) (*exec.Cmd, *bytes.Buffer) {
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = []string{"MCP_DATABASE_URL_FILE=" + migrateFile}
		if args[0] != "migrate" {
			cmd.Env = append([]string{"MCP_DATABASE_URL_FILE=" + appFile}, runtimeEnv...)
		}
		logs := new(bytes.Buffer)
		cmd.Stdout, cmd.Stderr = logs, logs
		return cmd, logs
	}
	check := func(logs *bytes.Buffer, err error, success bool, message string) {
		t.Helper()
		for _, s := range []string{"postgres://", admin, migration, app, "canary-"} {
			if strings.Contains(logs.String(), s) {
				t.Fatal("sensitive material logged")
			}
		}
		if (err == nil) != success || !strings.Contains(logs.String(), message) || strings.Contains(logs.String(), "semantic migration") {
			t.Fatalf("unexpected command result, expected %q", message)
		}
	}
	run := func(success bool, message string, args ...string) {
		t.Helper()
		cmd, logs := command(args...)
		check(logs, cmd.Run(), success, message)
	}
	run(false, "database schema is not ready", "server", "--http", emptyStartAddress(t))
	run(false, "database schema is not ready", "maintenance-worker", "--once")
	var ok bool
	if db.QueryRow(ctx, `select to_regnamespace('ouf_mcp') is null`).Scan(&ok) != nil || !ok || refresh.Load() != 0 {
		t.Fatal("implicit bootstrap")
	}

	// Check both processes actually contend on the native key before releasing it.
	sql("select pg_advisory_lock(73012026)")
	first, a := command("migrate")
	second, b := command("migrate")
	for _, proc := range []*exec.Cmd{first, second} {
		if proc.Start() != nil {
			t.Fatal("migration launch failed")
		}
		defer func() {
			if proc.ProcessState == nil {
				_ = proc.Process.Kill()
				_ = proc.Wait()
			}
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if db.QueryRow(ctx, `select count(*) from pg_locks where locktype='advisory' and objid=73012026 and not granted`).Scan(&waiting) != nil {
			t.Fatal("cannot observe migration lock")
		}
		if waiting == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("concurrent migrators not waiting on advisory lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	sql("select pg_advisory_unlock(73012026)")
	check(a, first.Wait(), true, "database migrations applied")
	check(b, second.Wait(), true, "database migrations applied")

	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil || len(entries) == 0 {
		t.Fatal("empty embedded history")
	}
	history := func() string {
		t.Helper()
		rows, err := db.Query(ctx, "select version,checksum,applied_at from ouf_mcp.schema_migration order by version")
		if err != nil {
			t.Fatal("history unavailable")
		}
		defer rows.Close()
		var times strings.Builder
		n := 0
		for rows.Next() {
			var version int
			var digest string
			var applied time.Time
			if rows.Scan(&version, &digest, &applied) != nil || version != n+1 || n >= len(entries) {
				t.Fatal("unexpected migration sequence")
			}
			raw, err := migrationFiles.ReadFile("migrations/" + entries[n].Name())
			if err != nil || digest != fmt.Sprintf("%x", sha256.Sum256(raw)) {
				t.Fatal("migration digest mismatch")
			}
			fmt.Fprintln(&times, applied)
			n++
		}
		if rows.Err() != nil || n != len(entries) {
			t.Fatal("incomplete history")
		}
		return times.String()
	}
	before := history()
	run(true, "database migrations applied", "migrate")
	sql(`revoke create on schema ouf_mcp from ouf_mcp_retention_owner,ouf_mcp_operational_audit_owner;
 grant usage on schema ouf_mcp to fixture_app;
 grant select on all tables in schema ouf_mcp to fixture_app;
 grant insert on ouf_mcp.manifest_snapshot to fixture_app;
 grant update on ouf_mcp.tool_attempt to fixture_app;
 grant insert,delete on ouf_mcp.application_session to fixture_app`)
	runtimeDB, err := pgx.Connect(ctx, binding("fixture_app", app))
	if err != nil {
		t.Fatal("application connection failed")
	}
	defer runtimeDB.Close(context.Background())
	if runtimeDB.QueryRow(ctx, `select current_user='fixture_app' and not has_schema_privilege('ouf_mcp','create') and not has_table_privilege('ouf_mcp.schema_migration','update')`).Scan(&ok) != nil || !ok {
		t.Fatal("runtime has migration authority")
	}
	run(true, "maintenance cycle completed", "maintenance-worker", "--once")
	tamper.Store(true)
	run(false, "authorization policy bundle bootstrap failed", "server", "--http", emptyStartAddress(t))
	tamper.Store(false)
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal("manifest unavailable")
	}
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal("manifest checksum unavailable")
	}
	session := uuid.New()
	for i := range 2 {
		addr := emptyStartAddress(t)
		cmd, logs := command("server", "--http", addr)
		initial := refresh.Load()
		if cmd.Start() != nil {
			t.Fatal("server launch failed")
		}
		func() {
			defer func() {
				if cmd.Process.Signal(syscall.SIGTERM) != nil {
					t.Error("server exited unexpectedly")
				}
				check(logs, cmd.Wait(), true, "OUF MCP server listening")
			}()
			client := http.Client{Timeout: time.Second, Transport: &http.Transport{}}
			defer client.CloseIdleConnections()
			for _, path := range []string{"/health/live", "/health/ready"} {
				deadline := time.Now().Add(10 * time.Second)
				for {
					response, err := client.Get("http://" + addr + path)
					if err == nil {
						response.Body.Close()
						if response.StatusCode != http.StatusNoContent {
							t.Fatal("health probe failed")
						}
						if refresh.Load() >= initial+2 {
							break
						}
					}
					if time.Now().After(deadline) {
						t.Fatal("startup or policy refresh timed out")
					}
					time.Sleep(25 * time.Millisecond)
				}
			}
			emptyStartCatalog(t, ctx, addr, len(snapshot.ToolEligible()))
			if i == 0 {
				if _, err := runtimeDB.Exec(ctx, `insert into ouf_mcp.application_session(application_session_id,service_principal_id,principal_id,tenant_id,created_manifest_checksum,expires_at) values($1,'fixture','subject','tenant',$2,now()+interval '1 hour')`, session, checksum); err != nil {
					t.Fatal("application session write failed")
				}
			}
			if runtimeDB.QueryRow(ctx, `select count(*)=1 from ouf_mcp.application_session join ouf_mcp.manifest_snapshot on manifest_checksum=created_manifest_checksum where application_session_id=$1 and manifest_checksum=$2 and manifest_version=$3`, session, checksum, snapshot.Version).Scan(&ok) != nil || !ok {
				t.Fatal("session or manifest lost")
			}
		}()
		if history() != before {
			t.Fatal("migration history changed on restart")
		}
	}
	sql("update ouf_mcp.schema_migration set checksum=repeat('0',64) where version=1")
	run(false, "database migration failed", "migrate")
	if db.QueryRow(ctx, "select checksum=repeat('0',64) from ouf_mcp.schema_migration where version=1").Scan(&ok) != nil || !ok {
		t.Fatal("migrator rewrote altered checksum")
	}
}
