package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	httpadapter "github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/kernel"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func fixtureFile(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "binding")
	if err := os.WriteFile(path, []byte(value), 0400); err != nil {
		t.Fatal("cannot create fixture")
	}
	return path
}

func unsetBinding(t *testing.T, name string) {
	t.Helper()
	t.Setenv(name, "")
	if err := os.Unsetenv(name); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyStartBindings(t *testing.T) {
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); strings.HasPrefix(name, "PG") {
			unsetBinding(t, name)
		}
	}
	for _, name := range []string{"MCP_DATABASE_URL", "MCP_DATABASE_URL_FILE", "MCP_WORKLOAD_TOKEN", "MCP_FINGERPRINT_KEY", "MCP_OIDC_CLIENT_SECRET"} {
		unsetBinding(t, name)
	}
	reject := func() {
		t.Helper()
		if dsn, _, err := databaseConfig(); err == nil || dsn != "" || strings.Contains(err.Error(), "canary") {
			t.Fatal("unsafe database binding")
		}
	}
	reject()
	const legacy = "postgres://canary.invalid/fixture"
	t.Setenv("MCP_DATABASE_URL", legacy)
	t.Setenv("PGUSER", "canary")
	if got, file, err := databaseConfig(); err != nil || file || got != legacy {
		t.Fatal("legacy DSN rejected")
	}
	unsetBinding(t, "PGUSER")
	const base = "postgres://role:canary%40value@db.invalid:5432/fixture"
	const trust = "?sslmode=verify-full&sslrootcert=system"
	const raw = base + trust
	path := fixtureFile(t, raw+"\r\n")
	t.Setenv("MCP_DATABASE_URL_FILE", path)
	reject()
	t.Setenv("MCP_DATABASE_URL", "")
	reject()
	unsetBinding(t, "MCP_DATABASE_URL")
	t.Run("self-contained", func(t *testing.T) {
		got, file, err := databaseConfig()
		if err != nil || !file {
			t.Fatal("file DSN rejected")
		}
		u, err := url.Parse(got)
		if err != nil {
			t.Fatal("invalid installer URL")
		}
		for _, k := range []string{"passfile", "sslcert", "sslkey"} {
			if !u.Query().Has(k) || u.Query().Get(k) != "" {
				t.Fatal("implicit local credential source", k)
			}
		}
		cfg, err := pgxpool.ParseConfig(got)
		if err != nil || cfg.ConnConfig.Host != "db.invalid" || cfg.ConnConfig.Port != 5432 ||
			cfg.ConnConfig.Database != "fixture" || cfg.ConnConfig.User != "role" || cfg.ConnConfig.Password != "canary@value" ||
			cfg.ConnConfig.TLSConfig == nil || cfg.ConnConfig.TLSConfig.InsecureSkipVerify ||
			cfg.ConnConfig.TLSConfig.ServerName != "db.invalid" || len(cfg.ConnConfig.Fallbacks) != 0 {
			t.Fatal("unexpected effective connection settings")
		}
	})
	t.Run("isolated-loopback", func(t *testing.T) {
		s := httptest.NewUnstartedServer(nil)
		defer s.Listener.Close()
		u := url.URL{Scheme: "postgresql", Host: s.Listener.Addr().String(), Path: "/fixture",
			User: url.UserPassword("role", "canary"), RawQuery: "sslmode=disable"}
		t.Setenv("MCP_DATABASE_URL_FILE", fixtureFile(t, u.String()))
		got, file, err := databaseConfig()
		if err != nil || !file {
			t.Fatal("local fixture rejected")
		}
		cfg, err := pgxpool.ParseConfig(got)
		if err != nil || cfg.ConnConfig.TLSConfig != nil || cfg.ConnConfig.Host != u.Hostname() ||
			fmt.Sprint(cfg.ConnConfig.Port) != u.Port() || len(cfg.ConnConfig.Fallbacks) != 0 {
			t.Fatal("local fixture destination changed")
		}
	})
	for i, bad := range []string{
		legacy, base, base + "?sslmode=prefer", base + "?sslmode=disable", base + "?sslmode=verify-full",
		"postgres://role:canary@:5432/fixture" + trust, "postgres://role:canary@db.invalid/fixture" + trust,
		"postgres://role:canary@db.invalid:0/fixture" + trust, "postgres://role:canary@db.invalid:5432/" + trust,
		"postgres://:canary@db.invalid:5432/fixture" + trust, "postgres://role@db.invalid:5432/fixture" + trust,
		"postgres://role:@db.invalid:5432/fixture" + trust, "postgres://role:canary@db.invalid,other.invalid:5432/fixture" + trust,
		raw + "&host=other.invalid", raw + "&service=other", raw + "&passfile=other", raw + "&sslmode=disable", raw + "#fragment",
	} {
		t.Run(fmt.Sprintf("incomplete-or-ambiguous-%d", i), func(t *testing.T) {
			t.Setenv("MCP_DATABASE_URL_FILE", fixtureFile(t, bad))
			if got, _, err := databaseConfig(); err == nil || got != "" || strings.Contains(err.Error(), "canary") {
				t.Fatal("invalid file DSN accepted or disclosed")
			}
		})
	}
	for _, name := range []string{"MCP_WORKLOAD_TOKEN", "MCP_OIDC_CLIENT_SECRET", "MCP_FINGERPRINT_KEY", "PGPASSWORD",
		"PGUSER", "PGHOST", "PGPORT", "PGDATABASE", "PGPASSFILE", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS",
		"PGSSLMODE", "PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY", "PGSSLNEGOTIATION", "PGTARGETSESSIONATTRS"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "canary")
			if got, _, err := databaseConfig(); err == nil || got != "" || strings.Contains(err.Error(), "canary") {
				t.Fatal("competing setting accepted or disclosed")
			}
		})
	}
	for _, bad := range []string{"", fixtureFile(t, " \t\n"), path + ".missing", t.TempDir()} {
		t.Setenv("MCP_DATABASE_URL_FILE", bad)
		reject()
	}
}

func TestEmptyStartInstaller(t *testing.T) {
	key := strings.Repeat("canary-", 5)
	t.Setenv("MCP_FINGERPRINT_KEY_FILE", fixtureFile(t, key+"\n"))
	t.Setenv("MCP_OIDC_CLIENT_SECRET_FILE", fixtureFile(t, "canary"))
	t.Setenv("MCP_OIDC_CLIENT_ID", "fixture-client")
	t.Setenv("MCP_OIDC_TOKEN_ENDPOINT", "https://identity.invalid/realm/token")
	t.Setenv("MCP_GATEWAY_ENDPOINT", "https://edge.invalid/call")
	t.Setenv("MCP_GATEWAY_RECOVERY_ENDPOINT", "https://recovery.invalid/outcomes")
	t.Setenv("MCP_AUTHORIZATION_BUNDLE_ENDPOINT", "https://policy.invalid/active")
	const listen = "listener.invalid:9443"
	for range 2 {
		if got, err := fingerprintKey(); err != nil || string(got) != key {
			t.Fatal("unstable fingerprint binding")
		}
	}
	if validateInstallRuntime("server", listen) != nil || validateInstallRuntime("maintenance-worker", "") != nil {
		t.Fatal("complete profile rejected")
	}
	for _, addr := range []string{"", ":8080", "host:0", "host:65536", "host"} {
		if validateInstallRuntime("server", addr) == nil {
			t.Fatal("implicit or invalid listener accepted")
		}
	}
	for _, name := range []string{"MCP_OIDC_TOKEN_ENDPOINT", "MCP_OIDC_CLIENT_ID", "MCP_OIDC_CLIENT_SECRET_FILE", "MCP_FINGERPRINT_KEY_FILE", "MCP_GATEWAY_ENDPOINT", "MCP_AUTHORIZATION_BUNDLE_ENDPOINT", "MCP_GATEWAY_RECOVERY_ENDPOINT"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "")
			if name != "MCP_GATEWAY_RECOVERY_ENDPOINT" && validateInstallRuntime("server", listen) == nil {
				t.Fatal("incomplete server accepted")
			}
			if (name == "MCP_GATEWAY_RECOVERY_ENDPOINT" || strings.HasPrefix(name, "MCP_OIDC_")) && validateInstallRuntime("maintenance-worker", "") == nil {
				t.Fatal("incomplete worker accepted")
			}
		})
	}
	for _, bad := range []string{"https://gateway/call", "http://gateway.invalid", "https://canary@edge.invalid", "https://edge.invalid/?canary", "https://edge.invalid:65536"} {
		if installEndpoint(bad) {
			t.Fatal("invalid endpoint accepted")
		}
	}
	for _, bad := range []string{fixtureFile(t, " "), filepath.Join(t.TempDir(), "missing")} {
		t.Setenv("MCP_OIDC_CLIENT_SECRET_FILE", bad)
		t.Setenv("MCP_FINGERPRINT_KEY_FILE", bad)
		if validateInstallRuntime("maintenance-worker", "") == nil {
			t.Fatal("invalid client secret accepted")
		}
		if _, err := fingerprintKey(); err == nil {
			t.Fatal("invalid fingerprint accepted")
		}
	}
}

func TestEmptyStartManifest(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil || len(snapshot.ToolEligible()) == 0 {
		t.Fatal("empty or invalid catalog")
	}
	snapshot.Capabilities[0].GatewayBindingRef = ""
	if snapshot.Validate() == nil {
		t.Fatal("incomplete manifest accepted")
	}
}

// Exercise the same entry point and process exits without disclosing driver errors.
func TestEmptyStartRedaction(t *testing.T) {
	if os.Getenv("EMPTY_START_BAD_DSN") == "1" {
		os.Args = []string{"ouf-mcp", "migrate"}
		main()
		return
	}
	// A malformed CA exercises the driver error path without opening a socket.
	for _, tc := range []struct{ dsn, message string }{
		{"postgres://canary:%zz@fixture.invalid/db", "invalid MCP_DATABASE_URL_FILE connection settings"},
		{"postgres://role:canary@fixture.invalid:5432/db?sslmode=verify-full&sslrootcert=" + url.QueryEscape(fixtureFile(t, "canary")), "database connection failed"},
	} {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEmptyStartRedaction$")
		cmd.Env = []string{"EMPTY_START_BAD_DSN=1", "MCP_DATABASE_URL_FILE=" + fixtureFile(t, tc.dsn)}
		output, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(output), tc.message) || strings.Contains(string(output), "canary") || strings.Contains(string(output), "postgres://") {
			t.Fatal("database error not safely reported")
		}
	}
}

type fixtureAdmission struct{}

func (fixtureAdmission) Reserve(_ context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	return orchestration.AdmissionDecision{AttemptID: in.AttemptID}, nil
}
func (fixtureAdmission) Dispatch(context.Context, uuid.UUID, string, time.Duration, int64) error {
	return nil
}
func (fixtureAdmission) Reconcile(context.Context, uuid.UUID, orchestration.Cost, orchestration.AttemptOutcome) error {
	return nil
}

func TestEmptyStartHTTPS(t *testing.T) {
	// Isolate the fixture trust store, including on platforms with native TLS roots.
	if os.Getenv("EMPTY_START_TLS") != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEmptyStartHTTPS$", "-test.timeout=30s")
		tmp := t.TempDir()
		cmd.Env = []string{"EMPTY_START_TLS=1", "GODEBUG=x509usefallbackroots=1", "TMPDIR=" + tmp, "TEMP=" + tmp}
		output, err := cmd.CombinedOutput()
		if strings.Contains(string(output), "canary") {
			t.Fatal("sensitive fixture in output")
		}
		if err != nil {
			t.Fatalf("HTTPS fixture failed: %s", output)
		}
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var calls, issued atomic.Int32
	var revision atomic.Int32
	var corrupt atomic.Bool
	service := func(route string, h http.HandlerFunc) *httptest.Server {
		mux := http.NewServeMux()
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/realm/token" && r.Header.Get("Authorization") != "Bearer canary-access" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			h(w, r)
		})
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if route == "POST /call" {
				calls.Add(1)
			}
			mux.ServeHTTP(w, r)
		}))
		s.Config.ErrorLog = log.New(io.Discard, "", 0)
		s.StartTLS()
		t.Cleanup(s.Close)
		return s
	}
	oidc := service("POST /realm/token", func(w http.ResponseWriter, r *http.Request) {
		if r.PostFormValue("client_id") != "fixture-client" || r.PostFormValue("client_secret") != "canary-secret" || r.PostFormValue("grant_type") != "client_credentials" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		issued.Add(1)
		io.WriteString(w, `{"access_token":"canary-access","expires_in":120,"token_type":"Bearer"}`)
	})
	gateway := service("POST /call", func(w http.ResponseWriter, r *http.Request) {
		var in orchestration.GatewayRequest
		if json.NewDecoder(r.Body).Decode(&in) != nil || in.CapabilityID != "ouf.system.status" || in.AuthorizationDecisionRef != "fixture:1:ouf.system.status" || r.Header.Get("X-OUF-Delegation") != "canary-proof" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		io.WriteString(w, `{"module":"MCP","status":"HEALTHY","partial":false,"actionRequired":false,"visibilityClass":"PUBLIC_OPERATIONAL","redacted":true}`)
	})
	recoveryServer := service("POST /outcomes", func(w http.ResponseWriter, r *http.Request) {
		var q recovery.OwnerQuery
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.BackendRequestID != "request" || r.Header.Get("X-Correlation-ID") != "correlation" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		json.NewEncoder(w).Encode(recovery.OwnerEvidence{BackendRequestID: q.BackendRequestID, Outcome: "SUCCEEDED"})
	})
	revision.Store(1)
	now := time.Now().UTC().Add(-time.Minute)
	policy := service("GET /active", func(w http.ResponseWriter, r *http.Request) {
		version := int64(revision.Load())
		bundle := authorization.PolicyBundle{BundleID: "fixture", Version: version, PublishedAt: now,
			Capabilities: []authorization.CapabilityDescriptor{{CapabilityID: "ouf.system.status", Operation: "READ", RequiredScope: "operations.status.read", AllowedActors: []string{"HUMAN"}}}}
		if version == 1 {
			bundle.Grants = []authorization.Grant{{GrantID: "status", CapabilityID: "ouf.system.status", TenantID: "tenant", SubjectID: "subject", ValidFrom: now, ValidUntil: now.Add(time.Hour), Constraints: &authorization.GrantConstraints{Effect: "ALLOW", ResourceType: "capability", AllowedDetailLevels: []string{"PUBLIC_OPERATIONAL"}}}}
		}
		body, _ := json.Marshal(bundle)
		digest := fmt.Sprintf("%x", sha256.Sum256(body))
		if corrupt.Load() {
			digest = strings.Repeat("0", 64)
		}
		json.NewEncoder(w).Encode(authorization.ActivePolicyBundle{BundleID: "fixture", BundleVersion: version, ActivatedAt: now.Add(time.Duration(version) * time.Second), ContentHash: digest, Bundle: bundle})
	})
	roots := x509.NewCertPool()
	for _, s := range []*httptest.Server{oidc, gateway, recoveryServer, policy} {
		roots.AddCert(s.Certificate())
	}
	x509.SetFallbackRoots(roots)
	t.Setenv("MCP_OIDC_TOKEN_ENDPOINT", oidc.URL+"/realm/token")
	t.Setenv("MCP_OIDC_CLIENT_ID", "fixture-client")
	t.Setenv("MCP_OIDC_CLIENT_SECRET_FILE", fixtureFile(t, "canary-secret"))
	// Use a DNS SAN from the fixture certificate. Only the socket address
	// changes, leaving the hostname, SNI and TLS verification intact.
	if len(gateway.Certificate().DNSNames) == 0 {
		t.Fatal("missing test DNS SAN")
	}
	dns := strings.Replace(gateway.Certificate().DNSNames[0], "*", "edge", 1)
	_, port, err := net.SplitHostPort(gateway.Listener.Addr().String())
	if err != nil {
		t.Fatal("fixture address unavailable")
	}
	target := net.JoinHostPort(dns, port)
	t.Setenv("MCP_GATEWAY_ENDPOINT", "https://"+target+"/call")
	t.Setenv("MCP_AUTHORIZATION_BUNDLE_ENDPOINT", policy.URL+"/active")
	t.Setenv("MCP_GATEWAY_RECOVERY_ENDPOINT", recoveryServer.URL+"/outcomes")
	source, err := workloadTokenSource()
	if err != nil {
		t.Fatal("OIDC configuration rejected")
	}
	remote, err := httpadapter.NewGatewayWithTokenSource(os.Getenv("MCP_GATEWAY_ENDPOINT"), source)
	if err != nil {
		t.Fatal("gateway configuration rejected")
	}
	dialLocal := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != target {
			return nil, errors.New("unmapped fixture destination")
		}
		return (&net.Dialer{}).DialContext(ctx, network, gateway.Listener.Addr().String())
	}
	remote.Client.Transport.(*http.Transport).DialContext = dialLocal
	client, err := httpadapter.NewPolicyBundleWithTokenSource(os.Getenv("MCP_AUTHORIZATION_BUNDLE_ENDPOINT"), source)
	if err != nil {
		t.Fatal("policy configuration rejected")
	}
	owner, err := httpadapter.NewRecoveryWithTokenSource(os.Getenv("MCP_GATEWAY_RECOVERY_ENDPOINT"), source)
	if err != nil {
		t.Fatal("recovery configuration rejected")
	}
	cache := authorization.NewCache(client)
	corrupt.Store(true)
	if cache.Refresh(ctx) == nil {
		t.Fatal("tampered bundle published")
	}
	if _, err := cache.Authorize(ctx, orchestration.AuthorizationRequest{}); err != authorization.ErrPolicyUnavailable {
		t.Fatal("bootstrap did not fail closed")
	}
	corrupt.Store(false)
	if err := cache.Refresh(ctx); err != nil {
		t.Fatal("valid bundle rejected", err)
	}
	// Keep the production trust policy. Present an unrelated signer for the
	// correct DNS name, then the trusted certificate for a different name.
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal("fixture key generation failed")
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{dns}, NotBefore: now, NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, key)
	if err != nil {
		t.Fatal("fixture certificate generation failed")
	}
	untrusted := httptest.NewUnstartedServer(gateway.Config.Handler)
	untrusted.Config.ErrorLog = log.New(io.Discard, "", 0)
	untrusted.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	untrusted.StartTLS()
	defer untrusted.Close()
	probe := func(host string, server *httptest.Server) error {
		t.Helper()
		bad, err := httpadapter.NewGatewayWithTokenSource("https://"+host+"/call", source)
		if err != nil {
			t.Fatal("TLS probe configuration rejected")
		}
		defer bad.Client.CloseIdleConnections()
		bad.Client.Transport.(*http.Transport).DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		}
		_, err = bad.Execute(ctx, orchestration.GatewayRequest{}, 3*time.Second)
		return err
	}
	var unknown x509.UnknownAuthorityError
	var mismatch x509.HostnameError
	if !errors.As(probe(target, untrusted), &unknown) || !errors.As(probe(net.JoinHostPort("other.invalid", port), gateway), &mismatch) || calls.Load() != 0 {
		t.Fatal("Gateway did not reject the unknown signer and SAN mismatch before HTTP")
	}
	resp, err := gateway.Client().Post(gateway.URL+"/call", "application/json", nil)
	if err != nil {
		t.Fatal("missing identity probe failed")
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatal("missing workload not denied")
	}
	evidence, err := owner.QueryOutcome(ctx, recovery.OwnerQuery{BackendRequestID: "request", CorrelationID: "correlation"})
	if err != nil || evidence.Outcome != "SUCCEEDED" || evidence.BackendRequestID != "request" {
		t.Fatal("recovery evidence missing")
	}
	svc := &orchestration.Service{RequireDelegation: true, Auth: cache, Admission: fixtureAdmission{}, Gateway: remote, FingerprintKey: []byte(strings.Repeat("canary-key", 4))}
	handler, err := kernel.NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(os.Stdout, nil)), svc)
	if err != nil {
		t.Fatal("kernel setup failed")
	}
	var otherTenant atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := "tenant"
		if otherTenant.Load() {
			tenant = "other"
		}
		for k, v := range map[string]string{"Gateway-Verified": "true", "Delegation": "canary-proof", "Service-Principal": "fixture", "Principal-ID": "subject", "Tenant-ID": tenant, "Actor-Type": "HUMAN", "Authentication-Context-Ref": "1", "Token-Issuer": oidc.URL + "/realm", "Token-Audience": "fixture", "Granted-Scopes": "mcp.connect operations.status.read"} {
			r.Header.Set("X-OUF-"+k, v)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	sdk := mcp.NewClient(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	session, err := sdk.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp", MaxRetries: -1}, nil)
	if err != nil {
		t.Fatal("discovery failed")
	}
	defer session.Close()
	catalog, err := session.ListTools(ctx, nil)
	snapshot, loadErr := manifest.Load()
	if err != nil || loadErr != nil {
		t.Fatal("unexpected catalog")
	}
	want := map[string]bool{}
	for _, capability := range snapshot.ToolEligible() {
		if capability.ToolName != "source.file.upload" {
			want[capability.ToolName] = true
		}
	}
	for _, tool := range catalog.Tools {
		if tool.Name == "source.file.upload" || !want[tool.Name] {
			t.Fatal("disabled, duplicate or unexpected tool")
		}
		delete(want, tool.Name)
	}
	if len(want) != 0 {
		t.Fatal("catalog missing enabled tools")
	}
	call := func(deniedVersion int64) {
		t.Helper()
		before := calls.Load()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "ouf.system.status", Arguments: map[string]any{}})
		if err != nil || result.IsError != (deniedVersion != 0) || len(result.Content) != 1 {
			t.Fatal("unexpected status decision")
		}
		if deniedVersion == 0 {
			if calls.Load() != before+1 {
				t.Fatal("authorized call did not cross Gateway exactly once")
			}
			return
		}
		var denial struct {
			Code, AuthorizationPhase, ReasonCode, RequiredCapability string
			EvaluatedPolicyVersion                                   int64
		}
		content, ok := result.Content[0].(*mcp.TextContent)
		if !ok || json.Unmarshal([]byte(content.Text), &denial) != nil ||
			denial.Code != "authorization denied" || denial.AuthorizationPhase != "MCP_PRE_ADMISSION" ||
			denial.ReasonCode != "NO_APPLICABLE_GRANT" || denial.RequiredCapability != "ouf.system.status" ||
			denial.EvaluatedPolicyVersion != deniedVersion || calls.Load() != before {
			t.Fatal("expected local grant denial under the active policy without Gateway traffic")
		}
	}
	call(0)
	otherTenant.Store(true)
	call(1)
	otherTenant.Store(false)
	revision.Store(2)
	if cache.Refresh(ctx) != nil {
		t.Fatal("policy refresh failed")
	}
	call(2)
	// One unauthenticated probe and one allowed call.
	if calls.Load() != 2 || issued.Load() != 1 {
		t.Fatal("unexpected workload or gateway count")
	}
}
