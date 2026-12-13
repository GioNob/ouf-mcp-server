package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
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
	for _, name := range []string{"MCP_DATABASE_URL", "MCP_DATABASE_URL_FILE", "MCP_WORKLOAD_TOKEN", "MCP_FINGERPRINT_KEY", "MCP_OIDC_CLIENT_SECRET", "PGPASSWORD"} {
		unsetBinding(t, name)
	}
	reject := func() {
		t.Helper()
		if dsn, _, err := databaseConfig(); err == nil || dsn != "" || strings.Contains(err.Error(), "canary") {
			t.Fatal("unsafe database binding")
		}
	}
	reject()
	const raw = "postgres://canary.invalid/fixture"
	t.Setenv("MCP_DATABASE_URL", raw)
	if got, file, err := databaseConfig(); err != nil || file || got != raw {
		t.Fatal("legacy DSN rejected")
	}
	path := fixtureFile(t, raw+"\r\n")
	t.Setenv("MCP_DATABASE_URL_FILE", path)
	reject()
	t.Setenv("MCP_DATABASE_URL", "")
	reject()
	unsetBinding(t, "MCP_DATABASE_URL")
	if got, file, err := databaseConfig(); err != nil || !file || got != raw {
		t.Fatal("file DSN rejected")
	}
	for _, name := range []string{"MCP_WORKLOAD_TOKEN", "MCP_OIDC_CLIENT_SECRET", "MCP_FINGERPRINT_KEY", "PGPASSWORD"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "canary")
			if _, _, err := databaseConfig(); err == nil || strings.Contains(err.Error(), "canary") {
				t.Fatal("direct credential accepted or disclosed")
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
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEmptyStartRedaction$")
	cmd.Env = []string{"EMPTY_START_BAD_DSN=1", "MCP_DATABASE_URL_FILE=" + fixtureFile(t, "postgres://canary:%zz@fixture.invalid/db")}
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "database connection failed") || strings.Contains(string(output), "canary") || strings.Contains(string(output), "postgres://") {
		t.Fatal("database error not safely reported")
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
		cmd.Env = []string{"EMPTY_START_TLS=1", "GODEBUG=x509usefallbackroots=1", "TMPDIR=" + t.TempDir()}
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
		s := httptest.NewUnstartedServer(mux)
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
		calls.Add(1)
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
	for _, pool := range []*x509.CertPool{x509.NewCertPool(), roots} {
		cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		if pool == roots {
			cfg.ServerName = "other.invalid"
		}
		bad := *remote
		bad.Client = &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DialContext: dialLocal}}
		var verification *tls.CertificateVerificationError
		if _, err := bad.Execute(ctx, orchestration.GatewayRequest{}, time.Second); !errors.As(err, &verification) {
			t.Fatal("expected certificate verification failure")
		}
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
	if err != nil || loadErr != nil || len(catalog.Tools) != len(snapshot.ToolEligible()) {
		t.Fatal("unexpected catalog")
	}
	names := map[string]bool{}
	for _, tool := range catalog.Tools {
		names[tool.Name] = true
	}
	for _, capability := range snapshot.ToolEligible() {
		if !names[capability.ToolName] {
			t.Fatal("catalog missing eligible tool")
		}
	}
	call := func(allow bool) {
		t.Helper()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "ouf.system.status", Arguments: map[string]any{}})
		if err != nil || result.IsError == allow {
			t.Fatal("unexpected status decision")
		}
	}
	call(true)
	otherTenant.Store(true)
	call(false)
	otherTenant.Store(false)
	revision.Store(2)
	if cache.Refresh(ctx) != nil {
		t.Fatal("policy refresh failed")
	}
	call(false)
	if calls.Load() != 1 || issued.Load() != 1 {
		t.Fatal("unexpected workload or gateway count")
	}
}
