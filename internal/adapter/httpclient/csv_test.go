package httpclient

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVStartReceiptWire(t *testing.T) {
	input := analysis.BatchMandateIssue{Ref: "start", Generation: 1, CommandKey: "command", AnalysisID: "analysis", PolicyEpoch: "epoch", StartBinding: "binding", StartProof: "must-not-be-sent"}
	c := &BatchMandateClient{endpoint: "https://gateway.invalid" + batchMandatePath, client: &http.Client{Transport: csvTransport(func(r *http.Request) (*http.Response, error) {
		var got analysis.BatchMandateIssue
		want := input
		want.StartProof = ""
		body, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Path != batchMandatePath+"issue" || bytes.Contains(body, []byte("startProof")) || json.Unmarshal(body, &got) != nil || got != want {
			t.Fatal("expected only the original receipt key")
		}
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader(`{"code":"HUMAN_PROOF_REQUIRED"}`))}, nil
	})}}
	_, err := c.ReadStartReceipt(t.Context(), input)
	if orchestration.DecisionFromError(err).Code() != "HUMAN_PROOF_REQUIRED" {
		t.Fatal("missing receipt", err)
	}
}

func TestCSVInteractiveWire(t *testing.T) {
	for _, action := range []string{"assess", "adopt"} {
		t.Run(action, func(t *testing.T) {
			c, err := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "synthetic")
			if err != nil {
				t.Fatal(err)
			}
			c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
				var obj map[string]json.RawMessage
				if r.Method != "POST" || r.URL.Path != "/internal/capabilities/v1/execute/semantic/discovery/"+action || r.Header.Get("X-OUF-Delegation") != "test" || r.Header.Get("Idempotency-Key") != "key" || json.NewDecoder(r.Body).Decode(&obj) != nil || obj["Arguments"] == nil || obj["TableContext"] == nil || obj["arguments"] != nil || obj["tableContext"] != nil || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Tool-Attempt-ID") != "attempt" {
					t.Fatal("interactive envelope")
				}
				keys := []string{"GatewayBindingRef", "CapabilityID", "Owner", "OperationClass", "Arguments", "Identity", "AuthorizationDecisionRef", "CorrelationID", "IdempotencyKey", "AttemptID", "RequestHash", "MaxResultBytes", "TableContext"}
				if len(keys) != len(obj) || r.Header.Get("Authorization") != "Bearer synthetic" || r.Header.Get("X-Correlation-ID") != "corr" {
					t.Fatal("execute headers or fields")
				}
				for _, key := range keys {
					if obj[key] == nil {
						t.Fatal(key)
					}
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})
			req := orchestration.GatewayRequest{CorrelationID: "corr", Owner: "semantic", OperationClass: "COMMAND", CapabilityID: "ouf.semantic.discovery." + action, Identity: orchestration.Identity{ActorType: "HUMAN", Delegation: "test"}, AttemptID: "attempt", IdempotencyKey: "key", Arguments: []byte("{}"), TableContext: []byte("{}")}
			if _, err = c.Execute(t.Context(), req, time.Second); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCSVEnvelopeLimits(t *testing.T) {
	c, err := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	called := 0
	c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		called++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", (2<<20)+1)))}, nil
	})
	for _, op := range []orchestration.RowOperation{orchestration.RowRead, orchestration.RowReconcile} {
		req := orchestration.GatewayRequest{Owner: "onboarding", OperationClass: "READ", CapabilityID: "ouf.managed-source.onboarding.read", Identity: orchestration.Identity{ActorType: "HUMAN", Delegation: "test"}, RowOperation: op, MaxResultBytes: 2 << 20, Arguments: []byte("{}")}
		if _, err = c.Execute(t.Context(), req, time.Second); err != orchestration.ErrResultLimit {
			t.Error("oversized CSV response not refused")
		}
		// The current Gateway additionally caps these compact request envelopes at 64 KiB.
		req.Arguments = []byte(`{"padding":"` + strings.Repeat("a", 65536) + `"}`)
		if _, err = c.Execute(t.Context(), req, time.Second); err == nil {
			t.Error("request should not reach Gateway")
		}
		req.Arguments = []byte(`{"padding":"` + strings.Repeat("a", 2<<20) + `"}`)
		if _, err = c.Execute(t.Context(), req, time.Second); err == nil {
			t.Error("oversized envelope sent")
		}
	}
	if called != 2 {
		t.Fatal(called)
	}
}

type csvTransport func(*http.Request) (*http.Response, error)

func (f csvTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const csvReadScope = "ouf.onboarding.row-model.pin.read"

func TestCSVPrivateGrantBinding(t *testing.T) {
	now := time.Now()
	s := &ClientCredentialsTokenSource{clientID: "mcp", scope: csvReadScope, leafHash: "bound", audience: "gateway"}
	i := privateRead(orchestration.RowPin).Identity
	i.Issuer = "issuer"
	i.Audience = "account gateway other"
	for _, tc := range []struct {
		aud   any
		valid bool
	}{
		{"gateway", true}, {[]string{"account", "gateway"}, true}, {"account", false}, {[]string{"other", "account"}, false}, {i.Audience, false},
	} {
		raw, _ := json.Marshal(map[string]any{"iss": "issuer", "azp": "mcp", "sub": "service", "ouf_actor_type": "SERVICE", "tenant_id": i.TenantID, "scope": csvReadScope, "aud": tc.aud, "exp": now.Add(time.Minute).Unix()})
		token := "test." + base64.RawURLEncoding.EncodeToString(raw) + ".test"
		s.token, s.expiresAt = token, now.Add(time.Minute)
		s.clock = func() time.Time { return now }
		_, err := s.tokenFor(t.Context(), i)
		if (!s.csvExpiry(token, i, now).IsZero()) != tc.valid || (err == nil) != tc.valid {
			t.Error("service audience", tc.aud)
		}
	}
	i.Audience = "gateway"
	for name, invalid := range map[string]any{
		"scope": csvReadScope + " other", "tenant_id": "other", "aud": "other", "iss": "other",
		"azp": "other", "client_id": "other", "ouf_actor_type": "HUMAN", "source_id": nil,
		"cnf": map[string]string{"x5t#S256": "wrong"}, "exp": now.Unix(), "nbf": now.Add(time.Hour).Unix(),
	} {
		t.Run(name, func(t *testing.T) {
			claims := map[string]any{"iss": "issuer", "azp": "mcp", "sub": "service", "ouf_actor_type": "SERVICE", "tenant_id": i.TenantID, "scope": csvReadScope, "aud": i.Audience, "exp": now.Add(time.Minute).Unix()}
			token := func() string {
				raw, _ := json.Marshal(claims)
				return "test." + base64.RawURLEncoding.EncodeToString(raw) + ".test"
			}
			if s.csvExpiry(token(), i, now).IsZero() {
				t.Fatal("valid service grant rejected")
			}
			claims[name] = invalid
			if !s.csvExpiry(token(), i, now).IsZero() {
				t.Fatal("invalid binding accepted")
			}
		})
	}
}

func privateRead(op orchestration.RowOperation) orchestration.GatewayRequest {
	return orchestration.GatewayRequest{Owner: "onboarding", OperationClass: "READ", CapabilityID: csvReadScope, Identity: orchestration.Identity{ActorType: "HUMAN", PrincipalID: "holder", TenantID: "tenant", Audience: "gateway", Delegation: "proof", Scopes: []string{"ouf.managed-source.preview"}}, RowOperation: op, CorrelationID: "corr", IdempotencyKey: "local", Arguments: []byte(`{"profileId":"712728fc-c3a1-5aa3-b1aa-86233a324f76","profileVersion":1}`)}
}
func TestCSVPrivateNoStaticFallback(t *testing.T) {
	c, err := NewGateway("https://gateway.invalid", "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	c.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) {
		t.Fatal("sent a private read with unscoped static credentials")
		return nil, nil
	})
	for _, op := range []orchestration.RowOperation{orchestration.RowPin, orchestration.RowSource} {
		if _, err := c.Execute(t.Context(), privateRead(op), time.Second); err == nil {
			t.Error("missing mTLS")
		}
	}
}

func TestCSVPrivatePin(t *testing.T) {
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	newPub, newKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template.SerialNumber = big.NewInt(2)
	renewed, err := x509.CreateCertificate(rand.Reader, template, template, newPub, newKey)
	if err != nil {
		t.Fatal(err)
	}
	next, err := x509.ParseCertificate(renewed)
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(next)
	var rotated atomic.Bool
	enc := base64.RawURLEncoding.EncodeToString
	keyBytes, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile := write("client", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyFile := write("key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBytes}))
	var grants, gets atomic.Int32
	var expectedScope, expectedRoute atomic.Value
	expectedScope.Store(csvReadScope)
	expectedRoute.Store("")
	var unavailable atomic.Bool
	var bearer atomic.Value
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wantLeaf := leaf
		if rotated.Load() {
			wantLeaf = next
		}
		sum := sha256.Sum256(wantLeaf.Raw)
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || !r.TLS.PeerCertificates[0].Equal(wantLeaf) {
			t.Error("wrong peer")
		}
		if r.URL.Path == "/token" {
			if unavailable.Load() {
				w.Header().Set("Retry-After", "120")
				w.WriteHeader(503)
				return
			}
			if r.Method != "POST" || r.ParseForm() != nil || r.Form.Get("scope") != expectedScope.Load() || r.Form.Get("client_id") != "mcp" || r.Form.Has("source_id") || r.Header.Get("X-OUF-Delegation") != "" {
				t.Error("wrong token request")
			}
			claims := map[string]any{"client_id": "mcp", "azp": "mcp", "sub": "service", "ouf_actor_type": "SERVICE", "tenant_id": "tenant", "scope": expectedScope.Load(), "aud": []string{"gateway"}, "exp": now.Add(time.Hour).Unix(), "cnf": map[string]string{"x5t#S256": enc(sum[:])}, "jti": grants.Add(1)}
			raw, _ := json.Marshal(claims)
			token := "test." + enc(raw) + ".test"
			bearer.Store(token)
			json.NewEncoder(w).Encode(map[string]any{"access_token": token, "expires_in": 60, "scope": expectedScope.Load(), "token_type": "Bearer"})
			return
		}
		if route := expectedRoute.Load().(string); route != "" {
			if route == "/api/internal/v1/onboarding/managed-file-mcp/create" || r.Header.Get("X-Correlation-ID") == "exchange" {
				// The ordinary receipt lookup requires the key. The exchange routes refuse it.
				if (len(r.Header.Values("Idempotency-Key")) != 0) != strings.HasSuffix(route, "/reconcile") {
					t.Error("unexpected HTTP key")
				}
				var wire orchestration.GatewayRequest
				want := "local"
				if strings.HasSuffix(route, "/read") {
					want = ""
				}
				if json.NewDecoder(r.Body).Decode(&wire) != nil || wire.IdempotencyKey != want || !bytes.Contains(wire.Arguments, []byte("a&b")) {
					t.Error("changed private intent")
				}
			}
			if r.Header.Get("X-Correlation-ID") == "exchange-stop" && r.Header.Get("Idempotency-Key") != "local" {
				t.Error("a definitive stop travels with its key")
			}
			if r.Method != "POST" || r.URL.Path != route || r.Header.Get("X-OUF-Delegation") != "proof" {
				t.Error("wrong private route", r.URL.Path)
			}
			token := strings.Split(r.Header.Get("Authorization"), ".")
			var claims map[string]any
			if len(token) == 3 {
				raw, _ := base64.RawURLEncoding.DecodeString(token[1])
				json.Unmarshal(raw, &claims)
			}
			if claims["scope"] != expectedScope.Load() {
				t.Error("cross-scope cache")
			}
			if strings.HasSuffix(route, "/create") {
				w.WriteHeader(400)
			}
			io.WriteString(w, "{}")
			return
		}
		n := gets.Add(1)
		path := "pin"
		if n == 2 {
			path = "source"
		}
		suffix := ""
		if n == 5 {
			suffix = "&practiceRef=10000000-0000-4000-8000-000000000022&batchId=" + strings.Repeat("c", 64) + "&analysisId=f64c0941-e660-5d24-afb9-3f61f3fae522&expectedRevision=17"
		}
		if r.Method != "GET" || r.RequestURI != "/api/internal/v2/onboarding/row-model/"+path+"?profileId=712728fc-c3a1-5aa3-b1aa-86233a324f76&profileVersion=1"+suffix || r.ContentLength != 0 || r.Header.Get("X-Correlation-ID") != "corr" || r.Header.Get("X-OUF-Delegation") != "proof" || r.Header.Get("Authorization") != "Bearer "+bearer.Load().(string) {
			t.Error("wrong delegated GET")
		}
		for _, k := range []string{"Content-Type", "Idempotency-Key", "X-Tool-Attempt-ID", "X-OUF-Source-Api-Receipt"} {
			if len(r.Header.Values(k)) != 0 {
				t.Error(k)
			}
		}
		io.WriteString(w, "{}")
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool}
	server.StartTLS()
	defer server.Close()
	ca := write("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
	source, err := NewClientCredentialsTokenSource(server.URL+"/token", "mcp", write("fixture", []byte("synthetic")))
	if err != nil {
		t.Fatal(err)
	}
	clock := now
	source.clock = func() time.Time { return clock }
	c, err := NewGatewayWithTokenSource("https://public.invalid/execute", source)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.EnableCSVPrivate(server.URL, ca, certFile, keyFile, "gateway"); err != nil {
		t.Fatal(err)
	}
	for n, op := range []orchestration.RowOperation{orchestration.RowPin, orchestration.RowSource, orchestration.RowPin} {
		if n == 2 {
			write("client", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: renewed}))
			if out, e := c.Execute(t.Context(), privateRead(op), time.Second); e != nil || !out.CredentialWait || grants.Load() != 1 {
				t.Fatal("partial rotation did not wait", e)
			}
			raw, e := x509.MarshalPKCS8PrivateKey(newKey)
			if e != nil {
				t.Fatal(e)
			}
			write("key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw}))
			rotated.Store(true)
			write("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
			if out, e := c.Execute(t.Context(), privateRead(op), time.Second); e != nil || !out.CredentialWait || grants.Load() != 1 {
				t.Fatal("foreign CA did not wait", e)
			}
			write("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
		}
		if out, err := c.Execute(t.Context(), privateRead(op), 3*time.Second); err != nil || out.Status != 200 {
			t.Fatal("private read", err)
		}
		if grants.Load() != int32(1+n/2) {
			t.Fatal("token refresh", grants.Load())
		}
	}
	for _, mutate := range []func(*orchestration.GatewayRequest){
		func(r *orchestration.GatewayRequest) { r.Identity.Delegation = "" },
		func(r *orchestration.GatewayRequest) { r.Identity.ActorType = "SERVICE" },
		func(r *orchestration.GatewayRequest) { r.Identity.PrincipalID = "" },
		func(r *orchestration.GatewayRequest) { r.Identity.TenantID = "other" },
		func(r *orchestration.GatewayRequest) { r.Identity.Audience = "other" },
		func(r *orchestration.GatewayRequest) {
			r.Arguments = []byte(`{"profileId":"712728fc-c3a1-5aa3-b1aa-86233a324f76","profileVersion":1,"profileVersion":2}`)
		},
		func(r *orchestration.GatewayRequest) {
			r.Arguments = []byte(`{"profileId":"712728fc-c3a1-5aa3-b1aa-86233a324f76","profileVersion":1,"sourceId":"other"}`)
		},
	} {
		req := privateRead(orchestration.RowSource)
		mutate(&req)
		if out, err := c.Execute(t.Context(), req, time.Second); err == nil && (out.Problem == nil || out.Problem.Code != "SERVICE_CREDENTIAL_REJECTED") || gets.Load() != 3 {
			t.Error("unbound source sent")
		}
	}
	if source.token != "" {
		t.Fatal("private credential leaked to legacy cache")
	}
	clock = now.Add(2 * time.Minute)
	unavailable.Store(true)
	out, err := c.Execute(t.Context(), privateRead(orchestration.RowPin), time.Second)
	if err != nil || out.Problem == nil || out.Problem.Status != 503 || out.RetryAfter != "120" || gets.Load() != 3 {
		t.Error("lost renewable authority wait or reused stale token", err)
	}
	unavailable.Store(false)
	if out, err := c.Execute(t.Context(), privateRead(orchestration.RowPin), time.Second); err != nil || out.Status != 200 || grants.Load() != 3 {
		t.Error("could not resume", err)
	}
	typed := privateRead(orchestration.RowPin)
	typed.CodelistExchange = true
	typed.Arguments = []byte(`{"profileId":"712728fc-c3a1-5aa3-b1aa-86233a324f76","profileVersion":1,"practiceRef":"10000000-0000-4000-8000-000000000022","batchId":"` + strings.Repeat("c", 64) + `","analysisId":"f64c0941-e660-5d24-afb9-3f61f3fae522","expectedRevision":17}`)
	if out, e := c.Execute(t.Context(), typed, time.Second); e != nil || out.Status != 200 {
		t.Error("typed GET", e)
	}
	if err := c.EnableCSVPrivate(server.URL, ca, ca, keyFile, "gateway"); err == nil {
		t.Error("accepted a different workload certificate")
	}
	var log bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(orig)
	c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		t.Error("escaped onto public plane", r.URL.Path)
		return nil, io.EOF
	})
	const prefix = "/internal/capabilities/v1/execute/"
	const row = "/api/internal/v2/onboarding/row-model/"
	for _, tc := range []struct {
		cap, scope, path string
		op               orchestration.RowOperation
		body             string
	}{
		{"ouf.managed-source.onboarding.create", "", prefix + "managed.file/create", 0, `{"contract":"ouf.row-model.v2","commandKey":"private-input"}`},
		{"ouf.managed-source.onboarding.review.prepare", "", row + "propose", orchestration.RowPropose, "{}"},
		{"ouf.managed-source.onboarding.read", "", row + "read", orchestration.RowRead, "{}"},
		{"ouf.managed-source.onboarding.read", "", row + "reconcile", orchestration.RowReconcile, "{}"},
		{"ouf.semantic.discovery.assess", "ouf.semantic.discovery", prefix + "semantic/discovery/assess", 0, "{}"},
		{"ouf.semantic.discovery.adopt", "ouf.semantic.discovery", prefix + "semantic/discovery/adopt", 0, "{}"},
		{"ouf.semantic.consultation.read", "", prefix + "semantic/get", 0, `{"semanticId":"term","publicationSetId":"set","revisionId":"rev"}`},
		{"ouf.managed-source.onboarding.review.prepare", "", prefix + "managed.file/review-prepare", 0, `{"rowModelBinding":{"contract":"ouf.row-model.v2"}}`},
	} {
		if tc.scope == "" {
			tc.scope = tc.cap
		}
		expectedRoute.Store(tc.path)
		expectedScope.Store(tc.scope)
		req := privateRead(tc.op)
		req.CapabilityID = tc.cap
		req.CSVPublication = tc.cap == "ouf.semantic.consultation.read"
		req.Identity.Scopes = []string{tc.scope}
		req.Arguments = []byte(tc.body)
		if strings.Contains(tc.cap, "semantic") {
			req.Owner = "semantic"
		}
		if strings.Contains(tc.cap, "discovery") {
			req.TableContext = []byte("{}")
		}
		if !strings.HasSuffix(tc.cap, ".read") {
			req.OperationClass = "COMMAND"
		}
		denied := req
		denied.Identity.Scopes = []string{"ouf.managed-source.preview"}
		if _, err := c.Execute(t.Context(), denied, time.Second); err == nil {
			t.Fatal("missing delegated scope", tc.cap)
		}
		out, err := c.Execute(t.Context(), req, time.Second)
		if out.Status == 400 && (out.Problem == nil || out.Problem.Code != "CSV_REQUEST_SHAPE_REJECTED") {
			t.Error("private shape code lost")
		}
		if err != nil || out.Status != 200 && !(strings.HasSuffix(tc.path, "/create") && out.Status == 400) {
			t.Error("private dispatch", tc.path, err)
		}
	}
	for _, part := range []string{"ouf.managed-source.onboarding.create", prefix + "managed.file/create", "400", "correlationId=corr"} {
		if !strings.Contains(log.String(), part) {
			t.Error("missing log metadata", part)
		}
	}
	if strings.Count(log.String(), "\n") != 1 || strings.Contains(log.String(), "private-input") {
		t.Error("unsafe diagnostic")
	}
	for _, op := range []orchestration.RowOperation{0, orchestration.RowPropose, orchestration.RowProject, orchestration.RowRead, orchestration.RowReconcile} {
		req := privateRead(op)
		req.OperationClass = "COMMAND"
		req.CodelistExchange = true
		req.CorrelationID = "exchange"
		req.CapabilityID = "ouf.managed-source.onboarding.create"
		expectedRoute.Store("/api/internal/v1/onboarding/managed-file-mcp/create")
		switch op {
		case orchestration.RowProject:
			req.CapabilityID = "ouf.source.api.prepare"
			expectedRoute.Store(row + "project")
		case orchestration.RowRead, orchestration.RowReconcile:
			req.CapabilityID, req.OperationClass = "ouf.source.api.read", "READ"
			expectedRoute.Store(row + "read")
			if op == orchestration.RowReconcile {
				expectedRoute.Store(row + "reconcile")
			}
		case orchestration.RowPropose:
			req.CapabilityID = "ouf.managed-source.onboarding.review.prepare"
			expectedRoute.Store(row + "propose")
		}
		expectedScope.Store(req.CapabilityID)
		req.Identity.Scopes = []string{req.CapabilityID}
		req.Arguments = []byte(`{"contract":"ouf.row-model.v2","commandKey":"local","name":"a&b"}`)
		if _, err := c.Execute(t.Context(), req, time.Second); err != nil {
			t.Fatal(err)
		}
		if op == orchestration.RowPropose {
			req.CorrelationID = "exchange-stop"
			req.Arguments = []byte(`{"commandKey":"local","targetStop":"INCOMPATIBLE"}`)
			if _, err := c.Execute(t.Context(), req, time.Second); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Ordinary API reads retain the original Gateway binding.
	c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer generic" {
			t.Fatal("API used CSV channel")
		}
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	c.TokenSource = StaticTokenSource("generic")
	api := privateRead(orchestration.RowRead)
	api.CapabilityID = "ouf.source.api.read"
	if out, err := c.Execute(t.Context(), api, time.Second); err != nil || out.Problem == nil || out.Problem.Status != 403 {
		t.Fatal("API denial lost", err)
	}
}

func TestTargetStopEnvelopeLimit(t *testing.T) {
	c, _ := NewGateway("https://gateway.invalid/internal/capabilities/v1/execute", "fixture")
	c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		t.Fatal("oversized request reached gateway")
		return nil, nil
	})
	req := orchestration.GatewayRequest{Owner: "onboarding", OperationClass: "COMMAND", CapabilityID: "ouf.managed-source.onboarding.review.prepare", Identity: orchestration.Identity{ActorType: "HUMAN", Delegation: "test"}, RowOperation: orchestration.RowPropose, MaxResultBytes: 2 << 20, Arguments: []byte(`{"targetStop":"INCOMPATIBLE","padding":"` + strings.Repeat("x", 65536) + `"}`)}
	for _, field := range []string{"targetStop", "discoveryUpdate"} {
		req.Arguments = []byte(strings.Replace(string(req.Arguments), "targetStop", field, 1))
		if r, err := c.Execute(t.Context(), req, time.Second); err != nil || r.Status != 413 {
			t.Error(err, r.Status)
		}
	}
}
