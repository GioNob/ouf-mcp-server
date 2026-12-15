package httpclient

import (
	"bytes"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
)

func TestCSVKeycloak(t *testing.T) {
	const base = "authorization.bundle.read"
	fixture := filepath.Join(t.TempDir(), "fixture")
	if err := os.WriteFile(fixture, []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	source, err := NewClientCredentialsTokenSource("https://issuer.invalid/token", "mcp", fixture)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := NewGatewayWithTokenSource("https://gw.invalid/execute", source)
	c.privateEndpoint = c.Endpoint
	private := &ClientCredentialsTokenSource{endpoint: source.endpoint, clientID: "mcp", secretFile: fixture, clock: time.Now, client: source.client, scope: csvReadScope, leafHash: "bound"}
	c.csvTokens = map[string]*ClientCredentialsTokenSource{csvReadScope: private}
	var log bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(orig)
	status, issued, want := 200, "extra "+base, base
	source.client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "issuer.invalid" {
			t.Fatal("unexpected dispatch")
		}
		if r.ParseForm() != nil || r.Form.Get("scope") != want {
			t.Errorf("workload scope %q, want %q", r.Form.Get("scope"), want)
		}
		claims := map[string]any{"client_id": "mcp", "azp": "mcp", "sub": "service-account", "ouf_actor_type": "SERVICE", "tenant_id": "tenant", "aud": []string{"account", "gateway"}, "scope": issued, "exp": time.Now().Add(time.Hour).Unix(), "cnf": map[string]string{"x5t#S256": "bound"}}
		payload, _ := json.Marshal(claims)
		token := "eyJhbGciOiJSUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(payload) + ".synthetic"
		body := fmt.Sprintf(`{"access_token":%q,"scope":%q,"token_type":"Bearer","expires_in":300}`, token, issued)
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	if _, err := source.Token(t.Context()); err != nil {
		t.Fatal(err)
	}
	additional, err := NewWorkloadTokenSource("https://issuer.invalid/token", "mcp", fixture, "extra "+base+" extra")
	if err != nil {
		t.Fatal(err)
	}
	additional.client = source.client
	want = base + " extra"
	issued = "extra " + base
	if _, err = additional.Token(t.Context()); err != nil {
		t.Fatal("reordered base scopes", err)
	}
	want = csvReadScope
	for _, status = range []int{400, 401, 429, 503} {
		out, e := c.Execute(t.Context(), privateRead(orchestration.RowSource), time.Second)
		if e != nil || out.Problem == nil {
			t.Fatal(status, e)
		}
		obs := orchestration.ObserveOwner(out, nil, time.Now())
		if status == 400 || status == 401 {
			if obs.Code != analysis.ErrServiceCredential.Error() || out.CredentialWait {
				t.Error("wrong credential refusal", status)
			}
		} else if obs.Reason != orchestration.CredentialWait || obs.Due.IsZero() {
			t.Error("missing non-dispatch evidence", status)
		}
	}
	t.Run("TLS", func(t *testing.T) {
		old := source.client.Transport
		defer func() { source.client.Transport = old }()
		source.client.Transport = csvTransport(func(*http.Request) (*http.Response, error) { return nil, x509.UnknownAuthorityError{} })
		out, err := c.Execute(t.Context(), privateRead(orchestration.RowSource), time.Second)
		obs := orchestration.ObserveOwner(out, err, time.Now())
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Adopt, Err: err, Result: orchestration.Result{Observation: obs}})
		if d.Action != orchestration.Stop || d.Uncertain {
			t.Fatal(d)
		}
	})
	status = 200
	for _, grant := range []string{base + " " + want, want + " " + base, "refused"} {
		log.Reset()
		issued = grant
		if grant == "refused" {
			status = 401
		}
		req := privateRead(orchestration.RowSource)
		out, err := c.Execute(t.Context(), req, time.Second)
		code := analysis.SafeError(err)
		if out.Problem != nil {
			code = out.Problem.Code
		}
		if code != "SERVICE_CREDENTIAL_REJECTED" || private.token != "" {
			t.Errorf("wrong credential outcome %q", code)
		}
		checkCSVDiagnostic(t, log.String(), csvReadScope, "/row-model/source", status)
	}
}

func checkCSVDiagnostic(t *testing.T, line, cap, path string, status int) {
	t.Helper()
	for _, s := range []string{"capability=" + cap, path, "correlationId=corr", fmt.Sprintf("status=%d", status)} {
		if !strings.Contains(line, s) {
			t.Error("missing diagnostic field", s)
		}
	}
	if strings.Count(line, "\n") != 1 || strings.Contains(line, "profileId") || strings.Contains(line, "synthetic") || strings.Contains(line, "proof") || strings.Contains(line, "eyJ") {
		t.Error("unsafe or missing diagnostic")
	}
}

type csvBrokenBody struct{}

func (csvBrokenBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (csvBrokenBody) Close() error             { return nil }

func TestCSVTransportAndRefusals(t *testing.T) {
	c, _ := NewGateway("https://gw.invalid/execute", "synthetic")
	req := privateRead(orchestration.RowPropose)
	req.CapabilityID = "ouf.managed-source.onboarding.review.prepare"
	req.OperationClass = "COMMAND"
	req.Arguments = []byte(`{"padding":"` + strings.Repeat("x", (2<<20)-64) + `"}`)
	var log bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(orig)
	c.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: csvBrokenBody{}}, nil
	})
	out, err := c.Execute(t.Context(), req, time.Second)
	if err != nil || out.Problem == nil || out.Problem.Status != 413 || out.Problem.Code != "CSV_REQUEST_SHAPE_REJECTED" {
		t.Error("local refusal not final")
	}
	checkCSVDiagnostic(t, log.String(), req.CapabilityID, "/row-model/propose", 413)
	req.Arguments = []byte("{}")
	if _, err = c.Execute(t.Context(), req, time.Second); !errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) {
		t.Error("truncated HTTP response", err)
	}
	for status, code := range map[int]string{401: "SERVICE_CREDENTIAL_REJECTED", 404: "ANALYSIS_CAPABILITY_INACTIVE", 400: "CSV_REQUEST_SHAPE_REJECTED", 422: "CSV_REQUEST_SHAPE_REJECTED"} {
		log.Reset()
		c.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(`{"code":"DUPLICATE_DEFAULT"}`))}, nil
		})
		out, err = c.Execute(t.Context(), req, time.Second)
		if err != nil || out.Problem == nil || out.Problem.Code != code {
			t.Error("wrong refusal", status, err)
		}
		checkCSVDiagnostic(t, log.String(), req.CapabilityID, "/row-model/propose", status)
	}
}

func TestRecoveryRouteAbsent(t *testing.T) {
	c, _ := NewRecovery("https://gw.invalid/recovery", "synthetic")
	c.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
	})
	_, err := c.QueryOutcome(t.Context(), recovery.OwnerQuery{})
	if err == nil || err.Error() != "RECOVERY_ROUTE_UNAVAILABLE" {
		t.Error("missing terminal signal", err)
	}
}
func TestCSVBaseServiceCredentialRejection(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	client, _ := NewPolicyBundle("https://gw.invalid/policy", "synthetic")
	var corr string
	client.Client.Transport = csvTransport(func(r *http.Request) (*http.Response, error) {
		corr = r.Header.Get("X-Correlation-ID")
		return &http.Response{StatusCode: 401, Body: http.NoBody}, nil
	})
	_, err := client.FetchActive(t.Context())
	if !errors.Is(err, analysis.ErrServiceCredential) || corr == "" {
		t.Errorf("policy refusal %v, missing correlation=%v", err, corr == "")
	}
	if corr != "" {
		checkCSVDiagnostic(t, strings.Replace(logs.String(), corr, "corr", 1), BundleScope, "/policy", 401)
	}
	logs.Reset()
	worker, _ := NewRecovery("https://gw.invalid/recovery", "synthetic")
	worker.Client = client.Client
	_, err = worker.QueryOutcome(t.Context(), recovery.OwnerQuery{CapabilityID: "create", CorrelationID: "corr"})
	if err == nil || err.Error() != "SERVICE_CREDENTIAL_REJECTED" {
		t.Errorf("recovery refusal %v", err)
	}
	checkCSVDiagnostic(t, logs.String(), "create", "/recovery", 401)
}
