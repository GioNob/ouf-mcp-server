package httpclient

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
)

const issued = `{"access_token":"synthetic","token_type":"Bearer","expires_in":300}`

func truncated() (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: csvBrokenBody{}}, nil
}

// issuerFaults are the answers of an issuer that is restarting.
var issuerFaults = map[string]func() (*http.Response, error){
	"500":            func() (*http.Response, error) { return answer(500, "") },
	"502":            func() (*http.Response, error) { return answer(502, "<html>") },
	"504":            func() (*http.Response, error) { return answer(504, "") },
	"cut short":      func() (*http.Response, error) { return answer(200, issued[:20]) },
	"body lost":      truncated,
	"not JSON":       func() (*http.Response, error) { return answer(200, "<html>starting</html>") },
	"name not found": func() (*http.Response, error) { return nil, missingName() },
	"bad delay": func() (*http.Response, error) {
		r, _ := answer(503, "")
		r.Header.Set("Retry-After", "soon")
		return r, nil
	},
}

func issuerSource(t *testing.T, reply *func() (*http.Response, error)) *ClientCredentialsTokenSource {
	t.Helper()
	file := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(file, []byte("synthetic"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := NewWorkloadTokenSource("https://issuer.invalid/token", "mcp", file, RecoveryScope)
	if err != nil {
		t.Fatal(err)
	}
	s.client.Transport = csvTransport(func(*http.Request) (*http.Response, error) { return (*reply)() })
	return s
}

// The issuer fails for a moment: recovery and requests wait, then proceed
// with the same source and no intervention, vocabularies on or off.
func TestIssuerFaultIsAWait(t *testing.T) {
	for _, on := range []string{"false", "true"} {
		for name, fault := range issuerFaults {
			t.Run("vocabularies="+on+"/"+name, func(t *testing.T) {
				t.Setenv(manifest.RowModelSetting, "true")
				t.Setenv(manifest.RowModelV2Setting, "true")
				t.Setenv(manifest.CodelistSetting, on)
				reply := fault
				source := issuerSource(t, &reply)
				if _, err := source.Token(t.Context()); err == nil || errors.Is(err, analysis.ErrServiceCredential) {
					t.Fatal("a passing fault refused the credential", err)
				}

				worker, _ := NewRecoveryWithTokenSource("https://gw.invalid/recovery", source)
				worker.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) {
					return answer(200, `{"BackendRequestID":"backend","Outcome":"SUCCEEDED"}`)
				})
				_, err := worker.QueryOutcome(t.Context(), recovery.OwnerQuery{})
				if err == nil || errors.Is(err, recovery.ErrCredentialRejected) || errors.Is(err, orchestration.ErrTransportPermanent) {
					t.Fatal("recovery closed by a passing fault", err)
				}

				gateway, _ := NewGatewayWithTokenSource("https://gw.invalid/execute", source)
				sent := 0
				gateway.Client.Transport = csvTransport(func(*http.Request) (*http.Response, error) { sent++; return answer(200, "{}") })
				in := orchestration.GatewayRequest{CapabilityID: "ouf.semantic.search", Owner: "semantic", OperationClass: "READ", Arguments: []byte("{}")}
				out, err := gateway.Execute(t.Context(), in, time.Second)
				if err != nil || !out.CredentialWait || out.Problem == nil || out.Problem.Status != 503 || out.Problem.Code != "ANALYSIS_AUTHORITY_UNAVAILABLE" || sent != 0 {
					t.Fatalf("the request does not wait: %+v %+v %v", out, out.Problem, err)
				}
				observed := orchestration.ObserveOwner(out, nil, time.Now())
				if d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReadOwner, Result: orchestration.Result{Observation: observed, Problem: out.Problem}}); d.Action() != orchestration.Wait || d.Uncertain() {
					t.Fatalf("not a wait: %s %s", d.State(), d.Action())
				}

				reply = func() (*http.Response, error) { return answer(200, issued) }
				if e, err := worker.QueryOutcome(t.Context(), recovery.OwnerQuery{}); err != nil || e.Outcome != "SUCCEEDED" {
					t.Error("recovery did not resume", e, err)
				}
				if out, err = gateway.Execute(t.Context(), in, time.Second); err != nil || out.Status != 200 || sent != 1 {
					t.Error("the request did not resume", out.Status, err)
				}
			})
		}
	}
}

func TestIssuerRefusalIsFinal(t *testing.T) {
	for name, refusal := range map[string]func() (*http.Response, error){
		"400":         func() (*http.Response, error) { return answer(400, `{"error":"invalid_client"}`) },
		"401":         func() (*http.Response, error) { return answer(401, "") },
		"no token":    func() (*http.Response, error) { return answer(200, `{"access_token":"","expires_in":0}`) },
		"wrong shape": func() (*http.Response, error) { return answer(200, `{"access_token":7}`) },
		"fewer scopes": func() (*http.Response, error) {
			return answer(200, `{"access_token":"synthetic","expires_in":300,"scope":"other"}`)
		},
	} {
		source := issuerSource(t, &refusal)
		if _, err := source.Token(t.Context()); !errors.Is(err, analysis.ErrServiceCredential) {
			t.Error("refusal not final", name, err)
		}
		gateway, _ := NewGatewayWithTokenSource("https://gw.invalid/execute", source)
		out, err := gateway.Execute(t.Context(), orchestration.GatewayRequest{CapabilityID: "ouf.semantic.search", Owner: "semantic", OperationClass: "READ"}, time.Second)
		if err != nil || out.Problem == nil || out.Problem.Code != "SERVICE_CREDENTIAL_REJECTED" || out.CredentialWait {
			t.Error("refusal hidden", name, err)
		}
	}
}
