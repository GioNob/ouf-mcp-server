package httpclient

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestOpenBudget255(t *testing.T) {
	req := privateRead(0)
	req.CapabilityID, req.OperationClass, req.CodelistExchange = "ouf.managed-source.onboarding.create", "COMMAND", true
	req.Arguments = []byte(`{"contract":"ouf.row-model.v2","padding":"` + strings.Repeat("x", 65536) + `"}`)
	req.MaxResultBytes = 65536
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { t.Error("oversize OPEN reached owner") }))
	defer srv.Close()
	endpoint, _ := url.Parse(srv.URL)
	c := &GatewayClient{Endpoint: endpoint, Client: srv.Client(), TokenSource: StaticTokenSource("fixture")}
	if _, err := c.Execute(t.Context(), req, time.Second); !errors.Is(err, orchestration.ErrResultLimit) {
		t.Errorf("oversize OPEN %v", err)
	}
}
func TestIAM255(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	for _, body := range []string{"null", "{}", `{"allowed":true}`, `{"allowed":true,"decisionRef":"test"} garbage`, `{"allowed":false}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(body)) }))
		endpoint, _ := url.Parse(srv.URL)
		client := AuthorizationClient{Endpoint: endpoint, Client: srv.Client(), TokenSource: StaticTokenSource("fixture")}
		d, err := client.Authorize(t.Context(), orchestration.AuthorizationRequest{CapabilityID: "ouf.managed-source.onboarding.review.prepare"})
		srv.Close()
		var wait *orchestration.AuthorityUnavailable
		if d.Allowed || errors.As(err, &wait) != (body != `{"allowed":false}`) {
			t.Errorf("IAM %q, err=%v", body, err)
		}
	}
}

func TestIssuer255(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	for _, status := range []int{408, 425, 429, 500, 501, 502, 503, 504, 599} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "<?>")
			w.WriteHeader(status)
		}))
		endpoint, _ := url.Parse(server.URL)
		secret := t.TempDir() + "/test"
		if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		s := &ClientCredentialsTokenSource{endpoint: endpoint, clientID: "fixture", secretFile: secret, client: server.Client(), clock: time.Now}
		_, err := s.Token(t.Context())
		server.Close()
		var wait *csvTokenWait
		if !errors.As(err, &wait) || wait.status != status {
			t.Error(status, err)
		}
	}
}

func TestMandateTransient255d(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("Retry-After", "35")
		w.Header().Add("Retry-After", "invalid")
		w.WriteHeader(501)
		w.Write([]byte(strings.Repeat("x", 17000)))
	}))
	defer server.Close()
	c := BatchMandateClient{endpoint: server.URL + "/", client: server.Client()}
	resp, _, err := c.post(t.Context(), "dispatch", nil, 16384)
	if err != nil || resp.Status != 501 || resp.Problem == nil || resp.RetryAfter != "" || len(resp.Body) > 0 {
		t.Error(resp.Status, err)
	}
}
