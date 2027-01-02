package httpclient

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestDisabledHTTPBytes248(t *testing.T) {
	file := os.Getenv("OUF_COMPARE_248")
	if file == "" {
		t.Skip("requires archive comparison")
	}
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "false")
	var got bytes.Buffer
	for _, cause := range []error{syscall.EHOSTUNREACH, syscall.ENETUNREACH, syscall.ECONNRESET} {
		resp, _, err := batchNetworkFailure(cause)
		fmt.Fprintf(&got, "%d %v\n", resp.Status, err)
	}
	secret := t.TempDir() + "/test"
	if err := os.WriteFile(secret, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{401, 408, 425, 429, 500, 501, 502, 503, 504, 599} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Add("Retry-After", "30")
			w.WriteHeader(status)
		}))
		endpoint, _ := url.Parse(server.URL)
		s := &ClientCredentialsTokenSource{endpoint: endpoint, clientID: "fixture", secretFile: secret, client: server.Client(), clock: time.Now}
		_, err := s.Token(t.Context())
		auth := AuthorizationClient{Endpoint: endpoint, Client: server.Client(), TokenSource: StaticTokenSource("fixture")}
		auth.TokenSource = s
		_, issuer := auth.Authorize(t.Context(), orchestration.AuthorizationRequest{})
		fmt.Fprintf(&got, "%T %v\n", issuer, issuer)
		auth.TokenSource = StaticTokenSource("fixture")
		_, iam := auth.Authorize(t.Context(), orchestration.AuthorizationRequest{CapabilityID: "ouf.managed-source.onboarding.review.prepare"})
		fmt.Fprintf(&got, "%d %T %v %T %v\n", status, err, err, iam, iam)
		server.Close()
	}
	if os.Getenv("OUF_RECORD_248") == "1" {
		if err := os.WriteFile(file+".http", got.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(file + ".http")
	if err != nil || !bytes.Equal(got.Bytes(), want) {
		t.Error("issuer/IAM", err, got.String())
	}
}
