package httpclient

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestExchangeGatewayMatrix(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	c, err := NewGateway("https://public.invalid", "fixture")
	if err != nil {
		t.Fatal(err)
	}
	c.privateEndpoint, _ = governed("https://private.invalid")
	if err = c.EnableCodelistGateway("https://exchange.invalid:9443"); err != nil {
		t.Fatal(err)
	}
	routes, err := contracts.MCPExchangeRoutes()
	if err != nil {
		t.Fatal(err)
	}
	for name, r := range routes {
		t.Run(name, func(t *testing.T) {
			req := privateRead(0)
			req.CapabilityID = r.Scope
			req.Identity.Scopes = []string{r.Scope}
			req.CodelistExchange = true
			switch strings.TrimSuffix(name, "_MIXED") {
			case "OPEN":
				req.OperationClass = "COMMAND"
				req.Arguments = []byte(`{"contract":"ouf.row-model.v2"}`)
			case "PROJECT":
				req.RowOperation, req.OperationClass = orchestration.RowProject, "COMMAND"
			case "PROPOSE":
				req.RowOperation, req.OperationClass = orchestration.RowPropose, "COMMAND"
			case "SUMMARY", "SUMMARY_API":
				req.RowOperation = orchestration.RowRead
			case "PIN_CHAT":
				req.RowOperation = orchestration.RowPin
			case "SOURCE_CHAT":
				req.RowOperation = orchestration.RowSource
			default:
				t.Fatal("missing request fixture")
			}
			check := func(host, path string) {
				t.Helper()
				sent := false
				client := &http.Client{Transport: csvTransport(func(q *http.Request) (*http.Response, error) {
					sent = true
					ordinary := strings.HasSuffix(path, "/reconcile") || host == "private.invalid" && strings.HasSuffix(path, "/read")
					var envelope struct{ IdempotencyKey string }
					if ordinary && (json.NewDecoder(q.Body).Decode(&envelope) != nil || envelope.IdempotencyKey == "" || q.Header.Get("Idempotency-Key") != envelope.IdempotencyKey) {
						t.Error("the ordinary route requires the attempt key")
					}
					if q.Method != r.Method || q.URL.Host != host || q.URL.Path != path {
						t.Errorf("got %s %s, want %s %s%s", q.Method, q.URL, r.Method, host, path)
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
				})}
				c.csvTokens = map[string]*ClientCredentialsTokenSource{r.Scope: {client: client, token: "fixture", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
				if _, err := c.Execute(t.Context(), req, time.Second); err != nil || !sent {
					t.Fatalf("sent=%v err=%v", sent, err)
				}
			}
			check("exchange.invalid:9443", r.Path)
			if req.RowOperation == orchestration.RowRead {
				if r.Scope == "ouf.managed-source.onboarding.read" {
					// The metadata of a column for the external search.
					req.CodelistExchange = false
					check("private.invalid", r.Path)
					req.CodelistExchange = true
				}
				req.RowOperation = orchestration.RowReconcile
				check("private.invalid", strings.TrimSuffix(r.Path, "read")+"reconcile")
			}
			if name == "PIN_CHAT" {
				req.CodelistExchange = false
				check("private.invalid", r.Path)
			}
		})
	}
}
