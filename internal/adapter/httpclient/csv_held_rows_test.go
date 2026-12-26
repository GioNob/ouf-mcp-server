package httpclient

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

// The proposal is refused by the owner and crosses the real client and the
// real service, on the ordinary route and on the exchange.
func TestAllRowsQuarantinedKeepsItsLink(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	routes, err := contracts.MCPExchangeRoutes()
	if err != nil {
		t.Fatal(err)
	}
	const card = `{"code":"CSV_ALL_ROWS_QUARANTINED","reviewUrl":"https://review.invalid/card?a=1&b=2"}`
	for name, c := range map[string]struct{ body, want string }{
		"link":           {card, card},
		"owner text":     {strings.TrimSuffix(card, "}") + `,"message":"private","rows":[{"cell":"private"}]}`, card},
		"no link":        {`{"code":"CSV_ALL_ROWS_QUARANTINED","message":"private"}`, ""},
		"malformed link": {`{"code":"CSV_ALL_ROWS_QUARANTINED","reviewUrl":["private"]}`, ""},
		"another code":   {strings.Replace(card, "CSV_ALL_ROWS_QUARANTINED", "GROUP_MISSING", 1), ""},
		"unknown code":   {strings.Replace(card, "CSV_ALL_ROWS_QUARANTINED", "SOMETHING_NEW", 1), ""},
		"too long":       {strings.TrimSuffix(card, "}") + `,"message":"` + strings.Repeat("x", 4096) + `"}`, "limit"},
	} {
		for _, exchange := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/ordinary", true: "/exchange"}[exchange], func(t *testing.T) {
				gateway, _ := NewGateway("https://gw.invalid/execute", "synthetic")
				transport := csvTransport(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(c.body))}, nil
				})
				capability := routes["PROPOSE"].Scope
				gateway.privateEndpoint, _ = governed("https://private.invalid")
				gateway.csvTokens = map[string]*ClientCredentialsTokenSource{capability: {client: &http.Client{Transport: transport}, token: "fixture", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
				if err := gateway.EnableCodelistGateway("https://exchange.invalid:9443"); exchange && err != nil {
					t.Fatal(err)
				}
				in := orchestration.Invocation{CapabilityID: capability, AuthorizationCapabilityID: capability, Owner: "onboarding", OperationClass: "COMMAND", RowOperation: orchestration.RowPropose, CodelistExchange: exchange,
					Identity:  orchestration.Identity{ActorType: "HUMAN", Delegation: "test", TenantID: "tenant", PrincipalID: "actor", ServicePrincipalID: "client", Audience: "gateway", Scopes: []string{capability}},
					Arguments: []byte("{}"), GatewayBindingRef: "capability://" + capability, IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(),
					ManifestChecksum: "fixture", Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: time.Second, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 2048}}
				service := orchestration.Service{Auth: credentialAuth{}, Admission: &attemptledger.Ledger{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
				result, err := service.Call(t.Context(), in)
				if c.want == "limit" {
					if err == nil || len(result.Body) != 0 {
						t.Fatal(err, string(result.Body))
					}
					return
				}
				// An unknown refusal is an uncertain outcome, never a body.
				if name != "unknown code" && (err != nil || result.Problem == nil) || string(result.Body) != c.want {
					t.Fatalf("%v %v %s", err, result.Problem, result.Body)
				}
			})
		}
	}
}
