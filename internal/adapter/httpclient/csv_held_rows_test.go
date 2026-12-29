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
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const card = `{"code":"CSV_ALL_ROWS_QUARANTINED","reviewUrl":"https://review.invalid/trusted-human/onboarding/?practice=12345678-1234-4234-8234-123456789abc"}`
	for name, c := range map[string]struct{ body, want string }{
		"copies": {strings.Replace(card, "CSV_ALL_ROWS_QUARANTINED", "IDENTICAL_ROWS", 1), strings.TrimSuffix(strings.Replace(card, "CSV_ALL_ROWS_QUARANTINED", "IDENTICAL_ROWS", 1), "}") + `,"keyReturn":{"page":true}}`},
		"link":   {card, card},
		// Onboarding RowModelApi:447, projected by CodelistChatProjection:88.
		"denied":         {`{"code":"ROW_DENIED","workflowState":"ERROR","reasonCode":"OWNER_ERROR","allowedActions":["NONE"]}`, ""},
		"technical":      {"", ""},
		"empty400":       {"", ""},
		"empty413":       {"", ""},
		"question":       {`{"code":"KEY_UNIQUENESS_OR_MINIMALITY","rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":5,"entered":1,"held":4,"identicalCopies":0,"notRecords":0,"excluded":0,"questionCount":1,"questions":[{"code":"KEY_UNIQUENESS_OR_MINIMALITY","answeredIn":"CHAT","key":["a"],"alternative":"b","rows":4,"groups":2,"confirmed":null,"yes":{"effect":"SAME_PROPOSAL","entered":1},"no":{"effect":"ALTERNATIVE_KEY","entered":5},"cellValue":"SENTINEL"}]}}`, `{"code":"KEY_UNIQUENESS_OR_MINIMALITY","keyReturn":{"keys":[{"key":"a","entered":1,"rows":5,"better":"b","betterRows":5}]}}`},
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
					status := 422
					if name == "denied" || name == "technical" {
						status = 403
					}
					if name == "empty400" {
						status = 400
					}
					if name == "empty413" {
						status = 413
					}
					return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(c.body))}, nil
				})
				capability := routes["PROPOSE"].Scope
				gateway.privateEndpoint, _ = governed("https://private.invalid")
				gateway.csvTokens = map[string]*ClientCredentialsTokenSource{capability: {client: &http.Client{Transport: transport}, token: "fixture", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
				if err := gateway.EnableCodelistGateway("https://exchange.invalid:9443"); exchange && err != nil {
					t.Fatal(err)
				}
				in := orchestration.Invocation{CapabilityID: capability, AuthorizationCapabilityID: capability, Owner: "onboarding", OperationClass: "COMMAND", RowOperation: orchestration.RowPropose, CodelistExchange: exchange,
					Identity:  orchestration.Identity{ActorType: "HUMAN", Delegation: "test", TenantID: "tenant", PrincipalID: "actor", ServicePrincipalID: "client", Audience: "gateway", Scopes: []string{capability}},
					Arguments: []byte(`{"practiceRef":"12345678-1234-4234-8234-123456789abc"}`), GatewayBindingRef: "capability://" + capability, IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(),
					ManifestChecksum: "fixture", Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: time.Second, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 2048}}
				service := orchestration.Service{Auth: credentialAuth{}, Admission: &attemptledger.Ledger{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
				result, err := service.Call(t.Context(), in)
				if name == "denied" || name == "technical" {
					d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, Result: result, Err: err})
					if name == "denied" && (d.Action() != orchestration.Stop || !d.Denied() || result.Observation.Code != "ROW_DENIED") || name == "technical" && (d.Action() != orchestration.Wait || result.Observation.Code != "SOURCE_UNAVAILABLE") {
						t.Fatal(name, result.Observation, d.Action(), err)
					}
					return
				}
				if c.want == "limit" {
					if err == nil || len(result.Body) != 0 {
						t.Fatal(err, string(result.Body))
					}
					return
				}
				if strings.HasPrefix(name, "empty") && result.Observation.Code == "CSV_REQUEST_SHAPE_REJECTED" {
					t.Fatal(result.Observation)
				}
				if name == "copies" && result.Observation.Code != "IDENTICAL_ROWS" {
					t.Error("wrong code", result.Observation.Code)
				}
				if name == "question" || name == "link" || name == "copies" {
					again, e := service.Call(t.Context(), in)
					if e != nil || !again.Replay || string(again.Body) != c.want {
						t.Errorf("reopen after ledger commit: %v %v %s", e, again.Replay, again.Body)
					}
				}
				// An unknown refusal is an uncertain outcome, never a body.
				if name != "unknown code" && (err != nil || result.Problem == nil) || string(result.Body) != c.want {
					t.Fatalf("%v %v %s", err, result.Problem, result.Body)
				}
			})
		}
	}
}
