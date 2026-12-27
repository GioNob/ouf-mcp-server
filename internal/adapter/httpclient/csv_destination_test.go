package httpclient

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVVersionDestinationsWire(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting} {
		t.Setenv(k, "true")
	}
	client, _ := NewGateway("https://gateway.invalid/execute", "synthetic")
	client.privateEndpoint, _ = governed("https://private.invalid")
	calls := 0
	status := 429
	body := `{"status":"REJECTED","code":"CSV_AUTHORITY"}`
	transport := csvTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.URL.Host != "private.invalid" || r.URL.Path != "/api/internal/v2/onboarding/row-model/destinations" || r.Method != "POST" || r.URL.RawQuery != "" || !strings.Contains(string(raw), `"Arguments":{}`) {
			t.Fatal(r.URL, err)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": {"180"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	const scope = "ouf.managed-source.onboarding.read"
	client.csvTokens = map[string]*ClientCredentialsTokenSource{scope: {client: &http.Client{Transport: transport}, token: "fixture", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
	req := privateRead(orchestration.RowDestinations)
	req.CapabilityID = scope
	req.Identity.Scopes = []string{scope}
	req.GatewayBindingRef = "capability://" + scope
	req.Arguments = []byte("{}")
	req.MaxResultBytes = 65536
	res, err := client.Execute(t.Context(), req, time.Second)
	if err != nil || res.RetryAfter != "180" || len(res.Body) > 0 || res.Status != 429 {
		t.Fatal(err, res)
	}
	// The Gateway waits on these. The body never turns them into a refusal.
	for _, status = range []int{408, 425, 503} {
		res, err = client.Execute(t.Context(), req, time.Second)
		if err != nil || res.Status != status || res.RetryAfter != "180" || len(res.Body) > 0 || !orchestration.ExchangeTransient(res.Status, nil) {
			t.Fatal(status, res, err)
		}
	}
	status = 409
	res, err = client.Execute(t.Context(), req, time.Second)
	if err != nil || res.Problem == nil || res.Problem.Code != "CSV_AUTHORITY" || res.Status != 409 {
		t.Fatal(status, res, err)
	}
	body = `{"code":"CSV_VERSION_RESPONSE_INVALID","status":"REJECTED"}`
	for _, status = range []int{502, 503} {
		res, err = client.Execute(t.Context(), req, time.Second)
		result := orchestration.CSVVersionResponse(res)
		if err != nil || result.Problem == nil || (result.Problem.Code == orchestration.CSVVersionInvalid) != (status == 502) || len(result.Body) != 0 {
			t.Fatal(status, err, result.Problem)
		}
	}
	t.Setenv(manifest.CSVVersionSetting, "false")
	if _, err = client.Execute(t.Context(), req, time.Second); err == nil || calls != 7 {
		t.Fatal("disabled route")
	}
}
