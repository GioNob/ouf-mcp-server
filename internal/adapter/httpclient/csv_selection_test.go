package httpclient

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestB3DestinationSelectionWire(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting} {
		t.Setenv(k, "true")
	}
	const create = `{"analysisId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","selectionRevision":1,"commandKey":"00000000-0000-4000-8000-000000000021"}`
	const read = `{"selectionRef":"00000000-0000-4000-8000-000000000022"}`
	const pending = `{"selectionRef":"00000000-0000-4000-8000-000000000022","state":"PENDING","expiresAt":"2026-12-30T09:15:00Z","destination":null}`
	client, _ := NewGateway("https://gateway.invalid/execute", "synthetic")
	client.privateEndpoint, _ = governed("https://private.invalid")
	req := privateRead(orchestration.RowDestinationSelection)
	req.CapabilityID = "ouf.managed-source.onboarding.read"
	req.Identity.Scopes = []string{req.CapabilityID}
	req.GatewayBindingRef = "capability://" + req.CapabilityID
	req.MaxResultBytes = 65536
	calls := 0
	status := 200
	transport := csvTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, err := io.ReadAll(r.Body)
		var env struct{ Arguments json.RawMessage }
		if err != nil || json.Unmarshal(raw, &env) != nil || string(env.Arguments) != string(req.Arguments) || r.Method != "POST" || r.URL.String() != "https://private.invalid/api/internal/v2/onboarding/row-model/destination-selection" || r.Header.Get("X-OUF-Delegation") != req.Identity.Delegation {
			t.Fatal("private route or envelope")
		}
		body := pending
		if status != 200 {
			body = `{"status":"REJECTED","code":"CSV_VERSION_RESPONSE_INVALID"}`
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": {"120"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	client.csvTokens = map[string]*ClientCredentialsTokenSource{req.CapabilityID: {client: &http.Client{Transport: transport}, token: "fixture", expiresAt: time.Now().Add(time.Hour), clock: time.Now}}
	for _, args := range []string{create, read, strings.Replace(create, ":1,", ":9007199254740991,", 1)} {
		req.Arguments = []byte(args)
		r, err := client.Execute(t.Context(), req, time.Second)
		if err != nil || r.Status != 200 || string(r.Body) != pending {
			t.Fatal("selection", err, r.Status)
		}
	}
	for _, status = range []int{408, 425, 429, 500, 502, 503, 599} {
		r, err := client.Execute(t.Context(), req, time.Second)
		if err != nil || r.Status != status || len(r.Body) > 0 || r.RetryAfter != "120" {
			t.Fatal("status order", err, r.Status)
		}
	}
	before := calls
	bad := []string{"{}", read + read, `{"selectionRef":null}`, `{"selectionRef":"invalid"}`, strings.Replace(read, "{", `{"name":"private",`, 1), strings.Replace(read, "{", `{"selectionRef":null,`, 1), strings.Replace(read, "selectionRef", "SelectionRef", 1), strings.Replace(create, strings.Repeat("a", 64), strings.Repeat("A", 64), 1), strings.Replace(create, "0021", "oops", 1), strings.Replace(create, "commandKey", "other", 1), strings.Replace(create, "{", `{"tenant":"other",`, 1)}
	for _, n := range []string{"0", "-1", "1.0", `"1"`, "null", "9007199254740992"} {
		bad = append(bad, strings.Replace(create, ":1,", ":"+n+",", 1))
	}
	for _, args := range bad {
		req.Arguments = []byte(args)
		if _, err := client.Execute(t.Context(), req, time.Second); err == nil || calls != before {
			t.Fatal("sent invalid request")
		}
	}
	t.Setenv(manifest.CSVVersionSetting, "false")
	req.Arguments = []byte(create)
	if _, err := client.Execute(t.Context(), req, time.Second); err == nil || calls != before {
		t.Fatal("disabled route")
	}
}
