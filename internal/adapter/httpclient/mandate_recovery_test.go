package httpclient

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

type mandateWireTransport func(*http.Request) *http.Response

func (f mandateWireTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r), nil }
func TestRecoveryWire(t *testing.T) {
	const id = "44444444-4444-4444-8444-444444444444"
	const page = `{"canWrite":false,"truncated":false,"items":[{"id":"` + id + `","assetId":null,"profileId":"` + id + `","expiresAtMs":1234,"generation":1,"version":1}]}`
	route, body, bearer, reply := "mine", "{}", "Bearer fixture", page
	c := BatchMandateClient{endpoint: "https://fixture.invalid" + batchMandatePath, client: &http.Client{Transport: mandateWireTransport(func(r *http.Request) *http.Response {
		raw, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.Path != batchMandatePath+route || r.Header.Get("Authorization") != bearer || r.Header.Get("Content-Type") != "application/json" || string(raw) != body {
			t.Error("wrong route, headers or payload", route)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(reply))}
	})}}
	if p, err := c.Mine(t.Context(), bearer, analysis.MineCursor{}); err != nil || len(p.Items) != 1 {
		t.Fatal(err)
	}
	for _, bad := range []string{strings.Replace(page, "false", "true", 1), strings.Replace(page, "1234", "0", 1), strings.Replace(page, "false", "false,\"canWrite\":false", 1)} {
		reply = bad
		if _, err := c.Mine(t.Context(), bearer, analysis.MineCursor{}); err == nil {
			t.Fatal("unsafe page")
		}
	}
	body = `{"after":"` + id + `","expiry":1234}`
	reply = page
	if _, err := c.Mine(t.Context(), bearer, analysis.MineCursor{After: id, Expiry: 1234}); err == nil {
		t.Fatal("non-advancing page")
	}
	route, body, reply = "revoke", `{"expectedVersion":1,"generation":1,"mandateRef":"`+id+`"}`, `{"state":"REVOKED"}`
	if _, err := c.Revoke(t.Context(), bearer, analysis.BatchMandateView{Ref: id, Generation: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	route, body, bearer = "read", `{"mandateRef":"`+id+`","generation":1,"mandateBinding":"proof"}`, ""
	if _, err := c.Read(t.Context(), analysis.BatchMandateKey{Ref: id, Generation: 1, Binding: "proof"}); err != nil {
		t.Fatal(err)
	}
}
