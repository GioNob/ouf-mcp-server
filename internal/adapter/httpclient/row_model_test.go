package httpclient

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type rowTransport func(*http.Request) (*http.Response, error)

func TestRowModelManagedEnvelope(t *testing.T) {
	var calls int
	client := GatewayClient{Endpoint: &url.URL{Scheme: "https", Host: "fixture.invalid", Path: "/execute"}, TokenSource: StaticTokenSource("fixture")}
	client.Client = &http.Client{Transport: rowTransport(func(req *http.Request) (*http.Response, error) {
		calls++
		body, err := io.ReadAll(req.Body)
		if err != nil || req.URL.Path != "/execute/managed.file/review-prepare" || req.Header.Get("X-OUF-Delegation") != "fixture" || req.Header.Get("X-OUF-Managed-File-Receipt") != "" ||
			!strings.Contains(string(body), `"rowModelBinding":{"contract":"ouf.row-model.v2"`) || len(body) != 65536 {
			t.Fatal("incorrect private managed request")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})}
	args := json.RawMessage(`{"rowModelBinding":{"contract":"ouf.row-model.v2","batchId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","analysisId":"40cc7fc7-786a-4c7a-89ac-43651d3cc7bf"}}`)
	in := orchestration.GatewayRequest{CapabilityID: "ouf.managed-source.onboarding.review.prepare", Owner: "onboarding", OperationClass: "COMMAND", Arguments: args, Identity: orchestration.Identity{ActorType: "HUMAN", Delegation: "fixture"}}
	body, _ := json.Marshal(in)
	in.AuthorizationDecisionRef = strings.Repeat("x", 65536-len(body))
	if _, err := client.Execute(t.Context(), in, time.Second); err != nil || calls != 1 {
		t.Fatal(err)
	}
	in.AuthorizationDecisionRef += "x"
	if _, err := client.Execute(t.Context(), in, time.Second); err == nil || calls != 1 {
		t.Fatal("oversized review")
	}
	in.AuthorizationDecisionRef = ""
	in.Identity.Delegation = ""
	if _, err := client.Execute(t.Context(), in, time.Second); err == nil || calls != 1 {
		t.Fatal("missing delegation")
	}
}

func (f rowTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRowModelGatewayRoutes(t *testing.T) {
	const root = "/api/internal/v2/onboarding/row-model/"
	for _, tc := range []struct {
		op                      orchestration.RowOperation
		capability, class, path string
	}{
		{orchestration.RowProject, "ouf.source.api.prepare", "COMMAND", root + "project"},
		{orchestration.RowPropose, "ouf.source.api.prepare", "COMMAND", root + "propose"},
		{orchestration.RowRead, "ouf.source.api.read", "READ", root + "read"},
		{orchestration.RowReconcile, "ouf.source.api.read", "READ", root + "reconcile"},
		{orchestration.RowReconcile, "ouf.source.api.prepare", "COMMAND", ""},
		{0, "ouf.source.api.read", "READ", "/execute/source.api/read"},
		{0, "ouf.source.api.prepare", "COMMAND", "/execute/source.api/prepare"},
		{orchestration.RowRead, "ouf.source.api.prepare", "COMMAND", ""},
		{orchestration.RowProject, "ouf.source.api.read", "READ", ""},
	} {
		// Same body on both routes. User-controlled keys cannot select a private POST.
		args := json.RawMessage(`{"view":"ROW_MODEL"}`)
		called := false
		client := GatewayClient{Endpoint: &url.URL{Scheme: "https", Host: "fixture.invalid", Path: "/execute"}, TokenSource: StaticTokenSource("fixture")}
		client.Client = &http.Client{Transport: rowTransport(func(req *http.Request) (*http.Response, error) {
			called = true
			var body map[string]json.RawMessage
			if req.Method != "POST" || req.URL.Path != tc.path || req.URL.Host != client.Endpoint.Host || req.Header.Get("X-OUF-Delegation") != "fixture" ||
				json.NewDecoder(req.Body).Decode(&body) != nil || string(body["Arguments"]) != string(args) || body["RowOperation"] != nil {
				t.Fatalf("invalid envelope on %s", tc.path)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})}
		in := orchestration.GatewayRequest{RowOperation: tc.op, CapabilityID: tc.capability, OperationClass: tc.class, Owner: "onboarding", Arguments: args, Identity: orchestration.Identity{ActorType: "HUMAN", Delegation: "fixture"}}
		_, err := client.Execute(t.Context(), in, time.Second)
		if (err == nil) != (tc.path != "") || called != (tc.path != "") {
			t.Fatalf("route %v: %v", tc, err)
		}
		if tc.op != 0 {
			called = false
			in.Arguments = json.RawMessage(`{"reason":"` + strings.Repeat("x", 65530) + `"}`)
			if _, err = client.Execute(t.Context(), in, time.Second); err == nil || called {
				t.Fatal("oversized envelope")
			}
			in.Arguments = args
			in.Identity.Delegation = ""
			if _, err = client.Execute(t.Context(), in, time.Second); err == nil || called {
				t.Fatal("missing delegation")
			}
		}
	}
}
