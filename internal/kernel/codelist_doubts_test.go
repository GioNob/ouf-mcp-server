package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type doubtsFixture struct {
	views  []string
	expert bool
	owner  func(string) (int, any)
}

// The grant names one source and one label, as a role does. The request cannot name either.
func doubtsSession(t *testing.T, f *doubtsFixture, scope string) *mcp.ClientSession {
	t.Helper()
	t.Setenv(manifest.CodelistDoubtsSetting, "true")
	// Doubts only exist with the official lists on: their chat filter must let the counts through.
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistV3Setting, "true")
	now := time.Now().UTC()
	source := &ingestionBundleSource{authorization.ActivePolicyBundle{
		BundleID: "doubts-test", BundleVersion: 1, ActivatedAt: now,
		Bundle: authorization.PolicyBundle{BundleID: "doubts-test", Version: 1, PublishedAt: now,
			Capabilities: []authorization.CapabilityDescriptor{{CapabilityID: doubtsCapability, Operation: "READ", RequiredScope: doubtsCapability, AllowedActors: []string{"HUMAN"}}},
			Grants: []authorization.Grant{{GrantID: "count", CapabilityID: doubtsCapability, TenantID: "tenant-a", SubjectID: "user-a",
				ValidFrom: now.Add(-time.Minute), ValidUntil: now.Add(time.Hour),
				Constraints: &authorization.GrantConstraints{Effect: "ALLOW", ResourceType: "codelist-doubt",
					ResourceAttributes: map[string]string{"sourceRef": "source-a"}, AllowedDataLabels: []string{"INTERNAL"}}}},
		}}}
	if f.expert {
		b := &source.bundle.Bundle
		for id, op := range map[string]string{"codelist.doubt.read": "READ", "codelist.doubt.decide": "COMMAND"} {
			b.Capabilities = append(b.Capabilities, authorization.CapabilityDescriptor{CapabilityID: id, Operation: op, RequiredScope: id, AllowedActors: []string{"HUMAN"}})
			b.Grants = append(b.Grants, authorization.Grant{GrantID: id, CapabilityID: id, TenantID: "tenant-a", SubjectID: "user-a", ValidFrom: now.Add(-time.Minute), ValidUntil: now.Add(time.Hour)})
		}
	}
	cache := authorization.NewCache(source)
	if err := cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	gateway := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in orchestration.GatewayRequest
		var args struct{ View string }
		if r.URL.Path != "/codelist.doubt.count" || json.NewDecoder(r.Body).Decode(&in) != nil || in.CapabilityID != doubtsCapability ||
			in.OperationClass != "READ" || json.Unmarshal(in.Arguments, &args) != nil || r.Header.Get("X-OUF-Delegation") != "fixture-delegation" {
			t.Error("unexpected dispatch", r.URL.Path, string(in.Arguments))
		}
		f.views = append(f.views, args.View)
		status, body := f.owner(args.View)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(gateway.Close)
	endpoint, _ := url.Parse(gateway.URL)
	handler, err := NewGovernedHTTPHandler(nil, &orchestration.Service{RequireDelegation: true, Auth: cache, Admission: &statusAdmission{},
		Gateway:        &httpclient.GatewayClient{Endpoint: endpoint, Client: gateway.Client(), TokenSource: httpclient.StaticTokenSource("fixture-workload")},
		FingerprintKey: make([]byte, 32)})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for key, value := range map[string]string{
			"X-OUF-Gateway-Verified": "true", "X-OUF-Delegation": "fixture-delegation", "X-OUF-Service-Principal": "ouf-chatgpt",
			"X-OUF-Principal-ID": "user-a", "X-OUF-Tenant-ID": "tenant-a", "X-OUF-Actor-Type": "HUMAN",
			"X-OUF-Authentication-Context-Ref": "1", "X-OUF-Token-Issuer": "issuer", "X-OUF-Token-Audience": "ouf-api-gateway", "X-OUF-Granted-Scopes": scope,
		} {
			r.Header.Set(key, value)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	session, err := mcp.NewClient(&mcp.Implementation{Name: "doubts-test", Version: "1"}, nil).
		Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func doubtsOwner(due bool) func(string) (int, any) {
	return func(view string) (int, any) {
		if view == "NOTICE" && !due {
			return 200, railObject{"contract": doubtsContract, "notice": false}
		}
		return 200, railObject{"contract": doubtsContract, "notice": view == "NOTICE", "values": 12, "rows": 340, "sample": "owner-value",
			"columns": []railObject{{"source": "source-a", "column": "stato", "values": 12, "rows": 340, "value": "owner-value", "options": []string{"owner-value"}}}}
	}
}

const doubtsScope = "mcp.connect codelist.doubt.count"

const expertScope = doubtsScope + " codelist.doubt.read codelist.doubt.decide"

func TestDoubtsCountCannotConferDecision(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	for _, tc := range []struct {
		scope  string
		expert bool
	}{
		{doubtsScope, false}, {expertScope, false}, {doubtsScope + " codelist.doubt.read", true}, {doubtsScope + " codelist.doubt.decide", true},
	} {
		session := doubtsSession(t, &doubtsFixture{owner: doubtsOwner(true), expert: tc.expert}, tc.scope)
		for _, view := range []string{"NOTICE", "SUMMARY"} {
			body, n := callSchemaChangeTool(t, session, manifest.CodelistDoubtsTool, railObject{"view": view})
			raw, _ := json.Marshal(body)
			if n["reasonCode"] != "DOUBTS_ASSIGNED" || !strings.Contains(string(raw), "12 valori in 340 righe") || !strings.Contains(string(raw), "responsabile dei vocabolari") || strings.Contains(string(raw), "owner-value") || strings.Contains(string(raw), "trusted-human") || strings.Contains(string(raw), "Puoi decid") {
				t.Fatal(view, n)
			}
		}
	}
}

func TestDoubtsNoticeThenPageOnRequest(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.example.invalid")
	f := &doubtsFixture{owner: doubtsOwner(true), expert: true}
	session := doubtsSession(t, f, expertScope)
	if !strings.Contains(session.InitializeResult().Instructions, manifest.CodelistDoubtsTool) {
		t.Fatal("missing first-interaction instruction")
	}
	const link = "https://ths.example.invalid/trusted-human/codelist-doubts/"
	for _, view := range []string{"NOTICE", "SUMMARY"} {
		body, next := callSchemaChangeTool(t, session, manifest.CodelistDoubtsTool, railObject{"view": view})
		wire, _ := json.Marshal(body)
		if strings.Contains(string(wire), "owner-value") || !strings.Contains(string(wire), "stato") {
			t.Fatal("only counts and titles may reach the chat", string(wire))
		}
		message := next["userMessage"].(string)
		if next["action"] != "DONE" || !strings.Contains(message, "12 valori in 340 righe") || strings.Contains(message, link) != (view == "SUMMARY") {
			t.Fatal("unexpected continuation", view, next)
		}
	}
	if strings.Join(f.views, " ") != "NOTICE SUMMARY" {
		t.Fatal("unexpected owner reads", f.views)
	}
}

func TestDoubtsNoticeIsSilentUnlessDue(t *testing.T) {
	for name, owner := range map[string]func(string) (int, any){
		"already-shown": doubtsOwner(false),
		"owner-denied":  func(string) (int, any) { return 403, railObject{"code": "UDP_AUTHORIZATION_DENIED"} },
		"owner-busy":    func(string) (int, any) { return 503, railObject{"code": "UDP_DOUBTS_UNAVAILABLE"} },
		"invalid":       func(string) (int, any) { return 200, railObject{"notice": true, "values": 1} },
	} {
		t.Run(name, func(t *testing.T) {
			session := doubtsSession(t, &doubtsFixture{owner: owner}, doubtsScope)
			body, next := callSchemaChangeTool(t, session, manifest.CodelistDoubtsTool, railObject{"view": "NOTICE"})
			if next["action"] != "DONE" || next["reasonCode"] != "DOUBTS_NONE" || body["notice"] != false || body["valueCount"] != nil {
				t.Fatal("a notice that is not due must stay silent", body)
			}
		})
	}
	f := &doubtsFixture{owner: doubtsOwner(true)}
	denied, err := doubtsSession(t, f, "mcp.connect").CallTool(t.Context(), &mcp.CallToolParams{Name: manifest.CodelistDoubtsTool, Arguments: railObject{"view": "NOTICE"}})
	if err != nil || !denied.IsError {
		t.Fatal(err)
	}
	next := checkNext(t, nextContract(t), denied)
	if next["reasonCode"] != "SCOPE_MISSING" || len(f.views) != 0 {
		t.Fatal("missing permission must be explicit on a direct call", next)
	}
}

func TestDoubtsSummaryFailuresAndMissingPage(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "")
	_, next := callSchemaChangeTool(t, doubtsSession(t, &doubtsFixture{owner: doubtsOwner(true), expert: true}, expertScope), manifest.CodelistDoubtsTool, railObject{"view": "SUMMARY"})
	if next["reasonCode"] != "DOUBTS_PAGE_UNAVAILABLE" || next["actor"] != "OPERATOR" {
		t.Fatal("a missing page must be explicit", next)
	}
	for scope, owner := range map[string]func(string) (int, any){
		"mcp.connect": doubtsOwner(true),
		doubtsScope: func(string) (int, any) {
			return 200, railObject{"contract": doubtsContract, "notice": false, "values": -1}
		},
	} {
		session := doubtsSession(t, &doubtsFixture{owner: owner}, scope)
		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: manifest.CodelistDoubtsTool, Arguments: railObject{"view": "SUMMARY"}})
		if err != nil || !result.IsError {
			t.Fatal("a requested read must report its failure", scope, err)
		}
	}
}

func TestDoubtsToolIsAbsentWhenOff(t *testing.T) {
	off, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	before, _ := off.Checksum()
	t.Setenv(manifest.CodelistDoubtsSetting, "true")
	on, err := manifest.Load()
	if err != nil || len(on.Capabilities) != len(off.Capabilities)+1 {
		t.Fatal("expected one additional capability", err)
	}
	t.Setenv(manifest.CodelistDoubtsSetting, "")
	again, _ := manifest.Load()
	if after, _ := again.Checksum(); after != before {
		t.Fatal("the switch changed the published baseline")
	}
	for _, c := range again.Capabilities {
		if c.CapabilityID == doubtsCapability {
			t.Fatal("the tool must not exist while off")
		}
	}
}

func TestDoubtsTruncationProjection(t *testing.T) {
	raw := map[string]any{"contract": doubtsContract, "notice": false, "values": float64(300), "rows": float64(500), "columnsTruncated": true, "columns": []any{map[string]any{"values": float64(1), "rows": float64(1), "sample": "SECRET"}}}
	out := projectDoubts(raw, false)
	body, _ := json.Marshal(out)
	if out["columnsTruncated"] != true || strings.Contains(string(body), "SECRET") {
		t.Fatal(string(body))
	}
	raw["columnsTruncated"] = "SECRET"
	if projectDoubts(raw, false) != nil {
		t.Fatal("untyped flag")
	}
}
