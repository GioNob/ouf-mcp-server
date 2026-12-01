package kernel

import (
	"log/slog"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestPredecessorReturnSourceAPIRead(t *testing.T) {
	dsn := os.Getenv("MCP_PREDECESSOR_SOURCE_API_DATABASE_URL")
	if dsn == "" {
		t.Skip("MCP_PREDECESSOR_SOURCE_API_DATABASE_URL required")
	}
	ctx := t.Context()
	store, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var role string
	if err := store.Pool().QueryRow(ctx, "select current_user").Scan(&role); err != nil || role != "mcp_app" {
		t.Fatalf("expected the runtime database role, got %q: %v", role, err)
	}

	const tool, capability = "source.api.read", "ouf.source.api.read"
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range snapshot.Capabilities {
		if c.ToolName == tool {
			// Publish only to this test server, using the candidate's real handler.
			snapshot.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := snapshot.CanonicalPayload()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureManifest(ctx, sum, snapshot.Version, "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	profile := uuid.NewString()
	fixture := &apiFixture{t: t, origins: map[string]railObject{profile: {"bindingRef": "gateway://sources/fixture", "collection": "fixture"}}}
	upstream := httptest.NewTLSServer(fixture)
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	service := &orchestration.Service{Admission: store, Auth: apiOnlyAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := handlerWithManifest(slog.Default(), service, nil, false, "", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	identity := analysis.Scope{Service: "ouf-chatgpt", Principal: "d080-source-api", Tenant: uuid.NewString()}
	server := httptest.NewTestServer(t, governedTestHandler(handler, identity, capability))
	session := connectRevisionSession(t, server.URL, server.Client())
	result, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: tool, Arguments: railObject{"view": "UNIT", "profileId": profile, "unitRef": "collection:0"},
	})
	if err != nil || result.IsError || ownerObject(result)["profileId"] != profile {
		t.Fatalf("Source API read and reconciliation with mcp_app failed: %v %v", result, err)
	}
	var settled, budgets int
	err = store.Pool().QueryRow(ctx, `
		select (select count(*) from ouf_mcp.tool_attempt a join ouf_mcp.budget_reservation r using (attempt_id)
		        where a.tenant_id=$1 and a.capability_id=$2 and a.state='SUCCEEDED'
		          and r.state='RECONCILED' and r.actual_tool_calls=1),
		       (select count(*) from ouf_mcp.source_api_read_budget where tenant_id=$1)`,
		identity.Tenant, capability).Scan(&settled, &budgets)
	if err != nil || settled != 1 || budgets != 0 {
		t.Fatalf("expected one reconciled Source API read and no retained read budget, got %d and %d: %v", settled, budgets, err)
	}
}
