package kernel

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type analysisSDKStore struct {
	statusAdmission
	plans int
}

func (s *analysisSDKStore) PlanAnalysis(_ context.Context, p analysis.Plan) (analysis.View, error) {
	s.plans++
	b, covered, done := analysis.Calculate(p.Tasks)
	return analysis.View{ID: p.ID, Profile: p.Profile, Budget: b, Tasks: p.Tasks, CoveredColumns: covered, EvidenceColumns: done}, nil
}
func (*analysisSDKStore) ReadAnalysis(context.Context, analysis.Scope, string, string, int, int) (analysis.View, error) {
	return analysis.View{}, analysis.ErrScope
}
func (*analysisSDKStore) ReadAnalysisTask(context.Context, analysis.Scope, string, string, string) (analysis.Task, error) {
	return analysis.Task{}, analysis.ErrScope
}
func (*analysisSDKStore) ClaimAnalysisTask(context.Context, analysis.Scope, string, string, string) (analysis.Task, error) {
	return analysis.Task{}, analysis.ErrScope
}
func (*analysisSDKStore) FinishAnalysisTask(context.Context, analysis.Scope, string, string, string, analysis.Finish) (analysis.Task, error) {
	return analysis.Task{}, analysis.ErrScope
}
func (*analysisSDKStore) ReadAnalysisSuccessor(context.Context, analysis.Scope, string, string, analysis.Task) (*analysis.TaskResume, error) {
	return nil, analysis.ErrScope
}

type analysisSDKAuth struct{}

func (analysisSDKAuth) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "fixture"}, nil
}

type analysisSDKGateway struct {
	asset, profile string
	calls          int
}

func (g *analysisSDKGateway) Execute(_ context.Context, r orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	g.calls++
	var page struct{ Offset, Limit int }
	if err := json.Unmarshal(r.Arguments, &page); err != nil {
		return orchestration.GatewayResponse{}, err
	}
	columns := make([]map[string]any, min(page.Limit, 1024-page.Offset))
	for i := range columns {
		columns[i] = map[string]any{"name": "tipologia", "ordinal": page.Offset + i}
	}
	end := page.Offset + len(columns)
	body, _ := json.Marshal(map[string]any{"assetId": g.asset, "profileId": g.profile, "profileVersion": 1, "columnCount": 1024, "schemaHash": "sha256:" + strings.Repeat("a", 64), "view": "COLUMNS", "offset": page.Offset, "nextOffset": end, "hasMore": end < 1024, "columns": columns})
	return orchestration.GatewayResponse{Status: 200, Body: body}, nil
}
func TestProfileAnalysisSDKClosedInputAndAuthoritativeProfile(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_RUN_ENABLED", "false")
	snapshot, e := manifest.Load()
	if e != nil {
		t.Fatal(e)
	}
	cap, ok := analysis.Find(snapshot, "source.analysis.plan")
	if !ok || cap.PublicationState != "ACTIVE" {
		t.Fatal("analysis tool not published")
	}
	store := &analysisSDKStore{}
	gateway := &analysisSDKGateway{asset: uuid.NewString(), profile: uuid.NewString()}
	service := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: store, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, e := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), service, "https://example.test/trusted-human/managed-files/")
	if e != nil {
		t.Fatal(e)
	}
	transport := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k, v := range map[string]string{"X-OUF-Delegation": "opaque-proof", "X-OUF-Gateway-Verified": "true", "X-OUF-Service-Principal": "mcp", "X-OUF-Principal-ID": "analyst", "X-OUF-Tenant-ID": "tenant", "X-OUF-Actor-Type": "HUMAN", "X-OUF-Authentication-Context-Ref": "1"} {
			r.Header.Set(k, v)
		}
		handler.ServeHTTP(w, r)
	}))
	defer transport.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, e := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: transport.URL}, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer session.Close()
	// MCP-50U-12: the inactive branch accepts a client-generated key and
	// returns an observable stop before any profile read, admission or issue.
	off, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: cap.ToolName,
		Arguments: map[string]any{"mode": "ALL_COLUMNS", "commandKey": uuid.NewString(), "assetId": gateway.asset, "profileId": gateway.profile}})
	if err != nil || !off.IsError || ownerObject(off)["code"] != "ANALYSIS_EXECUTOR_DISABLED" || gateway.calls != 0 || store.plans != 0 {
		t.Fatal(off, err, gateway.calls, store.plans)
	}
	args := map[string]any{"assetId": gateway.asset, "profileId": gateway.profile, "expectedRevision": 0, "work": []any{map[string]any{"tool": "semantic.search", "arguments": map[string]any{"q": "tipologia", "type": "PROPERTY"}, "columns": []int{1023}}}}
	result, e := session.CallTool(context.Background(), &mcp.CallToolParams{Name: cap.ToolName, Arguments: args})
	if e != nil || result.IsError || store.plans != 1 || gateway.calls != 8 {
		t.Fatal(result, e, store.plans, gateway.calls)
	}
	var view analysis.View
	if json.Unmarshal([]byte(result.Content[0].(*mcp.TextContent).Text), &view) != nil || view.Profile.ColumnCount != 1024 || view.Budget.PlannedCalls != 1 {
		t.Fatal(view)
	}
	args["columnCount"] = 999999
	result, e = session.CallTool(context.Background(), &mcp.CallToolParams{Name: cap.ToolName, Arguments: args})
	if e == nil && !result.IsError {
		t.Fatal("accepted caller count")
	}
	if gateway.calls != 8 || store.plans != 1 {
		t.Fatal("invalid input reached owner")
	}
}
