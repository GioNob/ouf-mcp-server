package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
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
	body, _ := json.Marshal(map[string]any{"assetId": g.asset, "profileId": g.profile, "profileVersion": 1, "columnCount": 1024, "schemaHash": "sha256:" + strings.Repeat("a", 64), "view": "COLUMNS", "headerConfirmed": true, "offset": page.Offset, "nextOffset": end, "hasMore": end < 1024, "columns": columns})
	return orchestration.GatewayResponse{Status: 200, Body: body}, nil
}
func TestProfileAnalysisSDKClosedInputAndAuthoritativeProfile(t *testing.T) {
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

type replanPageStore struct {
	analysisSDKStore
	view analysis.View
}

func (s *replanPageStore) AnalysisProfile(context.Context, analysis.Scope, string, string) (analysis.Profile, error) {
	return s.view.Profile, nil
}

func (s *replanPageStore) ReadAnalysis(_ context.Context, _ analysis.Scope, _, _ string, offset, limit int) (analysis.View, error) {
	return s.page(offset, limit), nil
}

func (s *replanPageStore) ReplanAnalysis(context.Context, analysis.ReplanCommand, func(*analysis.Plan, []analysis.Task) error) (analysis.View, error) {
	return s.page(0, 128), nil
}

func (s *replanPageStore) page(offset, limit int) analysis.View {
	v := s.view
	end := min(offset+limit, len(v.Tasks))
	v.Tasks, v.Offset, v.HasMore = v.Tasks[offset:end], offset, end < len(v.Tasks)
	return v
}

func TestAnalysisReplanFirstPage(t *testing.T) {
	const plan, read = "source.analysis.plan", "source.analysis.read"
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "analyst", Tenant: "tenant-a"}
	profile := analysis.Profile{AssetID: uuid.NewString(), ProfileID: uuid.NewString(), Version: 1,
		SchemaHash: "sha256:" + strings.Repeat("a", 64), ColumnCount: 32}
	id := analysis.AnalysisID(scope, profile)
	for _, tc := range []struct{ total, completed int }{{1, 0}, {64, 0}, {64, 60}, {136, 128}} {
		t.Run(fmt.Sprintf("%d-of-%d-completed", tc.completed, tc.total), func(t *testing.T) {
			tasks := make([]analysis.Task, tc.total)
			for n := range tasks {
				// Store view queries omit the persisted arguments and owner key.
				tasks[n] = analysis.Task{ID: analysis.Digest(n), State: "READY",
					Work: analysis.Work{Tool: "semantic.discovery.request", Columns: []int{n % profile.ColumnCount}}}
				if n < tc.completed {
					tasks[n].State = "SUCCEEDED"
				}
			}
			budget, covered, complete := analysis.Calculate(tasks)
			store := &replanPageStore{view: analysis.View{ID: id, Profile: profile, Revision: 2,
				Tasks: tasks, Budget: budget, CoveredColumns: covered, EvidenceColumns: complete}}
			service := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: store,
				Gateway: &analysisSDKGateway{}, FingerprintKey: make([]byte, 32)}
			session := revisionSessionInProcess(t, service, scope, "ouf.managed-source.preview")
			call := func(name string, args map[string]any) *mcp.CallToolResult {
				t.Helper()
				result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
				if err != nil || result.IsError {
					t.Fatalf("%s: %v %v", name, result, err)
				}
				return result
			}
			result := call(plan, map[string]any{"replanOf": id, "commandKey": uuid.NewString()})
			wire, err := json.Marshal(result)
			if err != nil || len(wire) > 12<<10 {
				t.Fatalf("plan wire size: %d bytes, %v", len(wire), err)
			}
			t.Logf("plan wire size: %d bytes", len(wire))
			first := ownerObject(result)
			page := first["tasks"].([]any)
			legacy := ownerObject(&mcp.CallToolResult{Content: result.Content})
			if first["offset"] != json.Number("0") || first["hasMore"] != (tc.total > 8) || len(page) != min(8, tc.total) ||
				!reflect.DeepEqual(legacy["tasks"], page) || legacy["hasMore"] != first["hasMore"] ||
				legacy["offset"] != first["offset"] || first["budget"].(map[string]any)["completedTasks"] != json.Number(fmt.Sprint(tc.completed)) {
				t.Fatal("incorrect first page", first)
			}
			next := first["next"].(map[string]any)
			args := next["arguments"].(map[string]any)
			if tc.completed < 128 {
				if next["tool"] != "source.analysis.step" || args["taskId"] != tasks[tc.completed].ID {
					t.Fatal("incorrect pending task", next)
				}
			} else if next["tool"] != read || args["offset"] != json.Number("8") {
				t.Fatal("incorrect paging continuation", next)
			}
			checkTasks := func(offset int, items []any) {
				t.Helper()
				for n, item := range items {
					task := item.(map[string]any)
					arguments, hasArguments := task["arguments"]
					_, ownerKey := task["ownerKey"]
					if task["taskId"] != tasks[offset+n].ID || !hasArguments || arguments != nil || ownerKey {
						t.Fatalf("incorrect public task at %d: %v", offset+n, task)
					}
				}
			}
			checkTasks(0, page)
			defaultRead := call(read, map[string]any{"analysisId": id})
			readText := ownerObject(&mcp.CallToolResult{Content: defaultRead.Content})
			readStructured := ownerObject(defaultRead)
			delete(readStructured, "next")
			defaultItems := readText["tasks"].([]any)
			if len(defaultItems) != min(128, tc.total) || !reflect.DeepEqual(readText, readStructured) {
				t.Fatal("incorrect default read page")
			}
			checkTasks(0, defaultItems)
			if tc.total <= 8 && !reflect.DeepEqual(readText, legacy) {
				t.Fatal("default read changed the legacy plan view")
			}
			readPage := func(offset int) map[string]any {
				return ownerObject(call(read, map[string]any{"analysisId": id, "offset": offset, "limit": 8}))
			}
			if !reflect.DeepEqual(readPage(0)["tasks"], page) {
				t.Fatal("plan and read project different tasks")
			}
			offset := len(page)
			for more := first["hasMore"] == true; more; {
				body := readPage(offset)
				items := body["tasks"].([]any)
				if body["offset"] != json.Number(fmt.Sprint(offset)) || len(items) != min(8, tc.total-offset) ||
					body["hasMore"] != (offset+len(items) < tc.total) {
					t.Fatal("incorrect read page", body)
				}
				checkTasks(offset, items)
				offset += len(items)
				more = body["hasMore"] == true
			}
			if offset != tc.total {
				t.Fatalf("read %d of %d tasks", offset, tc.total)
			}
		})
	}
}
