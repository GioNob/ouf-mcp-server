package kernel

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
)

// A temporary owner refusal must not turn a ready analysis into a block.
func TestTransientStatusWaitKeepsTheProjectedStep(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	const read = "source.analysis.read"
	id := strings.Repeat("a", 64)
	for _, c := range []struct {
		phase string
		next  func(nextstep.Engine) nextstep.Object
	}{
		{"CLASS_CHOICE", func(nextstep.Engine) nextstep.Object {
			return nextstep.ManualBlock("TABLE_ROW_CLASS_REQUIRED", "Scegli la classe.", "AGENT")
		}},
		{"DRAFT", func(e nextstep.Engine) nextstep.Object { return e.BatchPageNext(tableReadArgs(id), false) }},
		{"DRAFT", func(e nextstep.Engine) nextstep.Object {
			d := vocabularyDraft(t)
			d.AnalysisID, d.Revision, d.ProposalKey = id, 1, "key"
			return e.CSVDecision(d)
		}},
		{"DISCOVERY", func(e nextstep.Engine) nextstep.Object {
			return e.BatchStatusNext(id, nextstep.AnalysisRunning, time.Time{})
		}},
		{"HELD", func(nextstep.Engine) nextstep.Object { return nextstep.BatchBlock("RETRY_BUDGET_EXHAUSTED") }},
	} {
		t.Run(c.phase, func(t *testing.T) {
			if c.phase == "DRAFT" {
				enableCodelist255(t)
			}
			synctest.Test(t, func(t *testing.T) {
				ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{
					Identity: orchestration.Identity{PrincipalID: "reader", TenantID: "tenant", Delegation: "fixture-proof"}})
				s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
				if err != nil {
					t.Fatal(err)
				}
				for _, cap := range snapshot.ToolEligible() {
					if cap.ToolName == read {
						registerAnalysisTool(s, cap, snapshot, nil)
					}
				}
				tool := s.tools[read]
				want := c.next(s.engine(ctx))
				scope := "ANALYSIS"
				if c.phase == "DRAFT" {
					// STATUS returned a model even though next reads TABLE_DRAFT.
					scope = "ROW_MODEL"
				} else if c.phase == "CLASS_CHOICE" {
					scope = "TABLE_DRAFT"
				}
				tool.run = func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode, "phase": c.phase, "revision": 1,
						"revisionScope": scope, "counts": nextstep.Object{}, "tableDraft": nextstep.Object{}}, c.next(s.engine(ctx))), nil
				}
				s.tools[read] = tool
				s.waits.charge = func(context.Context, orchestration.Identity) error { return nil }
				wait := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Clock: time.Now, Backoff: 5 * time.Second,
					Result: orchestration.Result{Observation: orchestration.ObserveOwner(attemptledger.Response(503, "ANALYSIS_CLOCK_UNVERIFIED", "5"), nil, time.Now())}})
				step := s.engine(ctx).TableReadWait(id, wait)
				args, _ := step["arguments"].(nextstep.Object)
				token, _ := args["waitRef"].(string)
				if step["tool"] != "ouf.wait" || token == "" {
					t.Fatal("no wait", step)
				}
				req := &mcp.CallToolRequest{}
				if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), req); err != nil {
					t.Fatal(err)
				}
				result := s.wait(ctx, req, token)
				obs, _ := ownerObject(result)["observation"].(nextstep.Object)
				if obs["revisionScope"] != scope || obs["revision"] == nil {
					t.Fatal("lost revision scope", obs)
				}
				got, _ := ownerObject(result)["next"].(nextstep.Object)
				if c.phase == "CLASS_CHOICE" {
					want = s.engine(ctx).BatchPageNext(tableReadArgs(id), false)
				}
				if want["reasonCode"] == "CSV_PLAN_REQUIRED" && (got["userMessage"] != want["userMessage"] || !strings.Contains(want["userMessage"].(string), "Materiali")) {
					t.Fatal("lost offer after wait", got)
				}
				if result.IsError || got["action"] != want["action"] || got["reasonCode"] != want["reasonCode"] || got["tool"] != want["tool"] ||
					got["tool"] == read && !reflect.DeepEqual(got["arguments"], want["arguments"]) {
					t.Fatal("ready analysis lost its step", got, want)
				}
			})
		})
	}
}

// The wait for a running analysis also keeps the step chosen by a failed read.
func TestRunningStatusWaitKeepsTheStepOfAnError(t *testing.T) {
	for _, enabled := range []string{"true", "false"} {
		t.Run(enabled, func(t *testing.T) {
			t.Setenv(manifest.RowModelSetting, enabled)
			t.Setenv(manifest.RowModelV2Setting, enabled)
			snapshot, err := manifest.Load()
			if err != nil {
				t.Fatal(err)
			}
			const read = "source.analysis.read"
			id := strings.Repeat("a", 64)
			synctest.Test(t, func(t *testing.T) {
				ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{
					Identity: orchestration.Identity{PrincipalID: "reader", TenantID: "tenant", Delegation: "fixture-proof"}})
				s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
				if err != nil {
					t.Fatal(err)
				}
				for _, cap := range snapshot.ToolEligible() {
					if cap.ToolName == read {
						registerAnalysisTool(s, cap, snapshot, nil)
					}
				}
				tool := s.tools[read]
				tool.run = func(readCtx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					if attempt := s.engine(readCtx).RetryAttempt; attempt != 0 {
						t.Errorf("a successful running status counted as %d failed reads", attempt)
					}
					return s.tableMCPError(ctx, id, analysis.ErrConflict), nil
				}
				s.tools[read] = tool
				s.waits.charge = func(context.Context, orchestration.Identity) error { return nil }
				step := s.engine(ctx).BatchStatusNext(id, nextstep.AnalysisRunning, time.Time{})
				args, _ := step["arguments"].(nextstep.Object)
				token, _ := args["waitRef"].(string)
				if token == "" {
					t.Fatal("no wait", step)
				}
				req := &mcp.CallToolRequest{}
				if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), req); err != nil {
					t.Fatal(err)
				}
				got, _ := ownerObject(s.wait(ctx, req, token))["next"].(nextstep.Object)
				want := s.engine(ctx).BatchPageNext(tableReadArgs(id), true)
				if enabled == "false" {
					// With the new path off, the answer is the one given before.
					body := ownerObject(s.tableMCPError(ctx, id, analysis.ErrConflict))
					want = s.engine(ctx).BatchNext(read, nextstep.Object{"analysisId": id, "view": "STATUS"}, body, true)
				}
				if got["action"] != want["action"] || got["reasonCode"] != want["reasonCode"] || got["tool"] != want["tool"] {
					t.Fatal("wrong step after a failed read", got, want)
				}
			})
		})
	}
}
