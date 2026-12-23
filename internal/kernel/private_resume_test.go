package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestPrivateAdmissionResume(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	synctest.Test(t, func(t *testing.T) {
		m, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), m, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		c, _ := analysis.Find(m, "semantic.propose")
		w, _ := analysis.Find(m, "ouf.wait")
		s.registerWait(w)
		receipt, _ := analysis.Find(m, "semantic.proposal.read")
		var readSchema jsonschema.Schema
		if err := json.Unmarshal(receipt.InputSchema, &readSchema); err != nil {
			t.Fatal(err)
		}
		s.register(&mcp.Tool{Name: receipt.ToolName, InputSchema: &readSchema}, nil)
		var schema jsonschema.Schema
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile("testdata/value-types/semantic.propose.json")
		var fixture struct{ Arguments nextstep.Object }
		if err != nil || json.Unmarshal(raw, &fixture) != nil {
			t.Fatal("proposal fixture")
		}
		args := fixture.Arguments
		args["artifactType"] = "VALUE_MAP"
		args["rationale"] = nextstep.Object{"sourceColumn": nextstep.Object{"fieldName": "categoria"}}
		entries := make([]map[string]string, 20)
		for i := range entries {
			entries[i] = map[string]string{"code": fmt.Sprintf("CELL-SECRET-%d", i), "concept": "urn:concept:1"}
		}
		args["definition"] = nextstep.Object{"targetVocabulary": "urn:example:vocabulary@00000000-0000-4000-8000-000000000001", "entries": entries, "labels": map[string]string{"it": "Codici"}}
		want, _ := json.Marshal(args)
		calls := 0
		var failure nextstep.Object
		due := time.Now().Add(2 * time.Second)
		s.register(&mcp.Tool{Name: c.ToolName, InputSchema: &schema}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls++
			if string(req.Params.Arguments) != string(want) {
				t.Fatal("changed proposal")
			}
			if calls == 1 {
				return workflowError(nextstep.Object{"code": "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "retryable": true, "retryAfterSeconds": 2, "windowEndsAt": due.Format(time.RFC3339Nano)}), nil
			}
			if time.Now().Before(due) {
				t.Fatal("early dispatch")
			}
			if failure != nil {
				return workflowError(failure), nil
			}
			return workflowError(nextstep.Object{"code": "SEMANTIC_VALUE_MAP_INVALID"}), nil
		})
		ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{PrincipalID: "reader", TenantID: "tenant", Delegation: "fixture"}})
		call := func(tool string, input any) nextstep.Object {
			wire, _ := json.Marshal(nextstep.Object{"params": nextstep.Object{"name": tool, "arguments": input}})
			var req mcp.CallToolRequest
			if err := json.Unmarshal(wire, &req); err != nil {
				t.Fatal(err)
			}
			r, err := s.tools[tool].invoke(ctx, &req)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := json.Marshal(r)
			if strings.Contains(string(raw), "CELL-SECRET") || strings.Contains(string(raw), "resumeArguments") {
				t.Fatal("private input returned")
			}
			return ownerObject(r)
		}
		// A wait issued before enablement may require a client-side copy.
		t.Setenv(manifest.CodelistSetting, "false")
		legacy := s.engine(ctx).Evaluate(c, m.NextPolicies[c.NextPolicy], args, nextstep.Object{"code": "ADMISSION_WINDOW_BUDGET_EXHAUSTED", "retryable": true, "retryAfterSeconds": 72, "windowEndsAt": time.Now().Add(72 * time.Second).Format(time.RFC3339Nano)}, true)
		t.Setenv(manifest.CodelistSetting, "true")
		legacyArgs := legacy["arguments"].(nextstep.Object)
		if legacyArgs["resumeArguments"] == nil {
			t.Fatal("expected legacy fallback")
		}
		renewed := call(w.ToolName, legacyArgs)["next"].(nextstep.Object)["arguments"].(nextstep.Object)
		ref, err := s.waits.signer.Open(renewed["waitRef"].(string), waitBinding(ctx))
		if err != nil || !ref.RestoreArgs(nil) || ref.InputID == "" {
			t.Fatal("legacy retry lost private arguments")
		}
		due = time.Now().Add(2 * time.Second)
		first := call(c.ToolName, args)
		next := first["next"].(nextstep.Object)
		if next["tool"] != "ouf.wait" {
			t.Fatal(first)
		}
		wait := next["arguments"].(nextstep.Object)
		got := call(w.ToolName, wait)
		resume := got["next"].(nextstep.Object)
		if calls != 1 || resume["tool"] != c.ToolName || resume["action"] != "CALL_TOOL" {
			t.Fatal("wait must only return a command reference", calls, got)
		}
		command := resume["arguments"].(nextstep.Object)
		if len(command) != 1 || command["resumeRef"] == nil {
			t.Fatal("missing reference")
		}
		cached := &mcp.CallToolResult{StructuredContent: got}
		projectCachedChat(cached)
		stored := ownerObject(cached)["next"].(nextstep.Object)["arguments"].(nextstep.Object)
		if stored["resumeRef"] != command["resumeRef"] {
			t.Fatal("cached command lost its reference")
		}
		id := command["resumeRef"].(string)
		if _, err := s.waits.signer.ClaimCommand(id, c.ToolName, []byte("other")); err == nil {
			t.Fatal("cross-principal reference")
		}
		if _, err := s.waits.signer.ClaimCommand(id, "source.analysis.step", waitBinding(ctx)); err == nil {
			t.Fatal("cross-tool reference")
		}
		call(c.ToolName, stored)
		if calls != 2 {
			t.Fatal("not resumed")
		}
		call(c.ToolName, command)
		call(w.ToolName, wait)
		if calls != 3 {
			t.Error("lost response must allow the identical keyed command")
		}
		for _, problem := range []nextstep.Object{
			{"code": "OWNER_TIMEOUT"},
			{"code": "BAD_GATEWAY", "status": 502},
			{"code": "RATE_LIMITED", "status": 429, "retryAfterSeconds": 15},
		} {
			failure = problem
			retry := call(c.ToolName, command)["next"].(nextstep.Object)
			if retry["tool"] != w.ToolName {
				t.Fatal(retry)
			}
			if problem["status"] == 429 {
				due = time.Now().Add(15 * time.Second)
			}
			step := call(w.ToolName, retry["arguments"])["next"].(nextstep.Object)
			if step["tool"] != c.ToolName {
				t.Fatal(step)
			}
			failure = nil
			before := calls
			call(c.ToolName, step["arguments"])
			if calls != before+1 {
				t.Fatal("retry lost the command")
			}
		}
		checkRecovery := func() {
			for tool, input := range map[string]any{c.ToolName: command, w.ToolName: wait} {
				next, _ := call(tool, input)["next"].(nextstep.Object)
				read, _ := next["arguments"].(nextstep.Object)
				if next["tool"] != receipt.ToolName || read["commandKey"] != args["commandKey"] {
					t.Errorf("%s recovery: %v", tool, next)
				}
			}
		}
		old := s.waits
		s.waits, err = configuredWait(make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		checkRecovery()
		legacyCommand := call(c.ToolName, nextstep.Object{"resumeRef": strings.Repeat("A", 26)})["next"].(nextstep.Object)
		if legacyCommand["actor"] != "AGENT" || !strings.Contains(fmt.Sprint(legacyCommand["userMessage"]), c.ToolName) {
			t.Fatal(legacyCommand)
		}
		s.waits = old
		time.Sleep(25 * time.Hour)
		checkRecovery()
	})
}

func TestPrivateWireRoutes(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	for _, fresh := range []bool{false, true} {
		for _, key := range []string{"entries", "sampleValues", "cells", "rows", "originalValue"} {
			for _, route := range []string{"arguments", "resumeArguments", "alternatives"} {
				input := nextstep.Object{"definition": nextstep.Object{key: []nextstep.Object{{"code": "CELL-SECRET"}}}}
				next := nextstep.Object{"action": "CALL_TOOL", "tool": "semantic.propose", "arguments": input}
				switch route {
				case "resumeArguments":
					next = nextstep.Object{"action": "POLL", "tool": "ouf.wait", "arguments": nextstep.Object{"waitRef": "signed", "resumeArguments": input}}
				case "alternatives":
					next = nextstep.Object{"action": "BLOCKED", "alternatives": []nextstep.Object{next}}
				}
				out := waitResult(false, nil, next)
				if !fresh {
					out.Meta = nil
				}
				projectCachedChat(out)
				raw, _ := json.Marshal(out)
				if strings.Contains(string(raw), "CELL-SECRET") {
					t.Errorf("fresh=%v %s %s", fresh, route, key)
				}
			}
		}
	}
}
