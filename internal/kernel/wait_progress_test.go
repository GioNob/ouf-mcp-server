package kernel

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync/atomic"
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

func TestWaitConcurrentFileReaders(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		s, err := newWorkflowServer(nil, snapshot, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		const read = "source.file.preview"
		const id = "11111111-1111-4111-8111-111111111111"
		type obj = nextstep.Object
		args := obj{"assetId": id, "jobId": id}
		var reads atomic.Int32
		for _, c := range snapshot.ToolEligible() {
			if c.ToolName != read {
				continue
			}
			var schema jsonschema.Schema
			if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
				t.Fatal(err)
			}
			input, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			s.tools[read] = registeredTool{capability: c, input: input, run: func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				reads.Add(1)
				return &mcp.CallToolResult{StructuredContent: obj{"assetId": id, "jobId": id, "status": "RUNNING", "Retry-After": "90"}}, nil
			}}
		}
		var req mcp.CallToolRequest
		if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), &req); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		done := make(chan *mcp.CallToolResult, 100)
		for n := range 100 {
			ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{PrincipalID: strconv.Itoa(n), TenantID: "tenant", Delegation: "fixture-proof"}})
			next := s.evaluateNext(s.engine(ctx), s.tools[read].capability, args, obj{"assetId": id, "jobId": id, "status": "RUNNING"}, false, false)
			token := next["arguments"].(obj)["waitRef"].(string)
			go func() { done <- s.wait(ctx, &req, token) }()
		}
		synctest.Wait()
		active := func() int {
			s.waits.mu.Lock()
			defer s.waits.mu.Unlock()
			return s.waits.total
		}
		if n := active(); n != 100 {
			t.Errorf("active waits %d", n)
		}
		for range 100 {
			r := <-done
			body := ownerObject(r)
			next, _ := body["next"].(obj)
			if r.IsError || body["changed"] != false || next["action"] != "POLL" || time.Since(start) != 45*time.Second {
				t.Fatalf("wait returned at %s: %v %v", time.Since(start), body["changed"], next["reasonCode"])
			}
		}
		if n := active(); n != 0 || reads.Load() != 100 {
			t.Error("remaining waits, reads", n, reads.Load())
		}
	})
}

func TestWaitProgress(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"nine", "message", "reason", "human", "timeout", "cancel", "long", "shared", "status", "expiry", "short"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const read = "source.analysis.read"
				type obj = nextstep.Object
				id := strings.Repeat("a", 64)
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{PrincipalID: "reader", TenantID: "tenant", Delegation: "fixture-proof"}}))
				defer cancel()
				s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
				if err != nil {
					t.Fatal(err)
				}
				for _, cap := range snapshot.ToolEligible() {
					if cap.ToolName == read {
						registerAnalysisTool(s, cap, snapshot, nil)
					}
				}
				var reads, charges atomic.Int32
				s.waits.charge = func(context.Context, orchestration.Identity) error { charges.Add(1); return nil }
				start := time.Now()
				poll := func(delay time.Duration) obj {
					e := s.engine(ctx)
					if name == "status" {
						return e.BatchStatusNext(id, nextstep.AnalysisRunning, time.Time{})
					}
					e.SavedObservation = func(string, obj) (orchestration.OwnerObservation, error) {
						return orchestration.OwnerObservation{Due: time.Now().Add(delay)}, nil
					}
					next := e.BatchPageNext(obj{"analysisId": id, "view": "TABLE_DRAFT"}, false)
					next["userMessage"] = "Preparo le proposte."
					return next
				}
				first := poll(3 * time.Second)
				if name == "short" {
					ctx = context.WithValue(ctx, responseDeadlineKey{}, func(time.Time) error { return context.DeadlineExceeded })
				}
				s.waits.signer.BindPollMessage(waitBinding(ctx), first)
				token := first["arguments"].(obj)["waitRef"].(string)
				if name == "expiry" {
					ref, err := s.waits.signer.Open(token, waitBinding(ctx))
					if err != nil {
						t.Fatal(err)
					}
					first = s.waits.signer.Postpone(waitBinding(ctx), ref, start.Add(3*time.Second), start.Add(4*time.Second))
					token = first["arguments"].(obj)["waitRef"].(string)
				}
				tool := s.tools[read]
				tool.run = func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					n := reads.Add(1)
					if name == "shared" {
						time.Sleep(time.Second)
					}
					next := poll(3 * time.Second)
					switch name {
					case "reason":
						next = s.engine(ctx).BatchStatusNext(id, nextstep.AnalysisRunning, time.Time{})
						next["userMessage"] = first["userMessage"]
					case "message", "status":
						next["userMessage"] = "Una novità."
					case "human":
						next = s.waits.signer.TableReview(waitBinding(ctx), id, 1, "DRAFT", "https://fixture.invalid/review", start.Add(time.Hour))
					case "long":
						due, valid := orchestration.OwnerDue(obj{"Retry-After": "90"}, time.Now(), time.Time{}, "")
						if !valid {
							t.Error("invalid Retry-After")
						}
						next = poll(time.Until(due))
					case "nine", "shared":
						if n == 10 {
							next = nextstep.BatchBlock("FINISHED")
						}
					}
					return localBatchResult(obj{"analysisId": id, "mode": analysis.BatchMode, "phase": "DRAFT", "revision": n}, next), nil
				}
				s.tools[read] = tool
				var req mcp.CallToolRequest
				if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), &req); err != nil {
					t.Fatal(err)
				}
				calls := 1
				if name == "shared" {
					calls = 2
				}
				if name == "cancel" {
					time.AfterFunc(4*time.Second, cancel)
				}
				done := make(chan *mcp.CallToolResult, calls)
				for range calls {
					go func() { done <- s.wait(ctx, &req, token) }()
				}
				for range calls {
					result := <-done
					body := ownerObject(result)
					next, _ := body["next"].(obj)
					elapsed := time.Since(start)
					switch name {
					case "reason":
						if next["reasonCode"] != nextstep.AnalysisRunning || reads.Load() != 1 {
							t.Error("reason", elapsed)
						}
					case "expiry":
						if elapsed != 4*time.Second || reads.Load() != 1 || next["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
							t.Error("signed cutoff", elapsed, reads.Load())
						}
					case "short":
						if elapsed != 10*time.Second || body["changed"] != false || next["action"] != "POLL" {
							t.Error("short window", elapsed)
						}
					case "cancel":
						if !result.IsError || elapsed != 4*time.Second || reads.Load() != 1 {
							t.Error("cancellation", elapsed, reads.Load())
						}
					case "timeout", "long":
						if result.IsError || elapsed != 45*time.Second || body["changed"] != false || next["action"] != "POLL" || next["userMessage"] != first["userMessage"] {
							t.Error("window", elapsed, body["changed"], next["action"])
						}
						if name == "long" && (reads.Load() != 1 || next["pollAfterSeconds"] != json.Number("48")) {
							t.Error("owner delay", reads.Load(), next["pollAfterSeconds"])
						}
					case "message", "status":
						if next["userMessage"] != "Una novità." || reads.Load() != 1 {
							t.Error("message", elapsed, reads.Load())
						}
					case "human":
						if next["action"] != "WAIT_FOR_HUMAN" || reads.Load() != 1 {
							t.Error("human", elapsed)
						}
					default:
						if reads.Load() != 10 || next["action"] != "BLOCKED" || body["changed"] != true {
							t.Error("progress", elapsed, reads.Load(), next["action"])
						}
					}
				}
				if int(charges.Load()) != calls || s.waits.total != 0 {
					t.Error("admission", charges.Load(), s.waits.total)
				}
			})
		})
	}
}
