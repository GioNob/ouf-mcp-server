package kernel

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func checkAssessmentPathCorrection(t *testing.T, ctx context.Context, server *workflowServer, id string) {
	in := analysis.TableAssessInput{AnalysisID: id, ExpectedRevision: 1, Candidate: analysis.TableCandidateRef{TermRef: "revision"}}
	in.Target.SubjectRef = "https://example.org/class"
	in.Target.Path = []string{"https://example.org/property@private"}
	in.Target.Transform = analysis.TableTransform{ID: "IDENTITY", Version: 1, Args: []byte("{}")}
	raw, _ := json.Marshal(in)
	result, err := server.tools[analysis.TableAssess].run(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
	if err != nil || !result.IsError {
		t.Fatal(err)
	}
	step, _ := result.Meta[batchNextMeta].(nextstep.Object)
	msg, _ := step["userMessage"].(string)
	wire, _ := json.Marshal([]any{result, step})
	if step["actor"] != "AGENT" || step["alternatives"].([]nextstep.Object)[0]["tool"] != analysis.TableAssess || !strings.Contains(msg, "target.path") || strings.Contains(string(wire), "private") || !strings.Contains(msg, "Ripeti") {
		t.Fatal(step)
	}
	raw, _ = json.Marshal(map[string]any{"analysisId": id, "expectedRevision": 1, "target": map[string]any{"ordinal": 999, "targetRef": strings.Repeat("a", 64)}})
	result, err = server.tools[analysis.TableAssess].run(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
	if err != nil {
		t.Fatal(err)
	}
	step, _ = result.Meta[batchNextMeta].(nextstep.Object)
	msg, _ = step["userMessage"].(string)
	if !strings.Contains(msg, "target.ordinal") || strings.Contains(msg, "target.subjectRef") {
		t.Fatal(step)
	}
}
