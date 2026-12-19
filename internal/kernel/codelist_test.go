package kernel

import (
	"encoding/json"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestCodelistV34V35(t *testing.T) {
	const private = "ZZ_PRIVATE_173"
	sample := json.RawMessage(`"ZZ_PRIVATE_173"`)
	item := analysis.TableItem{Name: "f1", Examples: []json.RawMessage{sample}, EvidenceRefs: []string{private},
		Disposition: analysis.TableDisposition{Reason: private, Proposal: sample, Preferred: &analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Evidence: []json.RawMessage{sample}, Gaps: []json.RawMessage{sample}}}}}
	draft := analysis.TableDraft{Items: []analysis.TableItem{item}}
	obs := nextstep.Object{"columns": []any{nextstep.Object{"name": "f1", "distinctCount": 2, "enum": []any{private}, "distinctValuesCursor": private, "description": private}}, "observation": nextstep.Object{"status": "unresolved", "original": private, "value": private}, "counterexample": private}
	snapshot := &mcp.CallToolResult{StructuredContent: obs, Content: []mcp.Content{&mcp.TextContent{Text: private}}}
	projectCachedChat(snapshot)
	chatProjection(obs)
	wire, err := json.Marshal([]any{tableBody(draft), chatTableItem(item), obs, snapshot})
	if err != nil || strings.Contains(string(wire), private) || !strings.Contains(string(wire), "distinctCount") {
		t.Fatal(string(wire), err)
	}
	if len(draft.Items[0].Disposition.Preferred.Evidence) != 1 {
		t.Fatal("checkpoint mutated")
	}
}
