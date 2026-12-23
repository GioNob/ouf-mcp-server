package kernel

import (
	"encoding/json"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func enableCodelist255(t *testing.T) {
	t.Helper()
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_ENABLED", "true")
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_V2_ENABLED", "true")
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "true")
}
func TestCodelistV34V35(t *testing.T) {
	enableCodelist255(t)
	const private = "ZZ_PRIVATE_173"
	sample := json.RawMessage(`"ZZ_PRIVATE_173"`)
	item := analysis.TableItem{Name: "f1", Examples: []json.RawMessage{sample}, EvidenceRefs: []string{private},
		Disposition: analysis.TableDisposition{Reason: private, Proposal: sample, Preferred: &analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Evidence: []json.RawMessage{sample}, Gaps: []json.RawMessage{sample}}}}}
	draft := analysis.TableDraft{Items: []analysis.TableItem{item}}
	obs := nextstep.Object{"columns": []any{nextstep.Object{"name": "f1", "distinctCount": 2, "enum": []any{private}, "distinctValuesCursor": private, "description": private}}, "observation": nextstep.Object{"status": "unresolved", "original": private, "value": private}, "counterexample": private}
	obs["history"] = nextstep.Object{"valueMaps": []any{private}, "readerProofs": private, "localMap": private, "model": nextstep.Object{"data": private}, "evidenceRefs": []any{private}, "disposition": nextstep.Object{"reason": private, "proposal": private, "preferred": nextstep.Object{"evidence": []any{private}}}}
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

func TestCodelistCachedFragments(t *testing.T) {
	enableCodelist255(t)
	for _, key := range []string{"detail", "tableDetail"} {
		page := nextstep.Object{key: nextstep.Object{"field": "examples", "text": "PRIVATE_FRAGMENT"}, "nextCursor": "OLD_CURSOR"}
		result := &mcp.CallToolResult{StructuredContent: nextstep.Object{"observation": page}}
		projectCachedChat(result)
		wire, err := json.Marshal(result)
		if err != nil || strings.Contains(string(wire), "PRIVATE_FRAGMENT") || strings.Contains(string(wire), "OLD_CURSOR") {
			t.Errorf("%s: %s %v", key, wire, err)
		}
	}
}

func TestCodelistCachedPlainText(t *testing.T) {
	enableCodelist255(t)
	result := &mcp.CallToolResult{StructuredContent: nextstep.Object{"count": 3}, Content: []mcp.Content{&mcp.TextContent{Text: "PRIVATE_TEXT"}}}
	projectCachedChat(result)
	if len(result.Content) != 1 || result.Content[0].(*mcp.TextContent).Text != `{"count":3}` {
		t.Fatal("cached text was not rebuilt")
	}
}

func TestChat255i(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	if len(s.tools) == 0 {
		t.Fatal("empty registry")
	}
	for _, raw := range []string{
		`{"Status":422,"Code":"INVALID_VALUE","Detail":"SECRET","mEsSaGe":"SECRET","Title":"SECRET","extra":"SECRET"}`,
		`{"status":422,"code":"SECRET","reasonCode":"SECRET","detail":"SECRET","future":"SECRET"}`,
		`{"items":[{"diagnostics":[{"actual":{"eRrOr":"SECRET","TITLE":"SECRET"}}],"nested":[{"MESSAGE":"SECRET","detail":"SECRET","code":"SECRET"}]}]}`,
	} {
		for name, tool := range s.tools {
			r := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: raw}}}
			wait := &mcp.CallToolResult{StructuredContent: nextstep.Object{"observation": ownerObject(r)}}
			projectCachedChat(wait)
			out := s.decorate(t.Context(), tool, nextstep.Object{}, r)
			for _, v := range []any{out.Content, out.StructuredContent, wait.Content, wait.StructuredContent} {
				b, err := json.Marshal(v)
				if err != nil || strings.Contains(string(b), "SECRET") {
					t.Errorf("%s leaked", name)
					break
				}
			}
		}
	}
}
