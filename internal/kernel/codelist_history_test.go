package kernel

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestProjectedUnit255(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	_, err := projectSchemaPreview([]byte(`{"view":"UNIT","unitRef":"table:0","profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","offset":0,"limit":1}`), []byte(`{"view":"UNIT","origin":{"assetId":"00000000-0000-4000-8000-000000000021"},"profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","profileVersion":1,"unitRef":"table:0","schemaHash":"sha256:d2661e842880c0189eba486270263f5c3c6e30a76c9c22a40fb315ee10d30439","status":"READY","recordModel":"ONE_ROW_ONE_SOURCE_OBJECT","offset":0,"columnCount":1,"columns":[{"ordinal":0,"name":"sigla","dataType":"STRING"}],"hasMore":false}`), false)
	if err != nil {
		t.Fatal(err)
	}
}
func TestHistory255(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	const body = `{"changed":true,"extra":"X-B","observation":{"headerConfirmed":true,"status":"READY","redactedSample":[{"sigla":"X-B"}],"metadata":{"other":"X-B","rowCount":2},"diagnostics":[{"code":"OK","actual":{"note":"X-B"}}],"columns":[{"name":"sigla","secret":"X-B"}],"future":"X-B"}}`
	var data map[string]any
	json.Unmarshal([]byte(body), &data)
	r := &mcp.CallToolResult{StructuredContent: data, Content: []mcp.Content{&mcp.TextContent{Text: body}}}
	projectCachedChat(r)
	for _, other := range []*mcp.CallToolResult{
		{Meta: mcp.Meta{batchResultMeta: true}, StructuredContent: map[string]any{"future": "X-B", "count": 2}},
		{Content: []mcp.Content{&mcp.TextContent{Text: body}}},
	} {
		projectCachedChat(other)
		raw, _ := json.Marshal(other)
		if strings.Contains(string(raw), "X-B") {
			t.Errorf("history %s", raw)
		}
	}
	textOnly := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: body}}}
	projectChatText(textOnly)
	if strings.Contains(textOnly.Content[0].(*mcp.TextContent).Text, "X-B") {
		t.Error("text-only history")
	}
	for _, v := range []any{r.StructuredContent, r.Content} {
		b, _ := json.Marshal(v)
		if strings.Contains(string(b), "X-B") || !strings.Contains(string(b), "sigla") || strings.Contains(string(b), "rowCount") {
			t.Error(string(b))
		}
	}
}

func TestHistoryNext255d(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	id := strings.Repeat("a", 64)
	e := nextstep.Engine{Valid: func(string, nextstep.Object) bool { return true }}
	ref := nextstep.WaitRef{Deadline: "2030-01-01T10:00:00Z", URL: "https://fixture.invalid/review", Decision: "APPROVE_OR_REJECT", Reason: "REVIEW_REQUIRED"}
	steps := []nextstep.Object{ref.Next("signed"), e.ExpiredSummary(id), nextstep.BatchAnalysisDone(), e.ReplanNext(id, "PERMISSION_REQUIRED")}
	ref.Terminal = []string{"READY", "BLOCKED"}
	ref.ArgsHash = "bound"
	ref.Args = nextstep.Object{"analysisId": id, "view": "SUMMARY"}
	steps = append(steps, ref.Next("signed"))
	for _, tool := range []string{"source.analysis.plan", "source.analysis.step", "semantic.discovery.status", "semantic.discovery.candidates"} {
		steps = append(steps, e.SummaryNext(id, "SUMMARY", "", analysis.Summary{Counts: analysis.Counts{Total: 1, Pending: 1}, Hint: analysis.Hint{Tool: tool, TaskID: "task", Header: "sigla", AssetID: "asset", ProfileID: "profile", RequestID: "request"}}))
	}
	steps = append(steps, e.SummaryNext(id, "SUMMARY", "", analysis.Summary{Onboarding: true, Counts: analysis.Counts{Total: 1, Ready: 1}, Hint: analysis.Hint{RequestID: "request", UnitProfileRef: &analysis.UnitProfileRef{UnitRef: "sheet:0", ProfileID: "profile", Version: 1, SchemaHash: "hash"}}}), e.BatchMappingNext(id, nil, nil), e.BatchPageNext(nextstep.Object{"analysisId": id, "view": "SUMMARY", "cursor": "cursor"}, false))
	schema, err := contracts.NextStepSchema()
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Properties struct{ Action struct{ Enum []string } }
	}
	raw, _ := json.Marshal(schema.Schema())
	if json.Unmarshal(raw, &spec) != nil || len(spec.Properties.Action.Enum) == 0 {
		t.Fatal("missing actions")
	}
	for _, action := range spec.Properties.Action.Enum {
		seen := false
		for _, step := range steps {
			seen = seen || step["action"] == action
		}
		if !seen {
			t.Errorf("missing %s", action)
		}
	}
	wire := func(v any) string {
		raw, err := json.Marshal(v)
		var obj any
		if err != nil || json.Unmarshal(raw, &obj) != nil {
			t.Fatal("invalid result")
		}
		b, _ := json.Marshal(obj)
		return string(b)
	}
	for _, step := range steps {
		t.Run(step["action"].(string), func(t *testing.T) {
			for _, cached := range []bool{false, true} {
				body := nextstep.Object{"contract": analysis.SummaryContract, "changeSeq": "8", "analysisId": id, "next": step, "counts": analysis.Counts{Total: 1}, "items": []any{nextstep.Object{"ordinal": 0, "examples": []any{"cell"}, "entries": []any{"cell"}}}}
				if cached {
					var decoded nextstep.Object
					json.Unmarshal([]byte(wire(body)), &decoded)
					body = decoded
				}
				expected := wire(step)
				contaminated := maps.Clone(body["next"].(nextstep.Object))
				body["next"] = contaminated
				contaminated["entries"] = []any{"cell"}
				contaminated["sampleValues"] = []any{"cell"}
				r := &mcp.CallToolResult{StructuredContent: body}
				projectCachedChat(r)
				got := r.StructuredContent.(nextstep.Object)
				next, _ := got["next"].(nextstep.Object)
				if got["contract"] != analysis.SummaryContract || got["changeSeq"] != "8" || wire(next) != expected || strings.Contains(wire(r), "cell") {
					t.Errorf("cached=%v %s want %s", cached, wire(got), expected)
				}
				if nextstep.CheckedOwnerCall(next) != (!cached && nextstep.CheckedOwnerCall(step)) {
					t.Error("clock proof")
				}
			}
		})
	}
}

func TestHistorySummaryClock255d(t *testing.T) {
	enableCodelist255(t)
	s, ctx, _, store := csvSearchFixture(t)
	summary := analysis.Summary{Seq: 8, Counts: analysis.Counts{Total: 2, Pending: 2}, Items: []json.RawMessage{json.RawMessage(`{"ordinal":0,"examples":["cell"]}`)}}
	r, _, err := s.summaryPage(ctx, store.draft.Start.ID, "SUMMARY", analysis.Scope{}, analysis.Position{Last: -1, Limit: 1, Expires: 1900000000}, summary, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	projectCachedChat(r)
	got := s.validateNext("source.analysis.read", r)
	body := ownerObject(got)
	next, _ := body["next"].(nextstep.Object)
	raw, _ := json.Marshal(got)
	if got.IsError || next["action"] != "CALL_TOOL" || body["changeSeq"] != "8" || strings.Contains(string(raw), "cell") {
		t.Fatalf("%s", raw)
	}
}
