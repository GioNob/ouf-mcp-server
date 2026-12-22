package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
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
	const body = `{"changed":true,"extra":"X-B","observation":{"status":"READY","redactedSample":[{"sigla":"X-B"}],"metadata":{"other":"X-B","rowCount":2},"diagnostics":[{"code":"OK","actual":{"note":"X-B"}}],"columns":[{"name":"sigla","secret":"X-B"}],"future":"X-B"}}`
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
		if strings.Contains(string(b), "X-B") || !strings.Contains(string(b), "sigla") || !strings.Contains(string(b), "rowCount") {
			t.Error(string(b))
		}
	}
}
