package kernel

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestPermissionValidityInPublicTools(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sdk := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	server, err := newWorkflowServer(sdk, snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	const propose = "authorization.permissions.propose"
	const read = "authorization.permissions.read"
	var response, sent string
	for _, c := range snapshot.ToolEligible() {
		if c.ToolName != propose && c.ToolName != read {
			continue
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		tool := &mcp.Tool{Name: c.ToolName, InputSchema: &schema, Description: c.Description()}
		server.register(tool, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			sent = string(req.Params.Arguments)
			return ownerContent([]byte(response), ""), nil
		})
		if !strings.Contains(tool.Description, "fino a revoca") {
			t.Fatal("missing permission guidance", tool.Name)
		}
	}
	call := func(tool, input string) *mcp.CallToolResult {
		t.Helper()
		sent = ""
		result, err := server.tools[tool].invoke(t.Context(), &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{Name: tool, Arguments: json.RawMessage(input)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	response = `{"state":"PENDING","expiresAt":"2026-01-01T00:15:00Z"}`
	const from = `"validFrom":"2026-01-01T00:00:00Z"`
	const end = `,"validUntil":"UNTIL_REVOKED"`
	for _, proposal := range []string{
		`{"operation":"UPSERT","grantId":"g","reason":"test","grant":{"grantId":"g","capabilityId":"a","tenantId":"t","servicePrincipalId":"s",` + from + end + `}}`,
		`{"operation":"REPLACE_ROLES","reason":"test","roleCatalogue":{"issuer":"https://iam.example","roles":[],"assignments":[{"assignmentId":"a","roleId":"r","subjectId":"p",` + from + end + `}]}}`,
		`{"operation":"REPLACE_ROLES","reason":"test","roleCatalogue":{"issuer":"https://iam.example","roles":[],"assignments":[{"assignmentId":"a","roleId":"r","externalRoleRef":"role",` + from + end + `}]}}`,
	} {
		for _, replacement := range []string{end, `,"validUntil":"2027-01-01T00:00:00Z"`} {
			input := strings.Replace(proposal, end, replacement, 1)
			result := call(propose, input)
			if sent != input || ownerObject(result)["expiresAt"] != "2026-01-01T00:15:00Z" {
				t.Fatalf("valid proposal blocked or changed: %s %+v", input, result)
			}
		}
		if result := call(propose, strings.Replace(proposal, "2026-01-01T00:00:00Z", "UNTIL_REVOKED", 1)); !result.IsError || sent != "" {
			t.Fatal("non-date validFrom reached owner")
		}
		for _, replacement := range []string{"", `,"validUntil":null`, `,"validUntil":""`, `,"validUntil":"other"`,
			`,"validUntil":"2026-02-29T00:00:00Z"`, `,"validUntil":"2025-01-01T00:00:00Z"`, `,"validUntil":"2099-01-01T00:00:00Z"`} {
			result := call(propose, strings.Replace(proposal, end, replacement, 1))
			if !result.IsError || sent != "" {
				t.Fatal("invalid grant or assignment reached owner", replacement)
			}
		}
	}
	for _, key := range []string{"grants", "assignments"} {
		response = `{"` + key + `":[{` + from + end + `},{` + from + `,"validUntil":"2027-01-01T00:00:00Z"}]}`
		query := `{"view":"ROLES"}`
		if key == "grants" {
			query = `{"subjectId":"p"}`
		}
		result := call(read, query)
		if result.IsError {
			t.Fatal(result)
		}
		structured, _ := json.Marshal(result.StructuredContent)
		for _, body := range []string{string(structured), result.Content[0].(*mcp.TextContent).Text} {
			if !strings.Contains(body, "fino a revoca") || !strings.Contains(body, end) || !strings.Contains(body, "2027-01-01T00:00:00Z") {
				t.Fatal("expiry lost", body)
			}
		}
		response = strings.Replace(response, end, "", 1)
		if result := call(read, query); !result.IsError {
			t.Fatal("missing end in owner page")
		}
	}
}
