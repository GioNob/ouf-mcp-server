package kernel

import (
	"context"
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	doubtsCapability  = "codelist.doubt.count"
	doubtsContract    = "ouf.codelist-doubts.v1"
	doubtsResultBytes = 262144
)

func registerCodelistDoubts(server *workflowServer, c manifest.Capability, service *orchestration.Service) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
		panic(err)
	}
	addWorkflowTool(server, &mcp.Tool{Name: c.ToolName, Description: c.Description(), InputSchema: &schema, Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(ctx context.Context, _ *mcp.CallToolRequest, input map[string]any) (*mcp.CallToolResult, any, error) {
			identity, ok := ctx.Value(identityKey{}).(requestIdentity)
			if !ok || identity.Delegation == "" || identity.ActorType != "HUMAN" {
				return actorOrDelegationDenial(identity, ok), nil, nil
			}
			args, _ := json.Marshal(input)
			result, _, err := invoke(ctx, c, server.manifestChecksum, args, service, 200, doubtsResultBytes)
			notice := input["view"] == "NOTICE"
			if err == nil && result != nil && !result.IsError {
				var out nextstep.Object
				raw, _ := json.Marshal(ownerObject(result))
				if !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &out) != nil {
					out = nil
				}
				if out = projectDoubts(out, notice); out != nil {
					result.Content = sourceAPIResult(out).Content
					result.StructuredContent = nil
					return result, nil, nil
				}
				result = errorResult("OWNER_RESULT_INVALID", false)
			}
			if notice {
				// A courtesy read. A person without the permission, or a busy owner, must not disturb another request.
				return sourceAPIResult(nextstep.Object{"notice": false}), nil, nil
			}
			return result, nil, err
		})
}

// Closed projection. An owner that added a value could not reach the chat. The names say what each field counts:
// chatProjection removes "values" and "columns" wherever they appear, because elsewhere they hold cells.
func projectDoubts(raw nextstep.Object, notice bool) nextstep.Object {
	due, ok := raw["notice"].(bool)
	if raw["contract"] != doubtsContract || !ok || due && !notice {
		return nil
	}
	if notice && !due {
		return nextstep.Object{"notice": false}
	}
	rows, ok := raw["columns"].([]any)
	if !ok || len(rows) > 200 || !safeOwnerInteger(raw["values"]) || !safeOwnerInteger(raw["rows"]) {
		return nil
	}
	columns := make([]any, 0, len(rows))
	for _, row := range rows {
		column, _ := row.(nextstep.Object)
		if !safeOwnerInteger(column["values"]) || !safeOwnerInteger(column["rows"]) {
			return nil
		}
		out := nextstep.Object{"valueCount": column["values"], "rowCount": column["rows"]}
		for from, to := range map[string]string{"source": "sourceId", "column": "columnTitle"} {
			if safeSchemaText(column[from], 512) {
				out[to] = column[from]
			}
		}
		columns = append(columns, out)
	}
	return nextstep.Object{"notice": due, "valueCount": raw["values"], "rowCount": raw["rows"], "doubts": columns}
}
