package kernel

import (
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A permission granted or revoked closes the analysis. The client reaches a
// new one from the saved file by following next, unless the owner refuses it.
func TestCSVReopensAfterPermissionChange(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, denied := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			table := newJourney(t, "tutti", 1)
			p := table.store.start.Profile
			unit := table.store.start.CSV.Pin.Unit
			table.store.start.Epoch = analysis.Digest("before")
			table.store.draft.Start.Epoch = table.store.start.Epoch
			table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.CapabilityID != "ouf.managed-source.preview" {
					t.Fatal("work on the closed analysis", r.CapabilityID)
				}
				if denied {
					return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
				}
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": nextstep.Object{"assetId": unitAsset}, "unitRef": unit.UnitRef, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash,
					"offset": 0, "columnCount": 1, "columns": []nextstep.Object{{"ordinal": 0, "name": "codice"}}, "hasMore": false})
			})
			session := table.connect(t)
			defer session.Close()
			call := func(tool string, args any) (nextstep.Object, *mcp.CallToolResult) {
				res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
				if err != nil {
					t.Fatal(err)
				}
				next, _ := ownerObject(res)["next"].(nextstep.Object)
				return next, res
			}
			for _, view := range []string{"ROW_MODEL", "TABLE_DRAFT"} {
				next, res := call("source.analysis.read", nextstep.Object{"analysisId": table.id, "view": view})
				args, _ := next["arguments"].(nextstep.Object)
				msg, _ := next["userMessage"].(string)
				if !res.IsError || next["action"] != "CALL_TOOL" || next["tool"] != "source.file.preview" || args["profileId"] != p.ProfileID || args["unitRef"] != p.UnitRef || !strings.Contains(msg, "Il file è salvo") {
					raw, _ := json.Marshal(next)
					t.Fatal(view, string(raw))
				}
				next, res = call("source.file.preview", args)
				if denied {
					if !res.IsError || next["action"] != "BLOCKED" {
						t.Fatal("refusal hidden", next)
					}
					continue
				}
				args, _ = next["arguments"].(nextstep.Object)
				if next["tool"] != "source.analysis.plan" || args["mode"] != analysis.BatchMode || args["replanOf"] != nil || args["commandKey"] == nil {
					t.Fatal("no new analysis", next)
				}
			}
		})
	}
}
