package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const sentinel = "PRIVATE_SENT_900"

func checkFileWire(t *testing.T, value any) {
	t.Helper()
	wire, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{sentinel, "02:00:00:89:05:AB", "192.0.2.173", "895001", "895999", "13.7654321", "45.6123456", "distinctValues", "valueHash", "futureField"} {
		if strings.Contains(string(wire), forbidden) {
			t.Fatalf("unexpected %q in %s", forbidden, wire)
		}
	}
}

func contaminatedProfile() nextstep.Object {
	return nextstep.Object{
		"profileId": unitProfile, "assetId": unitAsset, "columnCount": 1, "headerConfirmed": true,
		"columns": []any{nextstep.Object{"name": "data", "ordinal": 0, "dataType": "DATE", "dateReader": "DATE_DMY_V1", "dataAccessLabel": "OPEN",
			"distinctValues": []string{"192.0.2.173"}, "distinctValuesComplete": false, "distinctValuesCursor": sentinel,
			"min": 895001, "max": 895999, "examples": []any{"02:00:00:89:05:AB"}, "valueHash": sentinel, "futureField": sentinel,
			"nullable": nextstep.Object{"nested": sentinel}}},
		"futureField": sentinel, "message": sentinel, "note": sentinel, "userMessage": sentinel, "diagnosticCategory": sentinel, "rows": sentinel,
		"geometry":    nextstep.Object{"coordinates": []float64{13.7654321, 45.6123456}, "extent": nextstep.Object{"minX": 13.7654321, "maxX": 45.6123456}},
		"metadata":    nextstep.Object{"layers": []any{nextstep.Object{"name": sentinel, "futureField": sentinel, "columns": []any{nextstep.Object{"name": "layer_field", "sample": sentinel, "values": []string{sentinel}}}}}},
		"units":       []any{nextstep.Object{"unitRef": "sheet:0", "name": sentinel, "status": "READY"}},
		"diagnostics": []any{nextstep.Object{"code": sentinel, "actual": sentinel, "expected": sentinel}},
	}
}

func TestSchemaOnlyProfiles(t *testing.T) {
	for _, setting := range []string{"false", "true"} {
		t.Run(setting, func(t *testing.T) {
			enableCodelist255(t)
			t.Setenv(manifest.CodelistSetting, setting)
			for _, format := range []string{"", "CSV", "XLS", "XLSX", "GPKG", "SHP", "ACCESS", "FUTURE"} {
				dirty := contaminatedProfile()
				if format != "" {
					dirty["format"] = format
				}
				raw, _ := json.Marshal(dirty)
				clean, err := projectUnitPreview([]byte(`{"jobId":"`+unitAsset+`"}`), raw)
				if err != nil {
					t.Fatal(err)
				}
				checkFileWire(t, json.RawMessage(clean))
				var page nextstep.Object
				if !strings.Contains(string(clean), "layer_field") || json.Unmarshal(clean, &page) != nil || len(page["columns"].([]any)[0].(nextstep.Object)) != 5 || !strings.Contains(string(clean), "DATE_DMY_V1") {
					t.Fatal(string(clean))
				}
				for _, wait := range []bool{false, true} {
					body := dirty
					if wait {
						body = nextstep.Object{"changed": true, "observation": dirty, "futureField": sentinel}
					}
					cached := &mcp.CallToolResult{StructuredContent: body, Content: []mcp.Content{&mcp.TextContent{Text: sentinel}}}
					for range 2 {
						projectCachedChat(cached)
						checkFileWire(t, cached)
					}
				}
			}
		})
	}
}

func TestFileChatBoundary(t *testing.T) {
	for _, setting := range []string{"false", "true"} {
		t.Run(setting, func(t *testing.T) {
			enableCodelist255(t)
			t.Setenv(manifest.CodelistSetting, setting)
			withoutConfirmation := false
			var reads int
			gateway := worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				checkFileWire(t, req.Arguments)
				var input nextstep.Object
				json.Unmarshal(req.Arguments, &input)
				if req.CapabilityID == "ouf.semantic.discovery" || input["readOptions"] != nil {
					t.Error("private input reached gateway")
				}
				if input["jobId"] == unitProfile {
					return orchestration.GatewayResponse{Status: 422, Problem: &orchestration.Problem{Status: 422, Code: sentinel, Detail: sentinel, Title: sentinel, Type: sentinel}, Body: []byte(`{"note":"PRIVATE_SENT_900"}`)}, nil
				}
				body := contaminatedProfile()
				if req.CapabilityID == "ouf.managed-source.onboarding.read" {
					return batchDecisionOwnerReply(nextstep.Object{"sourceId": "scheda", "state": "DRAFT", "replay": true,
						"futureField": sentinel, "note": sentinel, "message": sentinel, "reviewFeedback": []any{nextstep.Object{"note": sentinel}}})
				}
				if input["jobId"] == unitAsset && input["assetId"] == unitProfile {
					body["headerConfirmationRequired"] = true
					body["columns"].([]any)[0].(nextstep.Object)["name"] = sentinel
				}
				if input["view"] == "COLUMNS" {
					body["view"], body["format"], body["workflowState"] = "COLUMNS", "CSV", "PROFILE_COLUMNS"
					body["offset"], body["columnCount"], body["hasMore"] = input["offset"], 2, input["offset"] == float64(0)
					if withoutConfirmation {
						reads++
						body["profileVersion"], body["schemaHash"] = 1, "sha256:"+strings.Repeat("a", 64)
						if body["hasMore"] != true {
							delete(body, "headerConfirmed")
							col := body["columns"].([]any)[0].(nextstep.Object)
							col["ordinal"], col["name"] = 1, sentinel
						}
					}
					if body["hasMore"] == true {
						body["nextOffset"] = 1
					}
				}
				return batchDecisionOwnerReply(body)
			})
			service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			session := revisionSessionInProcess(t, service, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.preview ouf.managed-source.file.profile ouf.semantic.discovery ouf.managed-source.onboarding.read")
			call := func(tool string, args nextstep.Object, failed bool) nextstep.Object {
				t.Helper()
				result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
				if err != nil || result.IsError != failed {
					t.Fatal(tool, err, result)
				}
				checkFileWire(t, result)
				return ownerObject(result)
			}
			for range 2 {
				for _, body := range []nextstep.Object{
					call("source.file.profile", nextstep.Object{"assetId": unitAsset}, false),
					call("source.file.preview", nextstep.Object{"assetId": unitAsset, "jobId": unitAsset}, false),
				} {
					if body["columns"] == nil {
						t.Fatal("schema lost", body)
					}
				}
			}
			first := call("source.file.preview", nextstep.Object{"assetId": unitAsset, "profileId": unitProfile, "view": "COLUMNS", "offset": 0}, false)
			args := first["next"].(nextstep.Object)["arguments"].(nextstep.Object)
			if args["offset"] != json.Number("1") {
				t.Fatal("missing continuation", first)
			}
			last := call("source.file.preview", args, false)
			if last["next"].(nextstep.Object)["tool"] != "source.analysis.plan" {
				t.Fatal(last)
			}
			withoutConfirmation = true
			if pending := call("source.file.preview", args, false); pending["headerConfirmationRequired"] != true || pending["next"].(nextstep.Object)["reasonCode"] != "HEADER_CONFIRMATION_REQUIRED" {
				t.Fatal(pending)
			}
			reads = 0
			call("source.analysis.plan", nextstep.Object{"assetId": unitAsset, "profileId": unitProfile, "expectedRevision": 0, "work": []any{nextstep.Object{"tool": "semantic.search", "arguments": nextstep.Object{"q": "data", "type": "PROPERTY"}, "columns": []int{1}}}}, true)
			if reads != 2 || service.Admission.(*analysisSDKStore).plans != 0 {
				t.Fatal("unconfirmed second page reached planning", reads)
			}
			if read := call("source.onboarding.read", nextstep.Object{"sourceId": "scheda", "onboardingVersionId": unitProfile}, false); read["sourceId"] != "scheda" {
				t.Fatal(read)
			}
			pending := call("source.file.preview", nextstep.Object{"assetId": unitProfile, "jobId": unitAsset}, false)
			if pending["columns"] != nil || pending["next"].(nextstep.Object)["reasonCode"] != "HEADER_CONFIRMATION_REQUIRED" {
				t.Fatal(pending)
			}
			call("source.file.preview", nextstep.Object{"assetId": unitAsset, "jobId": unitProfile}, true)
			call("semantic.discovery.request", nextstep.Object{"requestedArtifactType": "PROPERTY", "intent": "data", "preferredLanguages": []string{"it"}, "idempotencyKey": unitAsset, "sampleValues": []string{sentinel}}, true)
			call("source.analysis.plan", nextstep.Object{"assetId": unitAsset, "profileId": unitProfile, "work": []any{nextstep.Object{"tool": "semantic.discovery.request", "columns": []int{0}, "arguments": nextstep.Object{"requestedArtifactType": "PROPERTY", "intent": "data", "preferredLanguages": []string{"it"}, "sampleValues": []string{sentinel}}}}}, true)
		})
	}
}

func TestHeaderAndPersonNote(t *testing.T) {
	page := contaminatedProfile()
	page["headerConfirmationRequired"] = true
	page["columns"].([]any)[0].(nextstep.Object)["name"] = sentinel
	page["metadata"].(nextstep.Object)["layers"].([]any)[0].(nextstep.Object)["columns"].([]any)[0].(nextstep.Object)["name"] = sentinel
	checkFileWire(t, fileProfile(page))
	cached := &mcp.CallToolResult{StructuredContent: page}
	projectCachedChat(cached)
	checkFileWire(t, cached)
	feedback := chatFeedback(analysis.CSVFeedback{Section: "FIELD", Target: "data", Note: "Nota dalla THS", Comment: sentinel, SearchHint: sentinel})
	checkFileWire(t, feedback)
	if feedback["note"] != "Nota dalla THS" || feedback["noteType"] == nil || chatFeedback(analysis.CSVFeedback{Section: "UNKNOWN", Note: sentinel}) != nil {
		t.Fatal(feedback)
	}
}
