package kernel

import (
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func chatbotJSON(t *testing.T, name string) nextstep.Object {
	raw, e := os.ReadFile("../testdata/chatbot/" + name + ".json")
	if e != nil {
		t.Fatal(e)
	}
	return fileprivacy.Decode(raw)
}
func TestChatbotFilePages(t *testing.T) {
	for _, setting := range []string{"true", "false"} {
		t.Run(setting, func(t *testing.T) {
			enableCodelist255(t)
			t.Setenv(manifest.CodelistSetting, setting)
			var current nextstep.Object
			gateway := worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if req.CapabilityID != "ouf.managed-source.preview" && req.CapabilityID != "ouf.managed-source.file.profile" && req.CapabilityID != "ouf.managed-source.file.upload" && req.CapabilityID != orchestration.HandoffIssueCapability {
					t.Fatal(req.CapabilityID)
				}
				current["unlisted"] = sentinel
				if current["code"] == "ONB_UNIT_REJECTED" {
					raw, _ := json.Marshal(current)
					return orchestration.GatewayResponse{Body: raw, Status: 422, Problem: &orchestration.Problem{Status: 422, Code: "ONB_UNIT_REJECTED"}}, nil
				}
				return batchDecisionOwnerReply(current)
			})
			service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			handler, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), service, "https://ouf.example/trusted-human/managed-files/")
			if err != nil {
				t.Fatal(err)
			}
			session := connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{governedTestHandler(handler, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.preview ouf.managed-source.file.profile ouf.managed-source.file.upload")}})
			for _, name := range []string{"csv-columns-0", "csv-columns-2", "csv-unit-0", "csv-unit-2", "csv-units", "xlsx-unit-0", "xlsx-units", "xlsx-confirmed-unit-0", "xlsx-confirmed-units", "geopackage-unit-0", "geopackage-unit-2", "geopackage-units", "shapefile-unit-0", "shapefile-unit-2", "shapefile-units", "assets", "xlsx-confirmed-columns-0", "profile-queued", "profile-failed", "profile-wait", "csv-job", "xlsx-job", "xlsx-confirmed-job", "access-job", "geopackage-job", "shapefile-job", "csv-profile", "xlsx-profile", "xlsx-confirmed-profile", "csv-header-pending", "geopackage-profile", "access-profile", "shapefile-profile", "error", "picker", "picker-wait", "picker-staged"} {
				t.Run(name, func(t *testing.T) {
					current = chatbotJSON(t, name)
					original := chatbotJSON(t, name)
					link := ""
					if wait, ok := current["next"].(nextstep.Object); ok && wait["deadline"] != nil {
						// The examples carry a fixed deadline. The rail derives its own next step.
						future := time.Now().UTC().Add(10 * time.Minute).Truncate(time.Second).Format(time.RFC3339)
						wait["deadline"], current["waitUntil"], original["waitUntil"] = future, future, future
						// The person reads one message, composed by the rail, with the link of the page.
						link, _ = original["reviewUrl"].(string)
						delete(original, "next")
						delete(original, "userMessage")
					}
					want := analysis.Digest(original)
					args := nextstep.Object{"profileId": current["profileId"]}
					for _, field := range []string{"assetId", "offset", "view", "unitRef"} {
						if current[field] != nil {
							args[field] = current[field]
						}
					}
					if origin, ok := current["origin"].(nextstep.Object); ok {
						args["assetId"] = origin["assetId"]
					}
					if current["units"] != nil {
						args["view"] = "UNITS"
					}
					tool := "source.file.preview"
					switch {
					case name == "picker":
						tool = "source.file.upload"
						args = nextstep.Object{}
					case name == "assets":
						args = nextstep.Object{"view": "ASSETS"}
					case name == "error":
						args = nextstep.Object{"assetId": unitAsset, "profileId": unitProfile, "view": "UNIT", "unitRef": "sheet:0"}
					case current["jobId"] != nil:
						asset := current["assetId"]
						if asset == nil {
							asset = chatbotJSON(t, "csv-job")["assetId"]
						}
						args = nextstep.Object{"jobId": current["jobId"], "assetId": asset}
					case strings.HasPrefix(name, "picker-"):
						tool = "source.file.upload.status"
						args = nextstep.Object{"handoffId": chatbotJSON(t, "picker")["handoffId"]}
					case current["format"] != nil && current["view"] == nil:
						tool = "source.file.profile"
						args = nextstep.Object{"assetId": current["assetId"]}
					}
					result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
					if err != nil || result.IsError != (name == "error") {
						t.Fatal(err, result)
					}
					checkFileWire(t, result)
					got := ownerObject(result)
					next, _ := got["next"].(nextstep.Object)
					if next["action"] == nil || current["headerConfirmationRequired"] == true && (!strings.HasSuffix(fmt.Sprint(next["reasonCode"]), "HEADER_CONFIRMATION_REQUIRED") || next["actor"] != "HUMAN_THS") {
						t.Error("next", next)
					}
					if !strings.Contains(fmt.Sprint(next["userMessage"]), link) {
						t.Error("link", next)
					}
					for key := range got {
						if _, exists := original[key]; !exists {
							delete(got, key)
						}
					}
					if analysis.Digest(got) != want {
						t.Error("page", got)
					}
				})
			}
		})
	}
}
func TestChatbotPractice(t *testing.T) {
	enableCodelist255(t)
	server := newRailTestServer(t)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	for _, name := range []string{"create", "review-prepare", "csv-quarantine-partial", "csv-visible-anomalies", "csv-review-renew", "csv-read"} {
		t.Run(name, func(t *testing.T) {
			obj := chatbotJSON(t, name)
			obj["unlisted"] = sentinel
			if name == "create" || name == "review-prepare" {
				tool := "source.onboarding.create"
				if name == "review-prepare" {
					tool = "source.onboarding.review.prepare"
				}
				args := nextstep.Object{"sourceId": obj["sourceId"], "onboardingVersionId": obj["onboardingVersionId"]}
				res := server.decorate(t.Context(), server.tools[tool], args, &mcp.CallToolResult{StructuredContent: obj})
				obj = ownerObject(res)
				n, _ := obj["next"].(nextstep.Object)
				if n["action"] == nil || n["userMessage"] == "" {
					t.Error(n)
				}
			} else {
				delete(obj, "next")
				restrictHistory(obj, "observation")
			}
			wire, _ := json.Marshal(obj)
			if strings.Contains(string(wire), sentinel) {
				t.Fatal("unlisted")
			}
			for key, v := range chatbotJSON(t, name) {
				if name == "review-prepare" && key == "reviewUrl" && obj[key] == nil {
					continue
				}
				if key != "next" && analysis.Digest(obj[key]) != analysis.Digest(v) {
					t.Error("lost", key)
				}
			}
		})
	}
}
func TestChatbotRead(t *testing.T) {
	enableCodelist255(t)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	var response nextstep.Object
	gateway := worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID != "ouf.managed-source.onboarding.read" {
			t.Fatal(req.CapabilityID)
		}
		response["unlisted"] = sentinel
		return batchDecisionOwnerReply(response)
	})
	service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, service, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.onboarding.read ouf.wait")
	practice := chatbotJSON(t, "csv-read")
	args := nextstep.Object{"sourceId": practice["sourceId"], "onboardingVersionId": practice["onboardingVersionId"]}
	for _, name := range []string{"csv-open", "csv-read", "csv-review-renew", "csv-quarantine-partial", "csv-visible-anomalies", "csv-visible-reviewed", "csv-quarantine-total", "active-partial", "active-links", "drift-partial"} {
		t.Run(name, func(t *testing.T) {
			if name == "drift-partial" || name == "active-partial" || name == "active-links" {
				response = chatbotJSON(t, "csv-quarantine-partial")
				end := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
				step := response["next"].(nextstep.Object)
				response["expiresAt"], step["deadline"], step["human"].(nextstep.Object)["expiresAt"] = end, end, end
				if name == "active-links" {
					response["rowOutcome"] = nextstep.Object{"status": "NONE", "hasExcluded": false, "hasIdenticalCopies": false, "hasMoreQuestions": false,
						"reasons": []any{}, "questions": []any{}, "keyOrdinals": []any{0.0}, "heldRelations": 2.0}
				}
				if name == "drift-partial" {
					step["arguments"].(nextstep.Object)["practiceRef"] = unitAsset
				}
			} else {
				response = chatbotJSON(t, name)
			}
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: args})
			if err != nil || result.IsError {
				t.Fatal(err, ownerObject(result))
			}
			got := ownerObject(result)
			wire, _ := json.Marshal(result)
			if strings.Contains(string(wire), sentinel) {
				t.Fatal("unlisted")
			}
			if name == "drift-partial" {
				if got["reviewUrl"] != nil || checkStep(t, result)["action"] != "BLOCKED" {
					t.Error("wrong practice")
				}
				return
			}
			if name == "active-partial" {
				n := checkStep(t, result)
				if n["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(n["userMessage"].(string), "quarantena") {
					t.Error(n)
				}
				return
			}
			if name == "active-links" {
				n := checkStep(t, result)
				msg, _ := n["userMessage"].(string)
				if n["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(msg, "2 collegamenti restano fuori") || strings.Count(msg, "Link: ") != 1 {
					t.Error(n["action"], msg)
				}
				if rows, _ := got["rowOutcome"].(nextstep.Object); fmt.Sprint(rows["heldRelations"]) != "2" {
					t.Error("lost", got["rowOutcome"])
				}
				return
			}
			for key, v := range chatbotJSON(t, name) {
				if key == "reviewUrl" && name == "csv-quarantine-partial" {
					continue
				}
				if key != "next" && analysis.Digest(got[key]) != analysis.Digest(v) {
					t.Error("lost", key)
				}
			}
			n := checkStep(t, result)
			switch name {
			case "csv-open":
				if n["action"] != "CALL_TOOL" || n["tool"] != "source.onboarding.read" {
					t.Error(n)
				}
			case "csv-visible-reviewed":
				args, _ := n["arguments"].(nextstep.Object)
				if n["action"] != "CALL_TOOL" || n["tool"] != "urban.object.search" || args["publicationRef"] != response["publicationRef"] || args["practiceRef"] != response["practiceRef"] || got["resume"] != nil {
					t.Error(n)
				}
			case "csv-read":
				if n["action"] != "BLOCKED" || n["reasonCode"] != "CSV_PROPOSAL_REQUIRED" {
					t.Error(n)
				}
			case "csv-review-renew":
				if analysis.Digest(n["arguments"]) != analysis.Digest(response["next"].(nextstep.Object)["arguments"]) {
					t.Error("renew", n)
				}
			case "csv-quarantine-partial":
				if got["reviewUrl"] != nil || n["action"] != "BLOCKED" {
					t.Error("expired", n)
				}
			}
			if (name == "csv-visible-anomalies" || name == "csv-quarantine-total") && (n["action"] != "WAIT_FOR_HUMAN" || n["actor"] != "HUMAN_THS" || strings.Count(n["userMessage"].(string), response["reviewUrl"].(string)) != 1) {
				t.Error("attesa", n)
			}
		})
	}
}
func TestChatbotBoundSummary(t *testing.T) {
	enableCodelist255(t)
	t.Setenv(manifest.CodelistV3Setting, "true")
	for _, name := range []string{"csv-vocabulary-abstain", "csv-row-vocabulary"} {
		summary := chatbotJSON(t, name)["codelistSummaries"].([]any)[0]
		raw, _ := json.Marshal(summary)
		s, ok := codelistv2.ParsePublic(raw)
		if !ok {
			t.Fatal(name)
		}
		item := chatSummary(analysis.CodelistSummary{Public: s, Field: s.Field, Contract: s.Contract, Status: s.Status})
		result := localBatchResult(nextstep.Object{"mode": analysis.BatchMode, "data": nextstep.Object{"items": []any{item}}}, nil)
		body := ownerObject(result)
		projectChatPage(body, false)
		got := body["data"].(nextstep.Object)["items"].([]any)[0]
		if analysis.Digest(fileprivacy.Decode(mustSummaryJSON(t, got))) != analysis.Digest(summary) {
			t.Error("verified summary lost", name)
		}
	}
}
func mustSummaryJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
