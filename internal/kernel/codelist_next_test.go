package kernel

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const parityID = "00000000-0000-4000-8000-000000000021"
const paritySecret = "PRIVATE_CELL_255L"

func ruleObservation(t *testing.T, r manifest.Rule, variant int) (nextstep.Object, nextstep.Object, int) {
	type obj = nextstep.Object
	input, body := obj{}, obj{}
	col := obj{"name": "sigla", "dataType": "STRING", "distinctCount": 2}
	ref := obj{"profileId": parityID, "unitRef": "table:0", "profileVersion": 1, "schemaHash": "sha256:" + strings.Repeat("a", 64)}
	t.Setenv(analysis.FileUnitBatchSetting, r.When["#fileUnitBatchEnabled"])
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	variants := 1
	set := func(selector, choice string) {
		paths := strings.Split(selector, "|")
		variants = max(variants, len(paths))
		path := paths[variant%len(paths)]
		choice, _, _ = strings.Cut(choice, "|")
		if choice == "-" || strings.HasPrefix(path, "=") {
			return
		}
		switch path {
		case "#uuid", "#decisionKey", "#true", "#one", "#zero", "#fileUnitBatchEnabled", "#tableDiscoveryEnabled", "#distinctCursor":
			return
		case "#unitProfileRef", "#batchSchemaHash":
			for k, v := range ref {
				body[k] = v
			}
			return
		case "#batchItem":
			body["revisionId"], body["rowVersion"], body["currentValidationRunId"] = parityID, 1, parityID
			return
		case "#deferredAssetRef":
			body["deferredReaderChecks"] = []any{obj{"fieldName": "sigla"}}
			body["assetRef"] = obj{"assetId": parityID, "profileId": parityID}
			return
		case "#ownerTiming":
			body["retryAfterSeconds"] = 30
			return
		case "#emptyCandidates":
			input["requestId"], body["candidates"] = parityID, []any{}
			return
		case "#afterCursorColumn":
			body["offset"], body["columnCount"] = 0, 2
			return
		case "#incompleteColumn":
			col["distinctValuesComplete"], col["distinctValuesCursor"] = false, "cursor"
			body["workflowState"], body["format"] = "PROFILE_AVAILABLE", "CSV"
			fallthrough
		case "#discovery", "columns":
			body["columns"] = []any{col}
			return
		case "#readyTask", "#timedTask", "#resumeTask", "#allTerminal", "#nextTaskOffset":
			task := obj{"taskId": parityID, "state": "COMPLETED"}
			switch path {
			case "#readyTask":
				task["state"] = "READY"
			case "#timedTask":
				task["state"], task["retryAfterSeconds"] = "WAITING", 30
			case "#resumeTask":
				task["state"] = "RUNNING"
			case "#nextTaskOffset":
				body["hasMore"], body["offset"] = true, 0
			}
			body["tasks"] = []any{task}
			return
		}
		if strings.HasPrefix(path, "#") {
			t.Fatalf("missing fixture for %s", path)
		}
		dest := body
		if strings.HasPrefix(path, "@") {
			dest = input
			path = path[1:]
		}
		parts := strings.Split(path, ".")
		for len(parts) > 1 {
			key := parts[0]
			parts = parts[1:]
			if key == "items" {
				rows, _ := dest[key].([]any)
				i := 0
				if parts[0] == "1" {
					i = 1
				}
				for len(rows) <= i {
					rows = append(rows, obj{})
				}
				dest[key] = rows
				dest = rows[i].(obj)
				parts = parts[1:]
				if len(parts) == 0 {
					return
				}
			} else {
				if dest[key] == nil {
					dest[key] = obj{}
				}
				dest = dest[key].(obj)
			}
		}
		key := parts[0]
		if dest[key] != nil {
			return
		}
		var v any = choice
		switch choice {
		case "?":
			v = parityID
		case "true", "false":
			v = choice == "true"
		case "0", "1":
			v = json.Number(choice)
		}
		switch key {
		case "allowedActions":
			if choice == "?" {
				v = "NONE"
			}
			if variant%2 == 0 {
				v = []any{v}
			}
		case "analysisId":
			v = strings.Repeat("b", 64)
		case "readyUnits":
			if choice == "?" {
				v = 2
			}
		case "singleReadyUnitRef":
			v = "table:0"
		case "items", "hits", "assets", "candidates", "tasks":
			v = []any{}
		case "unitProfileRef":
			v = ref
		case "nextOffset", "rowVersion", "lockVersion", "pageSize", "limit":
			v = 1
		}
		dest[key] = v
	}
	for path, choice := range r.When {
		set(path, choice)
	}
	for _, rule := range append([]manifest.Rule{r}, r.Alternatives...) {
		for _, path := range rule.Args {
			set(path, "?")
		}
	}
	if r.Reason == "SOURCE_UNIT_SELECTION_REQUIRED" {
		body["profileId"], body["units"] = parityID, []any{obj{"unitRef": "table:0", "status": "READY"}}
	}
	if body["unitSummary"] != nil || body["columns"] != nil || body["units"] != nil {
		body["headerConfirmed"] = true
	}
	return input, body, variants
}

func TestNextProjection255l(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	type obj = nextstep.Object
	e := s.engine(t.Context())
	e.Binding = []byte("projection")
	// Isolate selectors from authorization, random command keys and wait issuance.
	e.Valid = func(string, obj) bool { return true }
	e.CommandKey = func(string, obj, obj, obj) string { return parityID }
	e.Issue = func(r manifest.Rule, args, obs obj) obj {
		return obj{"action": r.Action, "reasonCode": r.Reason, "tool": r.Tool, "arguments": args}
	}
	for name, p := range s.manifest.NextPolicies {
		for i, r := range p.Rules {
			t.Run(fmt.Sprintf("%s/%d_%s", name, i, r.Reason), func(t *testing.T) {
				for variant := 0; ; variant++ {
					input, body, variants := ruleObservation(t, r, variant)
					policy := manifest.Policy{Read: p.Read, Rules: []manifest.Rule{r}}
					if r.When["#incompleteColumn"] != "" {
						policy = p
					}
					if r.Reason == nextstep.CSVHeaderWait {
						// Only a fresh owner read can validate the THS link.
						// Exercise the real policy before testing the cached page.
						const base = "https://ouf.example/trusted-human/managed-files/"
						body["actor"], body["workflowState"] = "HUMAN_THS", "PROFILE_AVAILABLE"
						body["profileVersion"], body["waitUntil"] = json.Number("1"), time.Now().Add(time.Minute).Format(time.RFC3339)
						body["reviewUrl"] = base + "?assetId=" + parityID + "&profileId=" + parityID
						body = fileprivacy.ProfileRead(body, input, base)
						policy = p
						for _, enabled := range []string{"false", "true"} {
							t.Setenv(manifest.CodelistSetting, enabled)
							n := e.Evaluate(manifest.Capability{NextPolicy: name}, policy, input, body, false)
							if n["action"] != r.Action || n["reasonCode"] != r.Reason {
								t.Fatalf("unreached fresh header rule: %v", n)
							}
						}
					}
					checkProjection255(t, e, body, func(obs obj, wait bool) obj {
						engine := e
						engine.WaitRead = wait
						n := engine.Evaluate(manifest.Capability{NextPolicy: name}, policy, input, obs, false)
						if r.Reason == nextstep.CSVHeaderWait {
							if obs["reviewUrl"] != nil || n["action"] != "BLOCKED" || n["reasonCode"] != "HEADER_CONFIRMATION_REQUIRED" {
								t.Fatalf("cached header must require manual confirmation: %v", n)
							}
							return n
						}
						if r.When["#afterCursorColumn"] != "" {
							if n["tool"] == "source.file.preview" && n["action"] == "CALL_TOOL" {
								t.Fatal("retired value page", n)
							}
							return n
						}
						if r.When["#incompleteColumn"] == "" && !manifest.CodelistEnabled() && n["reasonCode"] != r.Reason {
							t.Fatalf("unreached rule: %v", n)
						}
						if r.When["#incompleteColumn"] != "" {
							t.Log("distinctValuesComplete and distinctValuesCursor lead to cell samples; continue from profile metadata")
							if n["action"] != "CALL_TOOL" || !s.engine(t.Context()).Valid(n["tool"].(string), n["arguments"].(obj)) {
								t.Fatalf("invalid continuation %v", n)
							}
						}
						// Decision keys are allocated anew for each unsubmitted offer.
						alts, _ := n["alternatives"].([]obj)
						for _, alt := range alts {
							for _, option := range append([]manifest.Rule{r}, r.Alternatives...) {
								for key, selector := range option.Args {
									if option.Tool == alt["tool"] && selector == "#decisionKey" {
										args := alt["arguments"].(obj)
										if !analysis.CanonicalUUID(fmt.Sprint(args[key])) {
											t.Fatal("missing decision key")
										}
										args[key] = parityID
									}
								}
							}
						}
						return n
					})
					if variant+1 == variants {
						break
					}
				}
			})
		}
	}
}

func TestErrorProjection255n(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	type obj = nextstep.Object
	e := s.engine(t.Context())
	e.Valid = func(string, obj) bool { return true }
	e.CommandKey = func(string, obj, obj, obj) string { return parityID }
	for i, r := range s.manifest.NextErrors {
		if r.When["code"] == "" {
			continue
		}
		for _, tool := range strings.Split(r.When["tool"], "|") {
			if tool == "" {
				tool = "source.file.preview"
			}
			t.Run(fmt.Sprintf("%d_%s/%s", i, r.When["code"], tool), func(t *testing.T) {
				e.Errors = []manifest.Rule{r}
				for variant := 0; ; variant++ {
					input, body, variants := ruleObservation(t, r, variant)
					delete(body, "tool")
					if strings.HasPrefix(r.When["code"], "SEM_REVIEW_BATCH_") {
						input["analysisId"] = strings.Repeat("a", 64)
						body["status"], body["reviewContextRef"] = 409, input["analysisId"]
						body["revisionId"], body["validationRunId"], body["expectedRowVersion"] = parityID, parityID, 4
						body["reviewBatchId"], body["successorBatchId"] = parityID, parityID
						body["items"] = []any{obj{"revisionId": parityID, "rowVersion": 4, "position": 1, "itemState": "NOT_READY", "reason": "VALIDATION_NOT_CURRENT", "note": paritySecret}}
					}
					checkProjection255(t, e, body, func(obs obj, wait bool) obj {
						e.WaitRead = wait
						if obs["code"] != r.When["code"] {
							t.Fatal(obs)
						}
						if obs["code"] == "SEM_REVIEW_BATCH_ITEMS_NOT_READY" {
							item := obs["items"].([]any)[0].(obj)
							if item["itemState"] != "NOT_READY" || fmt.Sprint(item["position"]) != "1" || item["revisionId"] != parityID || item["reason"] != "VALIDATION_NOT_CURRENT" || obs["reviewContextRef"] != input["analysisId"] || obs["reviewBatchId"] != parityID {
								t.Fatal(obs)
							}
						}
						n := e.Evaluate(manifest.Capability{ToolName: tool}, manifest.Policy{Read: tool}, input, obs, true)
						// Fresh, unsubmitted decision keys differ on every evaluation.
						alts, _ := n["alternatives"].([]obj)
						for _, option := range append(alts, n) {
							args, _ := option["arguments"].(obj)
							if key, ok := args["commandKey"].(string); ok && key != input["commandKey"] && analysis.CanonicalUUID(key) {
								args["commandKey"] = parityID
							}
						}
						if obs["code"] == "SEM_REVIEW_BATCH_ITEMS_NOT_READY" && (len(alts) != 2 || alts[0]["tool"] != "semantic.review.prepare" || alts[1]["tool"] != "semantic.approval.request") {
							t.Fatal(n)
						}
						return n
					})
					if variant+1 >= variants {
						break
					}
				}
			})
		}
	}
}

func TestCSVPreviewRequestProfile255n(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	c := s.tools["source.file.preview"].capability
	for _, enabled := range []bool{false, true} {
		t.Setenv(manifest.CodelistSetting, fmt.Sprint(enabled))
		input := nextstep.Object{"assetId": parityID, "profileId": parityID}
		body := nextstep.Object{"headerConfirmed": true, "workflowState": "PROFILE_AVAILABLE", "format": "CSV", "columns": []any{nextstep.Object{"name": "sigla", "dataType": "STRING"}}}
		n := s.engine(t.Context()).Evaluate(c, s.manifest.NextPolicies[c.NextPolicy], input, body, false)
		if n["tool"] != "source.analysis.plan" {
			t.Fatal(enabled, n)
		}
	}
}

func checkProjection255(t *testing.T, e nextstep.Engine, body nextstep.Object, step func(nextstep.Object, bool) nextstep.Object) {
	t.Helper()
	type obj = nextstep.Object
	var want string
	for _, wait := range []bool{false, true} {
		for _, enabled := range []bool{false, true} {
			t.Setenv(manifest.CodelistSetting, fmt.Sprint(enabled))
			page := ownerObject(&mcp.CallToolResult{StructuredContent: body})
			{
				// Cells, examples, free text and cursors to sample pages are private.
				page["examples"], page["message"], page["cells"] = []any{paritySecret}, paritySecret, []any{paritySecret}
				if cols, ok := page["columns"].([]any); ok && len(cols) > 0 {
					col := cols[0].(obj)
					col["examples"], col["distinctValuesCursor"] = []any{paritySecret}, paritySecret
					if col["distinctValues"] == nil {
						col["distinctValues"] = []any{paritySecret}
					}
				}
			}
			result := &mcp.CallToolResult{StructuredContent: page}
			if wait {
				result = waitResult(true, page, nil)
			}
			projectCachedChat(result)
			obs := ownerObject(result)
			if wait {
				obs = obs["observation"].(obj)
			}
			n := step(obs, wait)
			if wait {
				result = waitResult(true, page, n)
				projectCachedChat(result)
				n = ownerObject(result)["next"].(obj)
			}
			{
				raw, err := json.Marshal([]any{result, n})
				if err != nil || strings.Contains(string(raw), paritySecret) {
					t.Fatal("private value in response", err)
				}
			}
			if n["tool"] == "ouf.wait" {
				args := n["arguments"].(obj)
				ref, err := e.Signer.Open(args["waitRef"].(string), e.Binding)
				if err != nil {
					t.Fatal(err)
				}
				args["waitRef"] = []any{ref.Read, ref.Args}
			}
			raw, _ := json.Marshal([]any{n["action"], n["reasonCode"], n["tool"], n["arguments"], n["alternatives"]})
			if body["code"] != nil {
				raw, _ = json.Marshal(n)
			}
			if !enabled && !wait {
				want = string(raw)
			} else if string(raw) != want {
				t.Errorf("wait=%v: %s -> %s", wait, want, raw)
			}
		}
	}
}

func TestCSVProjection255l(t *testing.T) {
	enableCodelist255(t)
	type obj = nextstep.Object
	s := newRailTestServer(t)
	e := s.engine(t.Context())
	e.CommandKey = func(string, obj, obj, obj) string { return parityID }
	hash := "sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		tool, reason string
		input, body  obj
	}{
		{"source.file.preview", "PLAN_COLUMN_DISCOVERY", obj{"projection": analysis.BatchMode}, obj{"assetId": parityID, "profileId": parityID, "schemaHash": hash}},
		{"source.api.read", "SOURCE_API_UNIT_REQUIRED", obj{}, obj{"schema": "ouf.source-api-registration.v1", "readiness": obj{"status": "READY"}, "unitProfileRef": obj{"profileId": parityID, "unitRef": "collection:0"}}},
		{"source.api.read", "PLAN_UNIT_DISCOVERY", obj{"view": "UNIT"}, obj{"schema": "ouf.source-unit-profile.v1", "sourceKind": "API", "view": "UNIT", "unitKind": "COLLECTION", "origin": obj{"bindingRef": "gateway://sources/fixture", "collection": "fixture"}, "columnCount": 1, "offset": 0, "hasMore": false, "status": "READY", "unitRef": "collection:0", "profileId": parityID, "profileVersion": 1, "schemaHash": hash, "columns": []any{obj{"ordinal": 0, "name": "sigla", "dataType": "STRING", "distinctValues": 3}}}},
		{"urban.object.search", "READ_VERIFIED", obj{"canonicalType": "type", "publicationRef": parityID}, obj{"publicationRef": parityID, "state": "VISIBLE", "count": 1}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			checkProjection255(t, e, tc.body, func(obs obj, wait bool) obj {
				e.WaitRead = wait
				c := manifest.Capability{ToolName: tc.tool}
				if tc.tool == "source.api.read" {
					e.Valid = func(string, obj) bool { return true }
				}
				n := s.evaluateNext(e, c, tc.input, obs, false, tc.input["projection"] == analysis.BatchMode)
				if n["reasonCode"] != tc.reason {
					t.Fatalf("%s: %v", tc.tool, n)
				}
				return n
			})
		})
	}
}
