package kernel

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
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
					checkProjection255(t, e, body, func(obs obj, wait bool) obj {
						engine := e
						engine.WaitRead = wait
						n := engine.Evaluate(manifest.Capability{NextPolicy: name}, policy, input, obs, false)
						if !manifest.CodelistEnabled() && n["reasonCode"] != r.Reason {
							t.Fatalf("unreached rule: %v", n)
						}
						if r.When["#incompleteColumn"] != "" && manifest.CodelistEnabled() {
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

func checkProjection255(t *testing.T, e nextstep.Engine, body nextstep.Object, step func(nextstep.Object, bool) nextstep.Object) {
	t.Helper()
	type obj = nextstep.Object
	var want string
	for _, wait := range []bool{false, true} {
		for _, enabled := range []bool{false, true} {
			t.Setenv(manifest.CodelistSetting, fmt.Sprint(enabled))
			page := ownerObject(&mcp.CallToolResult{StructuredContent: body})
			if enabled {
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
			if enabled {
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
			if !enabled && !wait {
				want = string(raw)
			} else if string(raw) != want && !(enabled && strings.HasPrefix(want, `["CALL_TOOL","DISTINCT_VALUES_PAGE",`)) {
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
		{"source.api.read", "PLAN_UNIT_DISCOVERY", obj{"view": "UNIT"}, obj{"status": "READY", "unitRef": "collection:0", "profileId": parityID, "profileVersion": 1, "schemaHash": hash, "columns": []any{obj{"name": "sigla", "distinctValues": 3}}}},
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
