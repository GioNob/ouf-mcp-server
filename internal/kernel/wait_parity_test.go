package kernel

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Compare the entire next after one admitted machine read. Only the fresh UUID for a new semantic discovery is
// normalized. A repeated refusal, retry or unchanged human decision keeps the
// wait's own clock/attempt. STATUS and human review can keep polling or
// request a full page because the observation omits draft/CSV choices.
// Legacy STATUS errors use BatchNext (TestRunningStatusWaitKeepsTheStepOfAnError).
func TestWaitReadParity(t *testing.T) {
	for _, enabled := range []string{"true", "false"} {
		t.Run("rowModelV2="+enabled, func(t *testing.T) {
			t.Setenv(manifest.RowModelSetting, enabled)
			t.Setenv(manifest.RowModelV2Setting, enabled)
			checkWaitReadParity(t)
		})
	}
}

func checkWaitReadParity(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range m.Capabilities {
		if c.NextPolicy == "sourceAPI" {
			m.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
	type obj = nextstep.Object
	const id = "11111111-1111-4111-8111-111111111111"
	hash := strings.Repeat("a", 64)
	inputs := map[string]obj{
		"urban.object.related_search":     {"anchorObjectId": id, "anchorTypeCode": "A", "relationIri": "urn:test:r", "direction": "OUTBOUND", "targetTypeCodes": []string{"B"}, "limit": 1},
		"ouf.system.status":               {},
		"ouf.ingestion.status":            {"sourceId": "source"},
		"ouf.ingestion.history":           {},
		"ouf.operations.incidents":        {},
		"ouf.operations.explain":          {"incidentId": id},
		"ouf.operations.summary":          {},
		"authorization.permissions.read":  {"view": "CAPABILITIES"},
		"authorization.proposal.read":     {"proposalId": id},
		"semantic.proposal.read":          {"commandKey": id},
		"urban.object.search":             {"type": "urn:test:Place"},
		"source.file.preview":             {"view": "ASSETS"},
		"source.file.upload.status":       {"handoffId": id},
		"semantic.search":                 {"q": "place"},
		"semantic.get":                    {"semanticId": "urn:test:Place", "revisionId": id, "publicationSetId": id},
		"source.onboarding.read":          {"sourceId": "source", "onboardingVersionId": id},
		"source.onboarding.revision.read": {"sourceId": "source", "onboardingVersionId": id},
		"ouf.ingestion.acquisition.read":  {"sourceId": "source", "runId": id},
		"urban.acquisition.read":          {"sourceId": "source", "runId": id},
		"semantic.discovery.status":       {"requestId": id},
		"semantic.discovery.candidates":   {"requestId": id},
		"source.analysis.read":            {"analysisId": hash},
		"semantic.discovery.assess":       {"analysisId": hash, "expectedRevision": 1, "target": obj{"ordinal": 0, "targetRef": hash}},
		"source.api.bindings.read":        {},
		"source.api.collections.read":     {"bindingRef": "gateway://sources/test"},
		"source.api.read":                 {"sourceId": "source"},
		"ouf.ingestion.delta.read":        {"sourceId": "source"},
		"source.onboarding.notices.read":  {},
	}
	if manifest.RowModelV2Enabled() {
		delete(inputs, "semantic.discovery.assess") // COMMAND in v2
	}
	synctest.Test(t, func(t *testing.T) {
		s, err := newWorkflowServer(nil, m, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{TenantID: "tenant", PrincipalID: "reader", Delegation: "fixture"}})
		for _, c := range m.ToolEligible() {
			if c.ToolName == "source.file.upload" {
				c.ToolName, c.OperationClass, c.InputSchema = "source.file.upload.status", "READ", c.HandoffInputSchema
			}
			var schema jsonschema.Schema
			if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
				t.Fatal(err)
			}
			input, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			s.tools[c.ToolName] = registeredTool{capability: c, input: input, limit: 1 << 20}
		}
		for name, tool := range s.tools {
			c := tool.capability
			if name == "ouf.wait" || (c.OperationClass != "READ" && c.OperationClass != "SEARCH") {
				continue
			}
			args := inputs[name]
			delete(inputs, name)
			if !s.valid(name, args) {
				t.Errorf("missing valid selector: %s", name)
				continue
			}
			for _, failed := range []bool{false, true} {
				body := obj{"state": "SUCCEEDED", "count": 1, "items": []any{}}
				if manifest.RowModelV2Enabled() && name == "source.onboarding.read" {
					body = obj{"sourceId": "source", "onboardingVersionId": id, "version": 1, "lockVersion": 1, "profileHash": "sha256:" + hash, "revision": 1, "reasonCode": "EXECUTION_PROPOSAL_REQUIRED", "missingSections": []string{"udp.resolution"}}
				}
				if name == "ouf.ingestion.status" {
					body = obj{"sourceId": "source", "runState": "SUCCEEDED"}
				}
				if failed {
					body = obj{"code": "NO_APPLICABLE_GRANT", "retryable": false}
				}
				reply := func() *mcp.CallToolResult { return &mcp.CallToolResult{IsError: failed, StructuredContent: body} }
				reads := 0
				tool.run = func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) { reads++; return reply(), nil }
				s.tools[name] = tool
				refusal := obj{"code": "TOOL_SELECTION_STALL", "retryable": true, "retryAfterSeconds": 1, "windowEndsAt": time.Now().Add(time.Second).Format(time.RFC3339Nano)}
				poll := s.engine(ctx).Evaluate(c, m.NextPolicies[c.NextPolicy], args, refusal, true)
				params, _ := poll["arguments"].(obj)
				token, _ := params["waitRef"].(string)
				if token == "" {
					t.Errorf("%s: %v", name, poll)
					break
				}
				raw, _ := json.Marshal(obj{"params": obj{"name": "ouf.wait", "arguments": params}})
				var req mcp.CallToolRequest
				if err := json.Unmarshal(raw, &req); err != nil {
					t.Fatal(err)
				}
				resumed := s.wait(ctx, &req, token)
				direct := s.decorate(ctx, tool, args, reply())
				got, want := ownerObject(resumed)["next"], ownerObject(direct)["next"]
				if manifest.RowModelV2Enabled() && name == "source.onboarding.read" && !failed && want.(obj)["reasonCode"] != "CSV_REQUIREMENTS_COMPILED" {
					t.Errorf("missing CSV projection: %v", want)
				}
				if name == "semantic.search" && !failed {
					for _, step := range []any{got, want} {
						alt := step.(obj)["alternatives"].([]any)[0].(obj)["arguments"].(obj)
						if err := uuid.Validate(alt["idempotencyKey"].(string)); err != nil {
							t.Fatal(err)
						}
						delete(alt, "idempotencyKey")
					}
				}
				if reads != 1 || got == nil || !reflect.DeepEqual(got, want) {
					t.Errorf("%s failed=%t reads=%d wait=%v direct=%v", name, failed, reads, got, want)
				}
			}
		}
		for name := range inputs {
			t.Errorf("untested read %s", name)
		}
	})
}
