package manifest

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
)

func TestCanonicalManifestIsCompleteAndClosed(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	tools := s.ToolEligible()
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.ToolName)
		if (tool.MCPClass != "MCP_TOOL" && tool.MCPClass != "MCP_PROPOSAL_ONLY") || !tool.ToolEligible {
			t.Fatalf("tool registry contains non-tool capability: %#v", tool)
		}
		if len(tool.InputSchema) == 0 || strings.Contains(strings.ToLower(string(tool.InputSchema)), `"sql"`) {
			t.Fatalf("tool registry contains unsafe schema for %s", tool.ToolName)
		}
	}
	sort.Strings(names)
	want := []string{
		"authorization.permissions.propose",
		"authorization.permissions.read",
		"authorization.proposal.read",
		"ouf.ingestion.acquisition.read",
		"ouf.ingestion.delta.read",
		"ouf.ingestion.history",
		"ouf.ingestion.status",
		"ouf.operations.explain",
		"ouf.operations.incidents",
		"ouf.operations.summary",
		"ouf.system.status",
		"ouf.wait",
		"semantic.approval.request",
		"semantic.discovery.adopt",
		"semantic.discovery.candidates",
		"semantic.discovery.request",
		"semantic.discovery.status",
		"semantic.get",
		"semantic.proposal.read",
		"semantic.propose",
		"semantic.review.prepare",
		"semantic.search",
		"source.analysis.decide",
		"source.analysis.plan",
		"source.analysis.read",
		"source.analysis.renewal.propose",
		"source.analysis.step",
		"source.api.bindings.read",
		"source.api.cadence.set",
		"source.api.collections.read",
		"source.api.collections.select",
		"source.api.prepare",
		"source.api.read",
		"source.api.registration.prepare",
		"source.file.preview",
		"source.file.profile",
		"source.file.upload",
		"source.onboarding.create",
		"source.onboarding.notices.read",
		"source.onboarding.read",
		"source.onboarding.review.prepare",
		"source.onboarding.revision.prepare",
		"source.onboarding.revision.read",
		"urban.acquisition.read",
		"urban.object.related_search",
		"urban.object.search",
	}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("unexpected tool registry names=%v want=%v", names, want)
	}
}

func TestTrustedHumanCapabilityCannotBecomeTool(t *testing.T) {
	s := validTestSnapshot()
	s.Capabilities[0].MCPClass = "TRUSTED_HUMAN_ONLY"
	if err := s.Validate(); err == nil {
		t.Fatal("expected fail-closed classification error")
	}
}

func TestArbitraryQuerySurfaceIsRejected(t *testing.T) {
	s := validTestSnapshot()
	s.Capabilities[0].InputSchema = json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"sql":{"type":"string"}}}`)
	if err := s.Validate(); err == nil {
		t.Fatal("expected forbidden query surface error")
	}
}

func validTestSnapshot() *Snapshot {
	return &Snapshot{Version: "1", NextPolicies: map[string]Policy{
		"test": {Read: "test.safe", Rules: []Rule{{Action: "BLOCKED"}}},
	}, Capabilities: []Capability{{
		ToolName: "test.safe", CapabilityID: "test.safe", Purpose: "test", UseWhen: []string{"x"}, DoNotUseWhen: []string{"y"},
		PreferredAlternatives: []string{"safe"}, OperationalLimits: json.RawMessage(`{"max":1}`), ResultSemantics: "none",
		SecurityNotes: []string{"none"}, MCPClass: "MCP_TOOL", ToolEligible: true, NextPolicy: "test",
		Owner: "mcp", OperationClass: "READ", PublicationState: "ACTIVE", RequiredAuthorization: "test.safe",
		GatewayBindingRef: "capability://test.safe", BaseCostEnvelope: json.RawMessage(`{}`), ConditionalCost: json.RawMessage(`{}`),
		InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false}`),
	}}}
}
