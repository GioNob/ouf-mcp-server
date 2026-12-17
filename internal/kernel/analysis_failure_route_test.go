package kernel

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Voce 111 (D-155): a refused analysis read never waits for the operator
// unless a person must repair a fault.
func TestAnalysisReadFailuresFollowTheTable(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range snapshot.ToolEligible() {
		if c.ToolName == "source.analysis.read" || c.ToolName == "ouf.wait" {
			registerUnavailableTool(s, c)
		}
	}
	identity := requestIdentity{Identity: orchestration.Identity{ActorType: "HUMAN", TenantID: "t", PrincipalID: "reader", Delegation: "fixture"}}
	ctx := context.WithValue(context.Background(), identityKey{}, identity)
	contract := nextContract(t)
	id := strings.Repeat("a", 64)
	status := nextstep.Object{"analysisId": id, "view": "STATUS"}

	// An unrecognized failure or an owner wait: the same read after a wait.
	for _, failure := range []error{errors.New("store down"), analysis.ErrCapacity} {
		next := checkNext(t, contract, s.summaryFailureFor(ctx, failure, id, status, nil))
		if next["action"] != "POLL" || next["tool"] != "ouf.wait" {
			t.Fatal("an unavailability must be retried after a wait", failure, next)
		}
		ref, err := s.waits.signer.Open(next["arguments"].(nextstep.Object)["waitRef"].(string), waitBinding(ctx))
		if err != nil || ref.Read != "source.analysis.read" || ref.Args["view"] != "STATUS" {
			t.Fatal("the wait must resume the same read", ref, err)
		}
	}

	// A malformed read: the agent corrects the named argument.
	invalid := nextstep.ArgumentProblems(`validating root: required: missing properties: ["analysisId"]`)
	next := checkNext(t, contract, s.summaryFailureFor(ctx, analysis.ErrInvalid, "", nextstep.Object{"view": "STATUS"}, invalid))
	if next["actor"] != "AGENT" || !strings.Contains(next["userMessage"].(string), "analysisId") {
		t.Fatal("a malformed read must be corrected by the agent", next)
	}

	// A fault that a person must repair is described to the operator.
	next = checkNext(t, contract, s.summaryFailureFor(ctx, orchestration.ErrServiceCredential, id, status, nil))
	if next["actor"] != "OPERATOR" || !strings.Contains(next["userMessage"].(string), "credenziale") {
		t.Fatal("a fault must be described", next)
	}
}
