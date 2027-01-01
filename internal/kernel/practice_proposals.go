package kernel

import (
	"context"
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Fields of an owner proposal read that describe it in the practice list.
var practiceProposalFields = []string{"state", "allowedActions", "semanticId", "artifactType", "revisionId", "semanticVersion"}

// practiceProposals lists the term proposals of a practice with their state
// (voce 110). It is local to MCP: the owner of the practice is checked by the
// link store, each state is an ordinary owner read by commandKey, and next
// follows the decision policy of the first proposal that still needs a step. A
// closed one, such as a refusal, is told only when nothing else is under way.
func (s *workflowServer) practiceProposals(ctx context.Context, c manifest.Capability, service *orchestration.Service, id string, offset int) *mcp.CallToolResult {
	i, ok := ctx.Value(identityKey{}).(requestIdentity)
	if !ok {
		return actorOrDelegationDenial(i, ok)
	}
	links, linked := service.Admission.(analysis.ProposalLinkStore)
	if !linked {
		return batchReadFailure(id, analysis.ErrUnavailable)
	}
	keys, more, err := links.PracticeProposals(ctx, analysis.IdentityScope(i.Identity), id, offset, analysis.PracticeProposalReads)
	if err != nil {
		return batchReadFailure(id, err)
	}
	engine := s.engine(ctx)
	policy := s.manifest.NextPolicies[c.NextPolicy]
	items := make([]any, 0, len(keys))
	var next, closed, settled nextstep.Object
	reads := 0
	for _, key := range keys {
		item := nextstep.Object{"commandKey": key}
		items = append(items, item)
		if next != nil || reads == analysis.PracticeProposalReads {
			continue
		}
		reads++
		input := nextstep.Object{"commandKey": key, "analysisId": id}
		args, _ := json.Marshal(nextstep.Object{"commandKey": key})
		result, _, err := invoke(ctx, c, s.manifestChecksum, args, service, 1, 262144)
		if err != nil || result == nil || result.IsError {
			// The failure keeps its class: a retryable read is retried later.
			owner := nextstep.Object{}
			if result != nil {
				owner = ownerObject(result)
			}
			next = engine.Evaluate(c, policy, input, owner, true)
			continue
		}
		owner := ownerObject(result)
		for _, field := range practiceProposalFields {
			if v, present := owner[field]; present {
				item[field] = v
			}
		}
		step := engine.Evaluate(c, policy, input, owner, false)
		switch owner["state"] {
		case "ACTIVE":
			if settled == nil {
				settled = step
			}
		case "REJECTED", "EXPIRED", "VALIDATION_FAILED", "DEPRECATED", "RETIRED":
			if closed == nil {
				closed = step
			}
		default:
			next = step
		}
	}
	if next == nil && more {
		next = engine.PracticeProposalPage(id, offset+reads)
	}
	if next == nil {
		next = closed
	}
	if next == nil {
		next = settled
	}
	if next == nil {
		next = engine.BatchPageNext(nextstep.Object{"analysisId": id}, false)
	}
	body := nextstep.Object{"analysisId": id, "proposals": items, "statesRead": reads}
	if more {
		body["more"] = true
	}
	return localBatchResult(body, next)
}
