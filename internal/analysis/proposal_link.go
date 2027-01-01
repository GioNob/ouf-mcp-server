package analysis

import (
	"context"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// PracticeProposalReads bounds the owner state reads of one practice list:
// each read is an admitted owner call (voce 110).
const PracticeProposalReads = 5

// ProposalLinkStore keeps which term proposals a practice issued, so that a
// new chat can list them from the analysis alone (voce 110). Only the owner
// of the practice writes or reads its links; any other scope gets ErrScope.
type ProposalLinkStore interface {
	LinkProposal(ctx context.Context, scope Scope, analysisID, commandKey string) error
	PracticeProposals(ctx context.Context, scope Scope, analysisID string, offset, limit int) (keys []string, more bool, err error)
}

// LinkProposal records a proposal command under its practice. The link only
// serves the practice list: a store without links, or a failed write, never
// stops the proposal itself.
func LinkProposal(ctx context.Context, store any, i orchestration.Identity, analysisID, commandKey string) {
	links, ok := store.(ProposalLinkStore)
	if !ok || ValidateID(analysisID) != nil || commandKey == "" {
		return
	}
	_ = links.LinkProposal(ctx, IdentityScope(i), analysisID, commandKey)
}
