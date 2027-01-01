package postgres

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// Voce 110: only the owner of a practice links and lists its proposals.
func TestPracticeProposalLinksStayWithTheOwner(t *testing.T) {
	ctx, s, scope, p, m := analysisFixture(t, 1)
	plan, err := analysis.Build(scope, p, m, 0, []analysis.Work{searchWork(0)})
	if err != nil {
		t.Fatal(err)
	}
	view, err := s.PlanAnalysis(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	other := scope
	other.Principal = "other"
	for n := range 3 {
		key := fmt.Sprint("proposal-", n)
		if err := s.LinkProposal(ctx, scope, view.ID, key); err != nil {
			t.Fatal(err)
		}
		if err := s.LinkProposal(ctx, scope, view.ID, key); err != nil {
			t.Fatal("a repeated link must be idempotent", err)
		}
	}
	if err := s.LinkProposal(ctx, other, view.ID, "foreign"); err != nil {
		t.Fatal(err)
	}
	keys, more, err := s.PracticeProposals(ctx, scope, view.ID, 0, 2)
	if err != nil || !more || !slices.Equal(keys, []string{"proposal-0", "proposal-1"}) {
		t.Fatal(keys, more, err)
	}
	keys, more, err = s.PracticeProposals(ctx, scope, view.ID, 2, 2)
	if err != nil || more || !slices.Equal(keys, []string{"proposal-2"}) {
		t.Fatal(keys, more, err)
	}
	keys, more, err = s.PracticeProposals(ctx, scope, view.ID, 0, 10)
	if err != nil || more || len(keys) != 3 || slices.Contains(keys, "foreign") {
		t.Fatal(keys, more, err)
	}
	if _, _, err := s.PracticeProposals(ctx, other, view.ID, 0, 10); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("another person listed the practice", err)
	}
}
