package kernel

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

// The worker can save the practice while the chat prepares its card. Nothing
// was sent: the person must be led back to the practice, never stopped.
func TestPreparationOvertakenByWorker(t *testing.T) {
	s, ctx, _, store := csvSearchFixture(t)
	id, e := store.draft.Start.ID, s.engine(ctx)
	next := reviewBindingNext(e, id, fmt.Errorf("saving: %w", analysis.ErrConflict))
	args, _ := next["arguments"].(nextstep.Object)
	if next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" || args["analysisId"] != id || args["view"] != "ROW_MODEL" ||
		!strings.Contains(fmt.Sprint(next["userMessage"]), "continuo da solo") {
		t.Fatal(next)
	}
	// Every other refusal keeps its own answer.
	for _, err := range []error{nil, analysis.ErrScope, analysis.ErrProfile, errors.New("other")} {
		if got := reviewBindingNext(e, id, err); got != nil {
			t.Fatal(err, got)
		}
	}
	if got := reviewBindingNext(e, "", analysis.ErrConflict); got != nil {
		t.Fatal(got)
	}
}
