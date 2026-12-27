package kernel

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A message too long is shortened before the last check. It used to replace
// the whole step with a stop for the operator.
func TestLongMessageKeepsItsStep(t *testing.T) {
	contract := nextContract(t)
	s := &workflowServer{nextSchema: contract, tools: map[string]registeredTool{}}
	long := "Il titolare non è pronto. " + strings.Repeat("Un dettaglio che può mancare. ", 20) + "Riprova dalla scheda."
	next := nextstep.ManualBlock("OWNER_NOT_READY", long, "AGENT")
	got := checkNext(t, contract, s.validateNext("source.analysis.read", workflowError(nextstep.Object{"code": "OWNER_NOT_READY", "next": next})))
	msg, _ := got["userMessage"].(string)
	if got["reasonCode"] != "OWNER_NOT_READY" || utf8.RuneCountInString(msg) > 400 ||
		!strings.HasPrefix(msg, "Il titolare non è pronto.") || !strings.HasSuffix(guidedBody(t, msg), "Riprova dalla scheda.") {
		t.Fatal(got)
	}
}

func TestRevision412780(t *testing.T) {
	r := onboardingProblem("source.onboarding.revision.prepare", &orchestration.Problem{Status: 412, Code: "ONB_REVIEW_STALE_VERSION"}, nil)
	if r == nil || !strings.Contains(r.StructuredContent.(nextstep.Object)["next"].(nextstep.Object)["userMessage"].(string), "versione") {
		t.Fatal("missing explanation")
	}
}

func guidedBody(t *testing.T, msg string) string {
	t.Helper()
	body, turn, ok := strings.Cut(msg, "\nAdesso: ")
	if !ok || turn == "" || strings.Contains(turn, "\n") || strings.Count(msg, "Adesso:") != 1 || utf8.RuneCountInString(msg) > 400 {
		t.Fatalf("invalid guidance %q", msg)
	}
	return body
}
