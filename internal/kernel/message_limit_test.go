package kernel

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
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
		!strings.HasPrefix(msg, "Il titolare non è pronto.") || !strings.HasSuffix(msg, "Riprova dalla scheda.") {
		t.Fatal(got)
	}
}
