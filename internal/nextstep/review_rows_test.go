package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestReviewRowExclusion(t *testing.T) {
	e := Engine{Valid: func(string, Object) bool { return true }}
	for _, offers := range []*analysis.CSVMeaningOffers{nil, {}} {
		_, next := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, analysis.CSVRevision{State: "PASS", MeaningOffers: offers}, time.Now().Add(time.Hour))
		msg, _ := next["userMessage"].(string)
		if !strings.Contains(msg, "pagina protetta") || !strings.Contains(msg, "prima di approvare") || !strings.Contains(msg, "esclud") || runes(msg) > messageMax {
			t.Fatal(next)
		}
	}
}
