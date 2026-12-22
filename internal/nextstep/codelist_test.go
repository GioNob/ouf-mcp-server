package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCodelistV16V17(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	e := Engine{Valid: func(string, Object) bool { return true }}
	for status, word := range map[string]string{"VERIFIED": "verifica", "VERIFIED_PARTIAL": "conteggi", "AMBIGUOUS_SCHEME": "Che cosa", "NO_MATCH": "locale", "STALE": "nuova verifica"} {
		r := analysis.CSVRevision{State: "BLOCKED", CodelistSummaries: []analysis.CodelistSummary{{Field: "f1", Status: status}}}
		if strings.HasPrefix(status, "VERIFIED") {
			r.State = "PASS"
		}
		station, n := e.CSVNext("batch", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		if (station == "THS") != (r.State == "PASS") || !strings.Contains(n["userMessage"].(string), word) {
			t.Error(status, n)
		}
		if station == "THS" && n["tool"] != "source.onboarding.review.prepare" {
			t.Error(n)
		}
	}
}
