package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVExecutionMessage(t *testing.T) {
	for code, want := range map[string]string{"DUPLICATE": "puoi leggerli", "CSV_NEW_STOP": "THS", "RSSMRA80A01H501U": "THS", "VOCABULARY": "vocabolario", "DUPLICATE_WITHDRAWN": "ritirata"} {
		_, next := (Engine{}).CSVNext("", analysis.CSVPin{}, analysis.CSVRevision{State: analysis.CSVExecutionBlocked, ExecutionStop: code}, time.Time{})
		msg, _ := next["userMessage"].(string)
		if !strings.Contains(msg, want) || strings.Contains(msg, code) || code == "DUPLICATE" && !strings.Contains(msg, "contenuto nuovo") {
			t.Error(code, msg)
		}
	}
}
