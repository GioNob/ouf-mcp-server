package kernel

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestCSVVersionNextContract(t *testing.T) {
	token := strings.Repeat("a", 64)
	plan := nextstep.Object{"commandKey": uuid.NewString(), "mode": "BATCH_V1", "assetId": uuid.NewString(), "unitProfileRef": nextstep.Object{"profileId": uuid.NewString(), "unitRef": "table:0", "profileVersion": 1, "schemaHash": "sha256:" + token}, "tableDiscoveryVersion": 1}
	contract := nextContract(t)
	for _, state := range []string{"BASE_CHANGED", "DESTINATION_REQUIRED"} {
		q := analysis.CSVQuestion{State: state, Options: []analysis.CSVOption{{Name: "Primo", Token: token}, {Name: "Secondo", Token: token}, {Token: token}, {More: true, Token: token}}}
		for _, next := range []nextstep.Object{nextstep.CSVQuestion(plan, q), nextstep.CSVVersionBlock("CSV_ROLE"), nextstep.CSVCurrent()} {
			raw, _ := json.Marshal(next)
			var value any
			if json.Unmarshal(raw, &value) != nil || len(raw) > analysis.BatchMaxResultBytes {
				t.Fatal("envelope", len(raw))
			}
			if err := contract.Validate(value); err != nil {
				t.Fatal(err)
			}
		}
	}
}
