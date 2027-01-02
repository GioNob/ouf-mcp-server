package kernel

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestCSVVersionNextContract(t *testing.T) {
	token := strings.Repeat("a", 64)
	plan := nextstep.Object{"commandKey": uuid.NewString(), "mode": "BATCH_V1", "assetId": uuid.NewString(), "unitProfileRef": nextstep.Object{"profileId": uuid.NewString(), "unitRef": "table:0", "profileVersion": 1, "schemaHash": "sha256:" + token}, "tableDiscoveryVersion": 1}
	contract := nextContract(t)
	engine := nextstep.Engine{Valid: func(tool string, _ nextstep.Object) bool { return tool == "source.analysis.plan" }}
	plan["csvChoice"], plan["destination"] = token, nextstep.Object{"mode": "NEW"}
	for _, code := range []string{analysis.CSVOpeningOver, analysis.CSVOpeningResumed, "BUDGET_EXHAUSTED", "CSV_KEY_CHANGE", "CSV_BLOCKED"} {
		fresh := uuid.NewString()
		next := engine.CSVRestart(plan, analysis.CSVVersionRefusal{Code: code, Restart: fresh})
		raw, _ := json.Marshal(next)
		var value any
		if json.Unmarshal(raw, &value) != nil {
			t.Fatal("envelope")
		}
		if err := contract.Validate(value); err != nil {
			t.Fatal(code, err)
		}
		step := next
		human := code != analysis.CSVOpeningOver && code != analysis.CSVOpeningResumed
		if human {
			step = next["alternatives"].([]nextstep.Object)[0]
			if step["action"] != "WAIT_FOR_HUMAN" {
				t.Fatal("only the person starts again", step)
			}
		} else if step["action"] != "CALL_TOOL" {
			t.Fatal(code, step)
		}
		args := step["arguments"].(nextstep.Object)
		if step["tool"] != "source.analysis.plan" || args["commandKey"] != fresh || args["csvChoice"] != nil || args["destination"] != nil || args["assetId"] != plan["assetId"] || plan["commandKey"] == fresh {
			t.Fatal(code, step)
		}
		if msg := next["userMessage"].(string); strings.Contains(string(raw), "assistenza") || strings.Contains(msg, code) || !strings.Contains(string(raw), "file") {
			t.Fatal(msg)
		}
	}
	delete(plan, "csvChoice")
	delete(plan, "destination")
	for _, state := range []string{"BASE_CHANGED", "DESTINATION_REQUIRED"} {
		q := analysis.CSVQuestion{State: state, Options: []analysis.CSVOption{{Number: 1, Token: token}, {Number: 2, Token: token}, {Token: token}, {More: true, Token: token}}}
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

func TestB3DestinationNext(t *testing.T) {
	t.Setenv(manifest.CSVVersionSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://fixture.invalid/")
	s, ctx, _, _ := csvSearchFixture(t)
	const tool = "source.analysis.plan"
	for _, cap := range s.manifest.ToolEligible() {
		if cap.ToolName == tool {
			registerAnalysisTool(s, cap, s.manifest, nil)
		}
	}
	ref := "00000000-0000-4000-8000-000000000022"
	token := strings.Repeat("a", 64)
	plan := nextstep.Object{"commandKey": uuid.NewString(), "mode": analysis.BatchMode, "assetId": uuid.NewString(), "unitProfileRef": nextstep.Object{"profileId": uuid.NewString(), "unitRef": "table:0", "profileVersion": 1, "schemaHash": "sha256:" + token}, "tableDiscoveryVersion": 1, "destination": nextstep.Object{"name": "private"}}
	contract := nextContract(t)
	for _, q := range []analysis.CSVQuestion{
		{State: "DESTINATION_REQUIRED", LegacyLists: true, SelectionRef: ref},
		{State: "CSV_EXPIRED", PageToken: token},
		{State: "CSV_WITHDRAWN", PageToken: token},
		{State: "DESTINATION_REQUIRED", PageToken: token, Options: []analysis.CSVOption{{Number: 1, Token: token}, {Token: token}, {More: true, Token: token}}},
	} {
		raw := localBatchResult(nextstep.Object{"mode": analysis.BatchMode, "state": q.State}, nextstep.CSVQuestion(plan, q))
		delete(raw.Meta, batchResultMeta)
		result := s.finalizeBatch(tool, s.decorateResult(ctx, s.tools[tool], plan, raw, true))
		body := assertBatchWire(t, contract, result)
		next := body["next"].(nextstep.Object)
		wire, _ := json.Marshal(result)
		if result.IsError || strings.Contains(string(wire), "private") || next["reasonCode"] != q.State {
			t.Fatal("unsafe or missing next", q.State)
		}
		if q.SelectionRef != "" {
			msg := next["userMessage"].(string)
			if !strings.Contains(msg, "https://fixture.invalid/trusted-human/onboarding/?view=destinations&selectionRef="+ref) || !strings.Contains(msg, "non si possono aggiornare") {
				t.Fatal("lost THS link or explanation")
			}
		}
		for _, v := range next["alternatives"].([]any) {
			option := v.(nextstep.Object)
			args := option["arguments"].(nextstep.Object)
			if option["tool"] != tool || option["action"] != "WAIT_FOR_HUMAN" || args["commandKey"] != plan["commandKey"] || args["destination"] != nil || args["selectionRef"] != nil || (args["csvChoice"] == nil) != (q.SelectionRef != "") {
				t.Fatal("lost continuation")
			}
		}
	}
}
