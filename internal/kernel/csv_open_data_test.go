package kernel

import (
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVOpenDataChat(t *testing.T) {
	csvOutcomeSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		pin := table.store.start.CSV.Pin
		page := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		body := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 1)
		body["workflowState"], body["reasonCode"], body["allowedActions"] = "ACTIVE", "PUBLICATION_ACTIVE", []string{"NONE"}
		body["publishedDataUrl"] = page
		data := nextstep.Object{"status": "OFF", "url": nil, "rows": 0, "toDecide": 0, "reviewUrl": page}
		body["openData"] = data
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.CapabilityID != "ouf.managed-source.onboarding.read" {
				t.Fatal("unexpected work", r.CapabilityID)
			}
			return batchDecisionOwnerReply(body)
		})
		session := table.connect(t)
		defer session.Close()
		for _, rule := range []string{"solo link di gestione", "attendi seguendo next", "leggibile da chi accede a ouf", "non chiedere valori"} {
			if !strings.Contains(session.InitializeResult().Instructions, rule) {
				t.Fatal(rule)
			}
		}
		for i := range 3 {
			if i == 2 {
				data["private"] = "CANARY"
			}
			args := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: args})
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			raw, _ := json.Marshal(res)
			msg := checkStep(t, res)["userMessage"].(string)
			if strings.Contains(string(raw), "openData") || strings.Contains(string(raw), "CANARY") ||
				strings.Contains(msg, "Se vuoi") != (i == 0) || !strings.HasSuffix(msg, page) || utf8.RuneCountInString(msg) > 400 {
				t.Fatal(i, string(raw))
			}
		}
	})
}
