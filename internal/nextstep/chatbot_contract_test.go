package nextstep

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestChatbotDecisions(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	fixture := func(name string) []byte {
		b, e := os.ReadFile("../testdata/chatbot/" + name + ".json")
		if e != nil {
			t.Fatal(e)
		}
		return b
	}
	// Onboarding ChatbotContractTest:631, CodelistChatProjection:117-120.
	var refusal struct{ CodelistSummaries []json.RawMessage }
	if json.Unmarshal(fixture("csv-vocabulary-abstain"), &refusal) != nil || len(refusal.CodelistSummaries) != 1 {
		t.Fatal("summary")
	}
	s, ok := codelistv2.ParsePublic(refusal.CodelistSummaries[0])
	if !ok {
		t.Fatal("invalid vocabulary")
	}
	rev := analysis.CSVRevision{State: analysis.CSVRefused, MeaningOffers: &analysis.CSVMeaningOffers{}, MeaningReview: &analysis.CSVMeaningProgress{Total: 2}, CodelistSummaries: []analysis.CodelistSummary{{Public: s, Field: s.Field, Contract: s.Contract, Status: s.Status}}}
	station, next := csvTestEngine(t).CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, rev, time.Now().Add(time.Hour))
	if station != "PROPOSE" || !strings.Contains(next["userMessage"].(string), "non riconosce i valori della colonna f1") {
		t.Fatal(next)
	}
	var pin analysis.CSVPin
	json.Unmarshal(fixture("csv-pin"), &pin)
	for code, word := range map[string]string{"UNKNOWN": "non è stata verificata", "COMPLETE_UNIQUE": "completa e univoca", "MISSING": "mancanti", "REPEATED": "ripetuti", "MISSING_AND_REPEATED": "mancanti e ripetuti"} {
		msg := csvKeyPrompt([]string{"Codice"}, &analysis.CSVKeyQuestion{Decision: code})
		if !strings.Contains(msg, word) || !strings.Contains(msg, "?") || strings.Contains(msg, "0") {
			t.Error(msg)
		}
	}
	for _, name := range []string{"csv-key-alternative", "csv-quarantine-total"} {
		var reply struct {
			Code, ReviewURL string
			RowOutcome      json.RawMessage
		}
		json.Unmarshal(fixture(name), &reply)
		rev := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{reply.Code}, ReasonsURL: reply.ReviewURL, RowOutcome: orchestration.PublicRows(reply.RowOutcome, 3)}
		if name == "csv-key-alternative" {
			rev.KeyReturn = &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: "Codice", Better: "Quantita"}}}
		}
		_, n := (Engine{}).CSVNext(strings.Repeat("a", 64), pin, rev, time.Now().Add(time.Hour))
		msg, _ := n["userMessage"].(string)
		if n["action"] != "BLOCKED" || name == "csv-key-alternative" && (!strings.Contains(msg, "Quantita") || !strings.Contains(msg, "?") || strings.Contains(msg, "0")) || name == "csv-quarantine-total" && (!strings.Contains(msg, reply.ReviewURL) || n["actor"] != "HUMAN_THS") {
			t.Error(n)
		}
	}
}
