package nextstep

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVOpenDataMessages(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	t.Setenv("MCP_OPEN_DATA_PUBLIC_BASE_URL", "https://public.invalid/prefix")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	const link = "https://public.invalid/prefix/test"
	for _, tc := range []struct {
		status  string
		url     any
		waiting int
		want    string
	}{
		{"OFF", nil, 0, "I dati sono in ouf. Se vuoi, puoi anche pubblicarli su internet: " + page},
		{"ACTIVE", link, 0, "Il file è su internet con 27 righe: " + link + ". Si aggiorna da solo"},
		{"ACTIVE", link, 3, "3 righe aspettano una tua scelta prima di uscire: " + page},
		{"HELD", link, 0, "Il file su internet è fermo all'ultima versione buona. Per farlo ripartire: " + page},
		{"STOPPED", nil, 0, "Il file non è più su internet"},
		{"ACTIVE", nil, 0, "Gestione dati aperti: " + page},
		{"ACTIVE", nil, 3, "3 righe aspettano una tua scelta prima di uscire: " + page},
		{"HELD", nil, 0, "Gestione dati aperti: " + page},
	} {
		obs := Object{"workflowState": "ACTIVE", "onboardingVersionId": id, "message": "CANARY",
			"openData": Object{"status": tc.status, "url": tc.url, "rows": 27, "toDecide": tc.waiting, "reviewUrl": page}}
		raw, _ := json.Marshal(obs)
		state := analysis.ReadCSVPracticeState(raw)
		done := (Engine{}).CSVPracticeNext(nil, obs, state, nil)
		msg, _ := done["userMessage"].(string)
		if done["action"] != "DONE" || !strings.Contains(msg, tc.want) || !strings.HasSuffix(msg, page) || runes(msg) > 400 || strings.Contains(msg, "CANARY") {
			t.Fatal(tc.status, done)
		}
		if tc.url == nil && (strings.Contains(msg, "è su internet") || strings.Contains(msg, "ultima versione buona")) {
			t.Fatal("no receipt of a public file", msg)
		}
		obs["workflowState"] = "APPROVED"
		raw, _ = json.Marshal(obs)
		wait := step("POLL", CSVProgress, "Attendo.")
		next := (Engine{}).CSVPracticeNext(nil, obs, analysis.ReadCSVPracticeState(raw), wait)
		if next["action"] != "POLL" || next["userMessage"] != "Attendo." {
			t.Fatal(next)
		}
	}
}

func TestCSVOpenDataLongAddress(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	base := "https://public.invalid/" + strings.Repeat("x", 300)
	t.Setenv("MCP_OPEN_DATA_PUBLIC_BASE_URL", base)
	raw, _ := json.Marshal(Object{"workflowState": "ACTIVE", "onboardingVersionId": id,
		"openData": Object{"status": "ACTIVE", "url": base + "/test", "rows": 1, "toDecide": 0, "reviewUrl": page}})
	state := analysis.ReadCSVPracticeState(raw)
	next := apiDone("READ_VERIFIED", "Dati disponibili.", "SUCCEEDED")
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: state.Visibility})
	msg := next["userMessage"].(string)
	if runes(msg) > 400 || !strings.HasSuffix(msg, page) || strings.Contains(msg, "public.invalid") || !strings.Contains(msg, "1 riga. Si aggiorna da solo") {
		t.Fatal(msg)
	}
}

// A public address that does not match ours never stops the person: the data
// are published in OUF and the management page is shown.
func TestCSVOpenDataOtherAddress(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	for _, base := range []string{"", "https://renamed.invalid/prefix"} {
		t.Setenv(analysis.OpenDataBaseSetting, base)
		for _, status := range []string{"ACTIVE", "HELD", "STOPPED", "OFF"} {
			obs := Object{"workflowState": "ACTIVE", "onboardingVersionId": id,
				"openData": Object{"status": status, "url": "https://public.invalid/prefix/test", "rows": 27, "toDecide": 0, "reviewUrl": page}}
			raw, _ := json.Marshal(obs)
			done := (Engine{}).CSVPracticeNext(nil, obs, analysis.ReadCSVPracticeState(raw), nil)
			msg, _ := done["userMessage"].(string)
			if base == "" {
				if !strings.Contains(msg, openDataOff) || !strings.HasSuffix(msg, page) || strings.Contains(msg, "puoi anche pubblicarli") {
					t.Error(done)
				}
				continue
			}
			if done["action"] != "DONE" || !strings.HasSuffix(msg, "Gestione dati aperti: "+page) || strings.Contains(msg, "public.invalid") || strings.Contains(msg, "su internet") {
				t.Error(base, status, done)
			}
		}
	}
}
