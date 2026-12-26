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
		{"ACTIVE", link, 3, "Restano fuori 3 righe in attesa di una decisione. Vedi le righe: " + page},
		{"HELD", link, 0, "Nel file su internet ci sono 27 righe. Gli aggiornamenti sono sospesi. Il conteggio completo non è ancora disponibile. Vedi le righe: " + page},
		{"STOPPED", nil, 0, "Il file non è più su internet"},
		{"ACTIVE", nil, 0, "Gestione dati aperti: " + page},
		{"ACTIVE", nil, 3, "In attesa di una decisione: 3. Il conteggio completo non è ancora disponibile. Vedi le righe: " + page},
		{"HELD", link, 30, "Gli aggiornamenti sono sospesi. In attesa di una decisione: 30. Il conteggio completo non è ancora disponibile. Vedi le righe: " + page},
		{"HELD", nil, 0, "Il conteggio completo non è ancora disponibile. Vedi le righe: " + page},
	} {
		obs := Object{"workflowState": "ACTIVE", "onboardingVersionId": id, "message": "CANARY",
			"openData": Object{"status": tc.status, "url": tc.url, "rows": 27, "reviewUrl": page}}
		data := obs["openData"].(Object)
		if tc.waiting > 0 {
			data["toDecide"] = tc.waiting
		}
		if tc.status == "ACTIVE" && tc.url != nil {
			data["excludedByPerson"] = 0
			data["excludedByRule"] = 0
			data["toDecide"] = tc.waiting
		}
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
		"openData": Object{"status": "ACTIVE", "url": base + "/test", "rows": 1, "excludedByPerson": 0, "excludedByRule": 0, "toDecide": 0, "reviewUrl": page}})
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
		for _, status := range []string{"ACTIVE", "HELD"} {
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
			if done["action"] != "DONE" || !strings.HasSuffix(msg, page) || strings.Contains(msg, "public.invalid") || strings.Contains(msg, "su internet") {
				t.Error(base, status, done)
			}
		}
	}
}

func TestCSVOpenDataReasons(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	t.Setenv(analysis.OpenDataBaseSetting, "https://public.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	data := Object{"status": "ACTIVE", "reviewUrl": page, "url": "https://public.invalid/test", "rows": 40, "excludedByPerson": 1, "excludedByRule": 2, "toDecide": 3}
	obs := Object{"workflowState": "ACTIVE", "onboardingVersionId": id, "openData": data}
	engine := signedEngine(t, Engine{})
	args := Object{"sourceId": "source", "onboardingVersionId": id}
	read := func() Object {
		raw, _ := json.Marshal(obs)
		return engine.CSVPracticeNext(args, obs, analysis.ReadCSVPracticeState(raw), nil)
	}
	msg := read()["userMessage"].(string)
	if !strings.Contains(msg, "Nel file su internet ci sono 40 righe. Restano fuori 1 per scelta di una persona, 2 per la regola e 3 in attesa di una decisione. Vedi le righe: "+page) {
		t.Error(msg)
	}
	data["excludedByRule"], data["toDecide"] = 0, 0
	if got := read()["userMessage"].(string); !strings.Contains(got, "Resta fuori 1 riga per scelta di una persona. Vedi le righe: "+page) {
		t.Fatal(got)
	}
	data["excludedByPerson"] = 0
	if got := read()["userMessage"].(string); strings.Contains(got, "fuori") || strings.Contains(got, "decisione") || strings.Contains(got, "disponibile") {
		t.Fatal(got)
	}
	delete(data, "excludedByRule")
	if got := read()["userMessage"].(string); !strings.Contains(got, "Il conteggio completo non è ancora disponibile.") {
		t.Fatal(got)
	}
	data["excludedByRule"] = 0
	for _, key := range []string{"excludedByPerson", "excludedByRule", "toDecide"} {
		saved := data[key]
		for _, bad := range []any{nil, -1, 1.5, "1", true, json.Number("9223372036854775808")} {
			data[key] = bad
			if ref := pollTarget(t, engine, read()); ref.Read != "source.onboarding.read" || ref.Args["onboardingVersionId"] != id {
				t.Errorf("%s accepted %v", key, bad)
			}
		}
		data[key] = saved
	}
}
