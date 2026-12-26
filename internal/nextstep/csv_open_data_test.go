package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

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
		{"ACTIVE", link, 3, "Restano fuori 3 righe in attesa di una decisione. Si aggiorna da solo. Vedi le righe: " + page},
		{"HELD", link, 0, "Il file è su internet con 27 righe: " + link + ". Gli aggiornamenti sono sospesi. Il conteggio completo non è ancora disponibile. Vedi le righe: " + page},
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

// The rows held at the load are already told: the reasons of the public file
// must not count them twice, and the address of the file stays.
func TestCSVOpenDataKeepsTheAddressWithLongHosts(t *testing.T) {
	const origin = "https://servizi.dati.example.org:59443"
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	const id = "11111111-1111-4111-8111-111111111111"
	const page = origin + "/trusted-human/published-data/?practice=" + id
	const file = origin + "/opendata/un-nome-di-prova"
	one, zero := int64(1), int64(0)
	next := apiDone("READ_VERIFIED", "Con le tue autorizzazioni puoi leggere 91 oggetti; 3 righe sono in attesa di correzione. Non ricaricare il file corretto: i dati comparirebbero due volte.", "SUCCEEDED")
	data := &analysis.CSVOpenData{Status: "ACTIVE", URL: file, ReviewURL: page, Rows: 90, ExcludedByPerson: &one, ExcludedByRule: &zero, ToDecide: &zero}
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{OpenData: data}, Outcome: &analysis.CSVOutcome{Entered: 91, Held: 3, Copies: 1, NotRecords: 1}})
	msg := next["userMessage"].(string)
	if !strings.Contains(msg, ": "+file+". Fuori: 1 per scelta.") || !strings.HasSuffix(msg, page) || runes(msg) > messageMax {
		t.Fatal(runes(msg), msg)
	}
}

func TestCSVOpenDataAfterHeldRows(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	const file = "https://public.invalid/opendata/test"
	n := func(v int64) *int64 { return &v }
	for _, tc := range []struct {
		entered, held, rule int64
		want                string
	}{
		{91, 3, 3, "90 righe: " + file + ". Fuori: 1 per scelta. "},
		{92, 3, 4, "90 righe: " + file + ". Fuori: 1 per scelta, 1 per regola."},
		{95, 3, 3, "90 righe: " + file + ". Fuori: 1 per scelta, 3 per regola."},
	} {
		next := apiDone("READ_VERIFIED", "Con le tue autorizzazioni puoi leggere 91 oggetti; 3 righe sono in attesa di correzione. Non ricaricare il file corretto: i dati comparirebbero due volte.", "SUCCEEDED")
		data := &analysis.CSVOpenData{Status: "ACTIVE", URL: file, ReviewURL: page, Rows: 90, ExcludedByPerson: n(1), ExcludedByRule: n(tc.rule), ToDecide: n(0)}
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{OpenData: data}, Outcome: &analysis.CSVOutcome{Entered: tc.entered, Held: tc.held, Copies: 1, NotRecords: 1}})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, tc.want) || !strings.HasSuffix(msg, page) || runes(msg) > messageMax || *data.ExcludedByRule != tc.rule {
			t.Error(runes(msg), msg)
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
	if !strings.Contains(msg, "Il file è su internet con 40 righe: https://public.invalid/test. Restano fuori 1 per scelta di una persona, 2 per le regole del file e 3 in attesa di una decisione. Si aggiorna da solo. Vedi le righe: "+page) {
		t.Error(msg)
	}
	data["excludedByRule"], data["toDecide"] = 0, 0
	if got := read()["userMessage"].(string); !strings.Contains(got, "Resta fuori 1 riga per scelta di una persona. Si aggiorna da solo. Vedi le righe: "+page) {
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

func TestCSVSummaryFit(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	a, b, c := int64(1), int64(6), int64(3)
	for _, status := range []string{"ACTIVE", "HELD", "partial"} {
		d := &analysis.CSVOpenData{Status: status, ReviewURL: page, URL: "https://public.invalid/test", Rows: 27, ToDecide: &c}
		var o *analysis.CSVOutcome
		if status == "ACTIVE" {
			d.Rows = 75
			d.ExcludedByPerson = &a
			d.ExcludedByRule = &b
			o = &analysis.CSVOutcome{Entered: 81, Held: 4, Copies: 1}
		}
		if status == "partial" {
			d.Status = "ACTIVE"
			d.URL = "https://public.invalid/" + strings.Repeat("x", 80)
			d.ExcludedByPerson = &a
		}
		next := apiDone("READ_VERIFIED", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{OpenData: d}, Outcome: o})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, d.URL) || !strings.Contains(msg, page) || runes(msg) > 400 || o != nil && (!strings.Contains(msg, "4 ferme, 1 copia") || !strings.Contains(msg, "2 per le regole")) {
			t.Error(status, msg)
		}
	}
}
func TestCSVSummaryCutoff(t *testing.T) {
	e := signedEngine(t, Engine{})
	args := Object{"sourceId": "source", "onboardingVersionId": "11111111-1111-4111-8111-111111111111"}
	ref := pollTarget(t, e, e.CSVPracticeNext(args, args, analysis.CSVPracticeState{AwaitSummary: true}, nil))
	if ref.Deadline == "" || ref.Summary == nil {
		t.Fatal("no fixed deadline")
	}
	first := time.Now()
	if left := ref.Summary.Until.Sub(first); left > 15*time.Minute || left < 14*time.Minute {
		t.Fatal("an optional summary holds the chat for", left)
	}
	e.Summary = ref.Summary
	e.RetryAttempt = 100
	second := pollTarget(t, e, e.CSVPracticeNext(args, args, analysis.CSVPracticeState{AwaitSummary: true}, nil))
	if second.Deadline != ref.Deadline || second.Attempt != 1 {
		t.Fatal("reset", second)
	}
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	state := analysis.CSVPracticeState{AwaitSummary: true, Link: page, Outcome: &analysis.CSVOutcome{Entered: 91, Held: 3, Copies: 1, NotRecords: 1}}
	read := func(wait time.Duration) Object {
		return Object{"sourceId": "source", "onboardingVersionId": id, "notBefore": first.Add(wait).UTC().Format(time.RFC3339Nano)}
	}
	e.Summary = nil
	if ref = pollTarget(t, e, e.CSVPracticeNext(args, read(12*time.Minute), state, nil)); ref.NotBefore < first.Add(12*time.Minute-time.Second).UTC().Format(time.RFC3339Nano) {
		t.Error("asked again before the time the owner gave", ref.NotBefore)
	}
	done := e.CSVPracticeNext(args, read(2*time.Hour), state, nil)
	msg, _ := done["userMessage"].(string)
	if done["action"] != "DONE" || !strings.HasPrefix(msg, "I dati sono pubblicati in ouf. Non ho ancora il riepilogo di internet. Per averlo, chiedimi più tardi") || !strings.Contains(msg, "91 caricate, 3 ferme, 1 copia") || !strings.HasSuffix(msg, page) || runes(msg) > 400 {
		t.Error(done)
	}
	// Our own pauses use the window and end inside it.
	at, reads := first, 0
	e.Summary, e.Now = nil, func() time.Time { return at }
	for next := (Object)(nil); ; reads++ {
		if next = e.CSVPracticeNext(args, args, state, nil); next["action"] == "DONE" {
			break
		}
		ref = pollTarget(t, e, next)
		at, _ = time.Parse(time.RFC3339Nano, ref.NotBefore)
		e.Summary = ref.Summary
	}
	if spent := at.Sub(first); spent < 10*time.Minute || spent > 15*time.Minute || reads < 4 {
		t.Error("window", spent, reads)
	}
	e.Now = nil
	e.Summary = ref.Summary
	e.Summary.Failures = analysis.MaxRetryAttempts
	if got := e.CSVPracticeNext(args, args, analysis.CSVPracticeState{AwaitSummary: true}, nil); got["action"] != "DONE" {
		t.Fatal(got)
	}
}

func TestCSVSummaryWithoutLoadRows(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const id = "11111111-1111-4111-8111-111111111111"
	const page = "https://review.invalid/trusted-human/published-data/?practice=" + id
	a, b, c := int64(1), int64(6), int64(3)
	d := &analysis.CSVOpenData{Status: "ACTIVE", ReviewURL: page, URL: "https://public.invalid/" + strings.Repeat("x", 184), Rows: 999_999_993, ExcludedByPerson: &a, ExcludedByRule: &b, ToDecide: &c}
	next := apiDone("READ_VERIFIED", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
	const many = 999_999_999
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{OpenData: d}, Outcome: &analysis.CSVOutcome{Entered: many, Held: 4, Copies: many, NotRecords: many, Excluded: many}})
	msg := next["userMessage"].(string)
	if strings.Contains(msg, "4 ferme") || !strings.Contains(msg, "6 per regola") || !strings.Contains(msg, d.URL) || !strings.HasSuffix(msg, page) || runes(msg) > 400 {
		t.Fatal(msg)
	}
}
