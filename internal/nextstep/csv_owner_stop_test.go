package nextstep

import (
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

// A stop of the owner is told at the first read, with ways out that exist.
func TestCSVOwnerStopIsTold(t *testing.T) {
	e := csvTestEngine(t)
	valid := e.Valid
	e.Valid = func(tool string, args Object) bool {
		return tool == "source.file.upload" && len(args) == 0 || valid(tool, args)
	}
	id := strings.Repeat("a", 64)
	now := time.Now()
	for stop, want := range map[string]struct {
		code, text string
		tools      []string
	}{
		"CSV_VOCABULARY":              {"CSV_VOCABULARY", "vocabolario", []string{"source.analysis.read", "source.file.upload"}},
		"DUPLICATE_WITHDRAWN":         {"CSV_DUPLICATE_WITHDRAWN", "La pubblicazione precedente è stata ritirata", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_WITHDRAWN":               {"CSV_WITHDRAWN", "La pubblicazione di questo file è stata ritirata", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_CONSENT_EXPIRED":         {"CSV_CONSENT_EXPIRED", "consenso", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_INVALID":                 {"CSV_INVALID", "non è valido", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_SUPERSEDED":              {"CSV_SUPERSEDED", "più recente", []string{"source.analysis.read", "source.file.preview"}},
		"CSV_CSV_INCOMPATIBLE":        {"CSV_CSV_INCOMPATIBLE", "compatibilità", []string{"source.analysis.read"}},
		"CSV_VETO_CONFIRMED":          {"CSV_VETO_CONFIRMED", "compatibilità", []string{"source.analysis.read"}},
		"CSV_OUTCOME_HASH":            {"CSV_OUTCOME_HASH", "Ingestion", []string{"source.analysis.read"}},
		"CSV_OUTCOME_ROWS":            {"CSV_OUTCOME_ROWS", "Ingestion", []string{"source.analysis.read"}},
		"CSV_BLOCKED":                 {"CSV_BLOCKED", "THS", []string{"source.analysis.read"}},
		"CSV_SUPERSEDED_STOPPED":      {"CSV_SUPERSEDED_STOPPED", "Ricarica", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_CONTENT_CHANGED":         {"CSV_CONTENT_CHANGED", "diverso", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_REVOKED":                 {"CSV_REVOKED", "revocata", []string{"source.analysis.read", "source.file.upload"}},
		"CSV_CONFLICT":                {"CSV_CONFLICT", "conflitto", []string{"source.analysis.read"}},
		"CSV_OUTCOME_PENDING_SUMMARY": {"CSV_OUTCOME_PENDING_SUMMARY", "Ingestion", []string{"source.analysis.read"}},
	} {
		// The stop is known also after the deadline of the wait.
		for _, end := range []time.Time{now.Add(time.Hour), now.Add(-time.Hour)} {
			station, next := e.CSVNext(id, analysis.CSVPin{}, analysis.CSVRevision{State: "HELD", ExecutionStop: stop}, end)
			msg, _ := next["userMessage"].(string)
			if station != "BLOCKED" || next["action"] != "BLOCKED" || next["reasonCode"] != want.code || !strings.Contains(msg, want.text) || utf8.RuneCountInString(msg) > 400 {
				t.Error(stop, station, next)
				continue
			}
			var tools []string
			alts, _ := next["alternatives"].([]Object)
			for _, alt := range alts {
				args, _ := alt["arguments"].(Object)
				if tool, _ := alt["tool"].(string); !e.Valid(tool, args) {
					t.Error("not callable", stop, alt)
				} else {
					tools = append(tools, tool)
				}
			}
			if !slices.Equal(tools, want.tools) {
				t.Error(stop, tools)
			}
		}
	}
}

// A hold that waits stays a wait and says what it waits for.
func TestCSVOwnerWaitIsTold(t *testing.T) {
	now := time.Now()
	e, id := serviceWaitEngine(t, now), strings.Repeat("a", 64)
	for cause, want := range map[string]string{
		"DATABASE": "base dati", "ACCESS": "permesso", "PENDING": "conferma", "CONFIGURATION": "collegamento tra i servizi",
		"SERVICE": "servizio", "": "prossimo aggiornamento",
	} {
		r := analysis.CSVRevision{State: "HELD", OwnerWait: true, ServiceWait: true, OwnerCause: cause, Due: now.Add(time.Minute)}
		station, next := e.CSVNext(id, analysis.CSVPin{}, r, now.Add(time.Hour))
		msg, _ := next["userMessage"].(string)
		if station == "BLOCKED" || next["action"] != "POLL" || !strings.Contains(msg, want) || cause != "" && !strings.Contains(msg, "da sol") {
			t.Error(cause, station, next)
		}
	}
}

// The person did nothing wrong: the message names the check, never a refusal.
func TestCSVStaleProofIsTold(t *testing.T) {
	now := time.Now()
	e, id := serviceWaitEngine(t, now), strings.Repeat("a", 64)
	read := func(r analysis.CSVRevision) string {
		_, next := e.CSVNext(id, analysis.CSVPin{}, r, now.Add(time.Hour))
		msg, _ := next["userMessage"].(string)
		if next["action"] == "BLOCKED" || strings.Contains(msg, "respinto") || strings.Contains(msg, "correggere") || utf8.RuneCountInString(msg) > 400 {
			t.Error(r.State, next)
		}
		return msg
	}
	for _, provisional := range [][]analysis.TableDisposition{nil, {{}}} {
		for _, stage := range []string{"PIN", "ASSESS", "READY"} {
			j := &analysis.CSVTerms{Stage: stage, RenewAll: true, StaleProofs: 1, ServiceWait: true, Serial: 2, Provisional: provisional}
			if msg := read(analysis.CSVRevision{State: "CSV_TERMS", Terms: j}); !strings.Contains(msg, "Ricontrollo le colonne con i permessi aggiornati") {
				t.Error(stage, msg)
			}
		}
		due := now.Add(time.Minute)
		j := &analysis.CSVTerms{Stage: "PIN", RenewAll: true, StaleProofs: 3, ServiceWait: true, Due: due, Provisional: provisional}
		if msg := read(analysis.CSVRevision{State: "CSV_TERMS", Terms: j, Due: due}); !strings.Contains(msg, "di nuovo superato") || !strings.Contains(msg, "da sol") {
			t.Error("again", msg)
		}
		// A service that does not answer is still told as such.
		j.ConsecutiveFailures = 1
		if msg := read(analysis.CSVRevision{State: "CSV_TERMS", Terms: j, Due: due}); msg != csvServiceWait {
			t.Error("service", msg)
		}
	}
	for _, state := range []string{"STALE", analysis.CSVRefused} {
		if msg := read(analysis.CSVRevision{State: state, Reasons: []string{analysis.TableAssessBindingStale}}); !strings.Contains(msg, "Ricontrollo le colonne") {
			t.Error(state, msg)
		}
	}
}
