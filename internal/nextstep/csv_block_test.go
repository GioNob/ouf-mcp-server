package nextstep

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVPermissionStop(t *testing.T) {
	for _, code := range []string{"ROW_DENIED", "AUTHORIZATION_DENIED", "SEM_READ_RECEIPT_OR_POLICY_DENIED", "UDP_AUTHORIZATION_DENIED", "UDP_READ_NOT_AUTHORIZED"} {
		r := analysis.CSVRevision{State: "HELD", Reasons: []string{code}, Continuation: &orchestration.CSVContinuation{Next: orchestration.CSVDirective{Action: "POLL"}}}
		_, n := (Engine{}).CSVNext("", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		msg, _ := n["userMessage"].(string)
		if n["action"] != "BLOCKED" || n["actor"] != "HUMAN_THS" || n["tool"] != nil || !strings.Contains(msg, "amministratore") || !strings.Contains(msg, "permess") || r.RecoveryKey() != "" {
			t.Error(code, n)
		}
	}
}

func TestCSVExecutionMessage(t *testing.T) {
	for code, want := range map[string]string{"DUPLICATE": "Questo file è già pubblicato.", "CSV_NEW_STOP": "THS", "RSSMRA80A01H501U": "THS", "VOCABULARY": "vocabolario", "DUPLICATE_WITHDRAWN": "ritirata"} {
		_, next := (Engine{}).CSVNext("", analysis.CSVPin{}, analysis.CSVRevision{State: analysis.CSVExecutionBlocked, ExecutionStop: code}, time.Time{})
		msg, _ := next["userMessage"].(string)
		if !strings.Contains(msg, want) || strings.Contains(msg, code) || code == "DUPLICATE" && !strings.Contains(msg, "cambiare o ritirare i dati") {
			t.Error(code, msg)
		}
	}
}

// A duplicate is a stop explained to the person, never an endless poll, and
// the offered read finds the practice again after a withdrawal.
func TestCSVDuplicateStops(t *testing.T) {
	e := csvTestEngine(t)
	id := strings.Repeat("a", 64)
	now := time.Now()
	for _, end := range []time.Time{now.Add(time.Hour), now.Add(-time.Hour)} {
		station, next := e.CSVNext(id, analysis.CSVPin{}, analysis.CSVRevision{State: "HELD", ExecutionStop: "CSV_DUPLICATE", Due: now.Add(time.Minute)}, end)
		msg, _ := next["userMessage"].(string)
		alts, _ := next["alternatives"].([]Object)
		if station != "BLOCKED" || next["action"] != "BLOCKED" || next["reasonCode"] != "CSV_DUPLICATE" || next["actor"] == "OPERATOR" || msg != csvStopMessage("DUPLICATE") || utf8.RuneCountInString(msg) > 400 {
			t.Fatal(station, next)
		}
		if len(alts) != 1 || alts[0]["tool"] != "source.analysis.read" || alts[0]["arguments"].(Object)["analysisId"] != id || alts[0]["arguments"].(Object)["view"] != "ROW_MODEL" {
			t.Fatal("no way back", alts)
		}
	}
	// A hold that waits still moves by itself. See TestCSVOwnerStopIsTold for
	// the other stops that the owner declares.
	if station, next := e.CSVNext(id, analysis.CSVPin{}, analysis.CSVRevision{State: "HELD", OwnerWait: true}, now.Add(time.Hour)); station == "BLOCKED" || next["reasonCode"] == "CSV_DUPLICATE" {
		t.Fatal(next)
	}
	args := Object{"assetId": uuid.NewString(), "mode": analysis.BatchMode, "commandKey": uuid.NewString(), "tableDiscoveryVersion": 1,
		"unitProfileRef": Object{"unitRef": "table:0", "profileId": uuid.NewString(), "profileVersion": 1, "schemaHash": "sha256:" + strings.Repeat("a", 64)}}
	next := e.CSVOpeningDuplicate(args)
	if alts, _ := next["alternatives"].([]Object); next["action"] != "BLOCKED" || next["reasonCode"] != "CSV_DUPLICATE" || len(alts) != 1 || alts[0]["tool"] != "source.analysis.plan" || alts[0]["arguments"].(Object)["commandKey"] != args["commandKey"] {
		t.Fatal(next)
	}
	// A preparation refused during the hold must not be answered by the ledger.
	keys := map[string]bool{}
	e.Valid = func(string, Object) bool { return true }
	e.CommandKey = func(_ string, _, _, input Object) string {
		key, _ := input["commandKey"].(string)
		return "key" + key
	}
	for releases := range 3 {
		args := e.CSVReview(id, analysis.CSVPin{}, 3, releases)["arguments"].(Object)
		keys[args["commandKey"].(string)] = true
	}
	if len(keys) != 3 || !keys["key"] {
		t.Fatal(keys)
	}
}

func TestCSVPublicWords(t *testing.T) {
	if msg := csvHoldMessage("WITHDRAWAL"); !strings.Contains(msg, "Fra poco") || !strings.Contains(msg, "Non devi fare nulla") {
		t.Error(msg)
	}
	if msg := csvStopMessage("WITHDRAWN"); !strings.Contains(msg, "non sono più consultabili") {
		t.Error(msg)
	}
	for _, form := range csvVisibilityPage(analysis.CSVVisibility{}).forms[:2] {
		if !strings.Contains(form, "Per cambiare o ritirare i dati") {
			t.Error(form)
		}
	}
	for _, link := range []string{"", "https://review.invalid/"} {
		n := Object{"action": "BLOCKED", "reasonCode": "DESTINATION_REQUIRED", "userMessage": "Scegli " + link}
		Guide(n)
		want := "rispondi qui"
		if link != "" {
			want = "apri il link, scegli lì e poi torna in chat"
		}
		if !strings.Contains(n["userMessage"].(string), "Adesso: "+want) {
			t.Error(n)
		}
	}
}
