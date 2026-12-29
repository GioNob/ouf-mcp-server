package orchestration

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCodelistD174(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	now := time.Now()
	for _, op := range []AttemptOperation{ReadOwner, Propose, OpenCSV} {
		d := DecideAttempt(AttemptEvent{Operation: op, Err: ErrIdempotencyOutcomeUnknown, Result: Result{Observation: OwnerObservation{Reason: InvalidWindow}}})
		if d.Action() != Wait || op != ReadOwner && !d.Uncertain() {
			t.Fatal("unknown delivery", op, d)
		}
	}
	statuses := []int{408, 429}
	for status := 500; status < 600; status++ {
		statuses = append(statuses, status)
	}
	for _, status := range statuses {
		for _, op := range []AttemptOperation{ReadOwner, Propose, OpenCSV} {
			d := DecideAttempt(AttemptEvent{Operation: op, Result: Result{Observation: OwnerObservation{Status: status, Reason: InvalidWindow}}})
			if d.Action() != Wait {
				t.Errorf("unusable clock: %v %d", op, status)
			}
		}
		for _, header := range []string{"", "garbage", "-1", "12,13", "60"} {
			r := exchangeResponse(GatewayResponse{Status: status, RetryAfter: header, Body: []byte(`{"retryAfterSeconds":"invalid"}`)})
			if !SourceAPITransient(r.Problem) || sourceAPIReceiptUncertain(r) != (status != 429) || len(r.Body) > 0 {
				t.Fatal("API recovery", status, header)
			}
			obs := ObserveOwner(r, nil, now)
			for _, op := range []AttemptOperation{ReadOwner, Propose, OpenCSV} {
				d := DecideAttempt(AttemptEvent{Operation: op, Result: Result{Observation: obs, Problem: r.Problem}})
				if d.Action() != Wait || header == "60" && d.Due().Before(now.Add(time.Minute)) {
					t.Errorf("%v %d %q: %v", op, status, header, d)
				}
			}
		}
	}
}
func TestInvalidSummary780(t *testing.T) {
	r := exchangeResponse(GatewayResponse{Status: 502, Body: []byte(`{"code":"CODELIST_RESPONSE_INVALID","summaryOrdinal":1}`)})
	if r.Problem == nil || r.Problem.Code != "CODELIST_RESPONSE_INVALID" || ExchangeTransient(r.Status, nil) {
		t.Fatal(r.Problem)
	}
}

func TestGatewayCSVClosedDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		body    string
		invalid bool
	}{
		{`{"code":"CODELIST_RESPONSE_INVALID","reason":"Profilo o decisioni sulle colonne incoerenti."}`, true},
		{`{"code":"CODELIST_RESPONSE_INVALID","reason":"Riepilogo della pratica non conforme.","summaryOrdinal":1}`, true},
		{`{"code":"CODELIST_RESPONSE_INVALID","reason":"untrusted"}`, false},
		{`{"code":"CODELIST_RESPONSE_INVALID","other":1}`, false},
	} {
		r := exchangeResponse(GatewayResponse{Status: 502, Body: []byte(tc.body)})
		if r.Problem == nil || (r.Problem.Code == CodelistInvalid) != tc.invalid {
			t.Errorf("classification %s", tc.body)
		}
	}
}

func TestInvalidDocumentDecision780(t *testing.T) {
	for op, want := range map[AttemptOperation]AttemptAction{ReadOwner: Stop, Propose: ReadReceipt} {
		d := DecideAttempt(AttemptEvent{Operation: op, Result: Result{Observation: OwnerObservation{Status: 502, Code: CodelistInvalid}}})
		if d.Action() != want {
			t.Error(op, d.Action())
		}
	}
}
