package orchestration

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func codelistTestSettings(t *testing.T) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
}

// The exchange with the vocabularies also carries refusals that are not an
// abstention. Each keeps its own code, on the first answer and on a replay.
func TestCSVExchangeKeepsRefusalCode(t *testing.T) {
	codelistTestSettings(t)
	for _, tc := range []struct {
		name, body, code string
		state            AttemptState
		action           AttemptAction
		diagnosis        error
	}{
		{"stale proof", `{"code":"SEM_ASSESS_BINDING_STALE","next":{"action":"BLOCKED"}}`, "SEM_ASSESS_BINDING_STALE", BeforeEffect, Correct, ErrStaleBinding},
		{"period", `{"code":"CODELIST_PERIOD"}`, "CODELIST_PERIOD", BeforeEffect, Correct, ErrCSVShape},
		{"codes", `{"code":"CODELIST_CODES"}`, "CODELIST_CODES", BeforeEffect, Correct, ErrCSVShape},
		{"values to check again", `{"code":"CODELIST_REVERIFY_REQUIRED"}`, "CODELIST_REVERIFY_REQUIRED", BeforeEffect, Correct, ErrCSVShape},
		{"too many columns", `{"code":"CSV_READER_LIMIT"}`, "CSV_READER_LIMIT", BeforeEffect, Correct, ErrCSVShape},
		{"no reason to name", `{"code":"ROW_INVALID"}`, "OWNER_REQUEST_FAILED", OutcomeUnknown, Stop, nil},
		{"pins", `{"code":"ROW_EXECUTION_PINS"}`, "ROW_EXECUTION_PINS", Waiting, Wait, ErrCSVConfiguration},
		{"abstention", `{"code":"CODELIST_ABSTAIN"}`, "CODELIST_ABSTAIN", BeforeEffect, Correct, ErrCSVShape},
		// Nothing says what to change: the owner's receipt must be read first.
		{"unknown", `{"code":"SOMETHING_ELSE","detail":"private"}`, "OWNER_REQUEST_FAILED", OutcomeUnknown, Stop, nil},
		{"ambiguous", `{"code":"SEM_ASSESS_BINDING_STALE","code":"CODELIST_ABSTAIN"}`, "OWNER_REQUEST_FAILED", OutcomeUnknown, Stop, nil},
		{"no body", ``, "OWNER_REQUEST_FAILED", OutcomeUnknown, Stop, nil},
	} {
		in := invocation()
		in.CodelistExchange, in.RowOperation = true, RowPropose
		in.CapabilityID, in.Owner, in.OperationClass = "ouf.managed-source.onboarding.review.prepare", "onboarding", "COMMAND"
		in.Arguments, in.IdempotencyKey = json.RawMessage(`{}`), "key"
		in.Maximum.ResultBytes = 65536
		g := &fakeGateway{response: GatewayResponse{Status: 422, Body: json.RawMessage(tc.body), Problem: &Problem{Status: 422}}}
		s := Service{Auth: &fakeAuth{true}, Gateway: g, Admission: &replay255{}, FingerprintKey: make([]byte, 32)}
		for n := range 2 {
			r, err := s.Call(t.Context(), in)
			if g.calls != 1 {
				t.Fatalf("%s: %d dispatches", tc.name, g.calls)
			}
			d := DecideAttempt(AttemptEvent{Operation: Propose, Result: r})
			if n == 0 && (err == nil) == d.Uncertain() {
				t.Errorf("%s: %v", tc.name, err)
			}
			if d.Code() != tc.code || d.State() != tc.state || d.Action() != tc.action || d.Diagnosis() != tc.diagnosis {
				t.Errorf("%s answer %d: %s %s %s %v", tc.name, n, d.Code(), d.State(), d.Action(), d.Diagnosis())
			}
			if tc.code != "CODELIST_ABSTAIN" && len(r.Body) != 0 {
				t.Errorf("%s: owner text forwarded", tc.name)
			}
		}
	}
}

func TestCSVStaleProofRefusal(t *testing.T) {
	codelistTestSettings(t)
	now := time.Now()
	o := OwnerObservation{Status: 422, Code: "SEM_ASSESS_BINDING_STALE"}
	for _, uncertain := range []bool{false, true} {
		d := DecideAttempt(AttemptEvent{Operation: Propose, PriorUnknown: uncertain, Clock: func() time.Time { return now }, Result: Result{Observation: o, Problem: &Problem{Status: 422, Code: o.Code}}})
		if uncertain && (d.State() != OutcomeUnknown || d.Action() != Stop || !d.Uncertain()) {
			t.Error("a lost dispatch still needs its receipt", d.State(), d.Action())
		}
		if !uncertain && (d.State() != BeforeEffect || d.Action() != Correct || d.Uncertain()) {
			t.Error("refused before any effect", d.State(), d.Action())
		}
		if d.Diagnosis() != ErrStaleBinding {
			t.Error(d.Diagnosis())
		}
	}
	if CSVRejection(RowRead, 422, o.Code) != nil {
		t.Error("only a proposal is refused this way")
	}
}
