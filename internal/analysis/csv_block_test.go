package analysis

import (
	"fmt"
	"testing"
)

func TestCurrentWithoutReceipt(t *testing.T) {
	r := CSVRevision{State: "IN_REVIEW", Receipt: "previous", OwnerVersion: 4}
	body := []byte(`{"state":"CURRENT","version":5,"lockVersion":5,"next":{"contract":"ouf.next-step.v1","action":"DONE","reasonCode":"CSV_ALREADY_CURRENT"}}`)
	before := r
	if err := r.reviewProgress(CSVPin{}, body, false); err != nil || r.State != "CURRENT" || r.observing() || !before.CanAdvance(r) {
		t.Fatal(err, r.State)
	}
}

func TestCSVExecutionReason(t *testing.T) {
	for _, tc := range []struct{ code, message, want string }{
		{"CSV_BLOCKED", "I dati di questo file sono già pubblicati da una tua pratica precedente, che resta valida.", "DUPLICATE"},
		{"CSV_BLOCKED", "Caricamento fermato: dopo la tua approvazione il vocabolario condiviso è cambiato.", "VOCABULARY"},
		{"CSV_NEW_STOP", "private@example.org", ""},
		{"RSSMRA80A01H501U", "", ""},
		{"CSV_CONFLICT", "", "CSV_CONFLICT"},
		{"private@example.org", "private@example.org", ""},
	} {
		r := CSVRevision{State: "APPROVED", Receipt: "r"}
		body := fmt.Sprintf(`{"state":"BLOCKED","receiptRef":"r","message":%q,"next":{"contract":"ouf.next-step.v1","action":"BLOCKED","reasonCode":%q}}`, tc.message, tc.code)
		if err := r.reviewProgress(CSVPin{}, []byte(body), false); err != nil {
			t.Fatal(err)
		}
		if r.State != CSVExecutionBlocked || r.ExecutionStop != tc.want {
			t.Errorf("%s: %s %v", tc.code, r.State, r.ExecutionStop)
		}
	}
}
