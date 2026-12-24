package analysis

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// approvedOwner answers for a practice that was approved and then held.
func approvedOwner(t *testing.T) (*linkedRun, *csvObject) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	r.assess(t, r.cmd)
	for n := 0; r.store.rev == nil || r.store.rev.State != "VERIFYING"; n++ {
		if step, err := r.step(nil); err != nil || n > 60 {
			t.Fatal(step.State, err)
		}
	}
	rev := r.store.rev
	rev.State, rev.Receipt = "APPROVED", uuid.NewString()
	p := r.store.draft.Start.CSV.Pin
	answer := new(csvObject)
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID != csvRead || req.RowOperation != 0 {
			return send(req)
		}
		body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": rev.Revision, "basisHash": rev.BasisHash,
			"receiptRef": rev.Receipt, "version": rev.OwnerVersion, "lockVersion": rev.OwnerVersion}
		for k, v := range *answer {
			body[k] = v
		}
		return liveResponse(body), nil
	}
	return r, answer
}

func heldAnswer(action, code, message string) csvObject {
	return csvObject{"state": "HELD", "message": message, "next": csvObject{"contract": "ouf.next-step.v1", "action": action, "reasonCode": code, "userMessage": message}}
}

// The owner stopped the practice. It is a stop from the first read, it costs
// no attempt, and the very next read finds out that the owner resumed.
func TestCSVOwnerStopAndResume(t *testing.T) {
	for code, want := range map[string]string{
		"CSV_OUTCOME_COVERAGE": "CSV_OUTCOME_COVERAGE", "CSV_OUTCOME_SCHEMA": "CSV_OUTCOME_SCHEMA", "CSV_CSV_INCOMPATIBLE": "CSV_CSV_INCOMPATIBLE",
		"CSV_CONTENT_CHANGED": "CSV_CONTENT_CHANGED", "CSV_SOMETHING_NEW": "CSV_BLOCKED", "RSSMRA80A01H501U": "CSV_BLOCKED",
	} {
		r, answer := approvedOwner(t)
		attempts := r.store.rev.Attempts
		*answer = heldAnswer("BLOCKED", code, "Testo del titolare private@example.org")
		for range MaxRetryAttempts + 3 {
			step, err := r.step(nil)
			if err != nil || step.State != "HELD" || !step.OwnerStopped() || step.ExecutionStop != want || step.Attempts != attempts || !step.Due.IsZero() || len(step.Reasons) != 0 {
				t.Fatal(code, step.State, step.ExecutionStop, step.Attempts, step.Due, err)
			}
		}
		*answer = csvObject{"state": "RUNNING", "next": csvObject{"contract": "ouf.next-step.v1", "action": "POLL", "reasonCode": "CSV_EXECUTING"}}
		if step, err := r.step(nil); err != nil || step.State != "RUNNING" || step.OwnerStopped() {
			t.Fatal("resumption not seen", step.State, err)
		}
	}
}

// The same state with a waiting next goes on by itself for as long as it takes.
func TestCSVOwnerHoldWaits(t *testing.T) {
	const wait = "Un servizio è temporaneamente indisponibile. Il controllo riprenderà automaticamente."
	for message, cause := range map[string]string{
		wait + " La base dati non risponde. In attesa dal 24/12 alle 10:00, prossimo tentativo il 24/12 alle 10:05.": "DATABASE",
		wait + " Il permesso per questo passaggio non è attivo.":                                                     "ACCESS",
		wait + " Manca ancora una conferma.":                                                                         "PENDING",
		wait + " Il collegamento tra i servizi è in verifica.":                                                       "CONFIGURATION",
		wait:                  "SERVICE",
		"private@example.org": "",
	} {
		r, answer := approvedOwner(t)
		*answer = heldAnswer("POLL", "CSV_HELD", message)
		var last time.Duration
		for n := range MaxRetryAttempts + 3 {
			step, err := r.step(nil)
			if err != nil || step.State != "HELD" || step.OwnerStopped() || len(step.Reasons) != 0 || step.OwnerCause != cause || step.Due.IsZero() {
				t.Fatal(message, step.State, step.Reasons, step.OwnerCause, step.Due, err)
			}
			if wait := time.Until(step.Due); n < 4 && wait <= last {
				t.Fatal("the wait does not grow", last, wait)
			} else {
				last = wait
			}
			r.store.rev.Due = time.Now().Add(-time.Second)
		}
		// The wait can turn into a stop, and the reason of the wait is gone.
		*answer = heldAnswer("BLOCKED", "CSV_CONFLICT", "Fermo.")
		if step, err := r.step(nil); err != nil || !step.OwnerStopped() || step.OwnerCause != "" || !step.Due.IsZero() {
			t.Fatal(step.ExecutionStop, step.OwnerCause, err)
		}
	}
}
