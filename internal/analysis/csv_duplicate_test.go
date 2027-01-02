package analysis

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// openedPractice is the first read of a practice that nobody has worked on.
func openedPractice(pin csvObject) csvObject {
	return csvObject{"sourceId": pin["sourceId"], "onboardingVersionId": pin["practiceRef"], "profileHash": pin["profileHash"], "version": 1, "lockVersion": 1, "revision": 0, "workflowState": "DRAFT", "state": "PINNED", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}
}

func duplicateNext() csvObject {
	return csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": "CSV_DUPLICATE",
		"userMessage": "I dati di questo file sono già pubblicati da una tua pratica precedente, che resta valida."}
}

// The practice before the approval, while the same content is published by an
// earlier one, and after that one is withdrawn.
func TestCSVDuplicateHold(t *testing.T) {
	d, items, reading := csvFixture(t)
	base, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	base.Receipt, base.Delivery = uuid.NewString(), CSVReceived
	p := d.Start.CSV.Pin
	observe := func(t *testing.T, r CSVRevision, state string, version int64, extra csvObject) (CSVRevision, error) {
		body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": r.Revision, "basisHash": r.BasisHash,
			"receiptRef": r.Receipt, "version": version, "lockVersion": version, "state": state, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}}
		for k, v := range extra {
			body[k] = v
		}
		raw, _ := json.Marshal(body)
		next := r
		next.Serial++
		if err := next.review(p, raw); err != nil {
			return r, err
		}
		if !r.CanAdvance(next) {
			t.Fatal("not saved", r.State, state)
		}
		return next, nil
	}
	hold := csvObject{"next": duplicateNext(), "message": duplicateNext()["userMessage"]}
	notes := csvObject{"reviewFeedback": []any{csvObject{"section": "SEMANTIC", "target": "grain", "comment": "Rivedi"}}}
	for _, from := range []string{"PASS", "IN_REVIEW"} {
		for _, to := range []struct {
			state, want string
			later       int64
			extra       csvObject
		}{
			{"PASS", "PASS", 0, nil}, {"VERIFIED", "PASS", 0, nil}, {"IN_REVIEW", "IN_REVIEW", 1, nil}, {"REJECTED", "REJECTED", 1, nil},
			{"CHANGES_REQUESTED", "CHANGES_REQUESTED", 1, notes}, {"STALE", "STALE", 1, nil}, {"APPROVED", "APPROVED", 1, nil}, {"HELD", "HELD", 0, hold},
		} {
			t.Run(from+"/"+to.state, func(t *testing.T) {
				r := base
				r.State = from
				held, err := observe(t, r, "HELD", r.OwnerVersion, hold)
				if err != nil || !held.Duplicate() || held.LastPublication != "" {
					t.Fatal(held.State, held.ExecutionStop, err)
				}
				next, err := observe(t, held, to.state, held.OwnerVersion+to.later, to.extra)
				if err != nil || next.State != to.want || next.Duplicate() != (to.state == "HELD") {
					t.Fatal(next.State, next.ExecutionStop, err)
				}
				if released := to.state != "HELD"; (next.Releases == 1) != released || released && next.ExecutionStop != "" {
					t.Fatal("release", next.Releases, next.ExecutionStop)
				}
			})
		}
	}
	// A load held after the approval never goes back to the card.
	r := base
	r.State = "RUNNING"
	held, err := observe(t, r, "HELD", r.OwnerVersion, nil)
	if err != nil || held.LastPublication != "RUNNING" {
		t.Fatal(held.LastPublication, err)
	}
	for _, state := range []string{"PASS", "VERIFIED", "IN_REVIEW", "REJECTED", "CHANGES_REQUESTED"} {
		if next, err := observe(t, held, state, held.OwnerVersion+1, notes); err == nil {
			t.Error("reopened", state, next.State)
		}
	}
	// The checks that passed are the only ones that stand.
	r.State = "PASS"
	if held, err = observe(t, r, "HELD", r.OwnerVersion, hold); err != nil {
		t.Fatal(err)
	}
	if _, err = observe(t, held, "PASS", held.OwnerVersion, csvObject{"receiptRef": uuid.NewString()}); err == nil {
		t.Error("another verification accepted")
	}
}

// The practice stops as a duplicate and the person confirms or opens columns
// on the card. The new revision is read and the work goes on by itself.
func heldChange(t *testing.T, r CSVRevision, p CSVPin, changed []byte) {
	t.Helper()
	r.State, r.ExecutionStop = "HELD", "CSV_DUPLICATE"
	if !r.Duplicate() {
		t.Fatal("not a duplicate")
	}
	next := r
	next.Serial++
	if err := next.review(p, changed); err != nil || next.State != "VERIFYING" || next.ExecutionStop != "" || next.Revision != r.Revision+1 || !r.CanAdvance(next) {
		t.Fatal("change on a held practice:", next.State, next.Revision, err)
	}
	// After the approval the card is closed: the same change is a conflict.
	r.LastPublication = "RUNNING"
	next = r
	if err := next.review(p, changed); !errors.Is(err, ErrConflict) {
		t.Fatal("changed after the approval", err)
	}
}

// Looking at a duplicate again and again never uses up the attempts: a person
// may withdraw the earlier publication after days.
func TestCSVDuplicateResumesByItself(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["luogo"], true)
	r.assess(t, r.cmd)
	for n := 0; r.store.rev == nil || r.store.rev.State != "VERIFYING"; n++ {
		if step, err := r.step(nil); err != nil || n > 60 {
			t.Fatal(step.State, err)
		}
	}
	rev := r.store.rev
	rev.State, rev.Receipt = "PASS", uuid.NewString()
	p := r.store.draft.Start.CSV.Pin
	held := true
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID != csvRead || req.RowOperation != 0 {
			return send(req)
		}
		body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": rev.Revision, "basisHash": rev.BasisHash,
			"receiptRef": rev.Receipt, "version": rev.OwnerVersion, "lockVersion": rev.OwnerVersion, "state": "PASS", "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}}
		if held {
			body["state"], body["next"] = "HELD", duplicateNext()
		}
		return liveResponse(body), nil
	}
	attempts := rev.Attempts
	for n := range MaxRetryAttempts + 5 {
		step, err := r.step(nil)
		if err != nil || !step.Duplicate() || step.Attempts != attempts || step.Due.IsZero() || time.Until(step.Due) > 2*time.Minute {
			t.Fatal(n, step.State, step.Reasons, step.Attempts, step.Due, err)
		}
		r.store.rev.Due = time.Now().Add(-time.Second)
	}
	held = false
	step, err := r.step(nil)
	if err != nil || step.State != "PASS" || !step.Due.IsZero() || step.Releases != 1 {
		t.Fatal(step.State, step.Due, err)
	}
}

func TestCSVDuplicateOpening(t *testing.T) {
	stop := openingFailure(ErrCSVDuplicate, true)
	if !errors.Is(stop, ErrCSVDuplicate) || SafeError(stop) != "CSV_DUPLICATE" {
		t.Fatal(stop)
	}
	for code, want := range map[string]bool{"CSV_DUPLICATE": true, "ROW_DRAFT_OPEN": false, "CSV_DUPLICATE_WITHDRAWN": false} {
		next := duplicateNext()
		next["reasonCode"] = code
		next["userMessage"] = "Pratica."
		raw, _ := json.Marshal(next)
		if csvDuplicate(raw) != want {
			t.Error(code)
		}
	}
	if slices.Contains(csvPublicationStates, "HELD") {
		t.Fatal("a hold is not a publication")
	}
}
