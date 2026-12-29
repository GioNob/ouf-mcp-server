package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVOpeningRetainsScheduledClock(t *testing.T) {
	due := time.Now().Add(2 * time.Second)
	pause := &CSVOpeningWait{orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: due})}
	if d := orchestration.DecisionFromError(openingFailure(pause, true)); d.Action() != orchestration.Wait || !d.Due().Equal(due) {
		t.Fatal("opening added a second backoff", d.Due(), due)
	}
}

func TestCSVWaitSurvivesRestart(t *testing.T) {
	start := time.Now().UTC()
	rev := CSVRevision{State: CSVUncertain, Started: start}
	due := start.Add(3 * time.Hour)
	before := rev
	rev.pause(start, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: due}))
	if rev.NewProposal() || !before.CanAdvance(rev) {
		t.Fatal("retry must update the checkpoint")
	}
	raw, _ := json.Marshal(rev)
	var resumed CSVRevision
	if json.Unmarshal(raw, &resumed) != nil || resumed.Attempts != 1 || !resumed.Due.Equal(due) {
		t.Fatal("lost budget")
	}
	resumed.pause(start.Add(48*time.Hour), orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule}))
	if resumed.State != CSVUncertain || resumed.Due.Before(start.Add(48*time.Hour+15*time.Minute)) {
		t.Fatal("lost late retry")
	}
	rev.Attempts = MaxRetryAttempts - 1
	rev.pause(start, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule}))
	if rev.State != CSVUncertain || rev.Due.Before(start.Add(15*time.Minute)) {
		t.Fatal("attempt overflow")
	}
}

func TestCSVVerifyingStaysOnReconciledHead(t *testing.T) {
	d, items, reading := csvFixture(t)
	s := d.Start
	r, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.State = "VERIFYING"
	for _, version := range []int64{r.OwnerVersion, r.OwnerVersion + 1} {
		raw, _ := json.Marshal(csvObject{"analysisId": s.ID, "practiceRef": s.CSV.Pin.PracticeRef, "state": "VERIFYING", "version": version, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}})
		if err := r.verified(s, raw); (err == nil) != (version == r.OwnerVersion) {
			t.Error("wrong verification head", version, err)
		}
	}
}
func TestCSVConstructorAndInvalidEvidence(t *testing.T) {
	d, items, r := csvFixture(t)
	a, b := items[0].Name, items[1].Name
	con, _ := json.Marshal(csvObject{"constructorId": "TEXT_JOIN_V1", "params": csvObject{"separator": " "}, "inputs": []any{csvObject{"role": "part", "fieldName": a, "reader": "IDENTITY"}, csvObject{"role": "part", "fieldName": b, "reader": "IDENTITY"}}})
	r.Fields = map[string]CSVField{b: {DependsOn: []string{a}, Constructor: con}}
	if _, err := BuildCSV(d, items, r, nil); err != nil {
		t.Fatal(err)
	}
	r.Fields[b] = CSVField{Constructor: con}
	if _, err := BuildCSV(d, items, r, nil); err == nil {
		t.Fatal("missing dependency")
	}
}

// A temporary refusal after many useful answers starts from the first step.
func TestCSVPauseFollowsConsecutiveFailures(t *testing.T) {
	now := time.Now().UTC()
	wait := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})
	rev := CSVRevision{State: "VERIFYING", Started: now, Attempts: 9}
	for n, delay := range []time.Duration{5 * time.Second, 15 * time.Second, time.Minute} {
		rev.Due, rev.ResendAt = time.Time{}, time.Time{}
		if rev.pause(now, wait); rev.Attempts != 10+n || rev.Due.Sub(now) < delay || rev.Due.Sub(now) > delay+delay/5 {
			t.Fatal(n, rev.Attempts, rev.Due.Sub(now))
		}
	}
	rev.State = "IN_REVIEW"
	next := rev
	next.ConsecutiveFailures, next.Due, next.Serial = 0, time.Time{}, 1
	if !rev.CanAdvance(next) {
		t.Fatal("a useful answer cannot reset the ladder")
	}
	if next.pause(now, wait); next.Attempts != 13 || next.Due.Sub(now) > 6*time.Second {
		t.Fatal("ladder kept", next.Attempts, next.Due.Sub(now))
	}
}
