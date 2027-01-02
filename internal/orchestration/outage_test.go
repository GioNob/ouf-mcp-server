package orchestration

import (
	"testing"
	"time"
)

func TestOutage48Hours(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start.Add(48 * time.Hour)
	clock := func() time.Time { return now }
	for _, op := range []AttemptOperation{ReadOwner, Mandate, Assess, Propose, OpenCSV, CSVSearch, ColumnSearch, Schedule} {
		t.Run(string(op), func(t *testing.T) {
			event := AttemptEvent{Operation: op, Clock: clock, Number: 129, Limit: 128, Deadline: start.Add(24 * time.Hour), Result: Result{Observation: OwnerObservation{Status: 503, Reason: "TRANSIENT_OWNER_WAIT"}}}
			d := DecideAttempt(event)
			if d.Action() != Wait || !d.Due().Equal(now.Add(15*time.Minute)) {
				t.Fatalf("slow wait: %+v", d)
			}
			later := now.Add(27 * time.Hour)
			event.Result.Observation.Due = later
			if d = DecideAttempt(event); d.Action() != Wait || !d.Due().Equal(later) {
				t.Fatalf("owner floor: %+v", d)
			}
		})
	}
	event := AttemptEvent{Operation: ReadOwner, Clock: clock, Number: 130, Limit: 128, Deadline: start.Add(24 * time.Hour)}
	event.Result.Observation.Status = 403
	if d := DecideAttempt(event); !d.Denied() || d.Action() != Stop {
		t.Fatal(d)
	}
	event.Result.Observation.Status = 200
	event.Result.Body = []byte("{}")
	if d := DecideAttempt(event); d.Action() == Wait || d.Action() == Stop {
		t.Fatal(d)
	}
}
