package analysis

import (
	"fmt"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVLongLoadKeepsCadenceAndBudget(t *testing.T) {
	start := time.Now().UTC()
	deadline := start.Add(24 * time.Hour)
	rev := CSVRevision{State: "RUNNING", Started: start, Due: start, Attempts: 7}
	now := start
	for n := 0; now.Before(start.Add(5 * time.Hour)); n++ {
		before := rev
		owner := []int{0, 15, 45, 900}[n%4]
		rev.observed(now, orchestration.Result{Body: []byte(fmt.Sprintf(`{"next":{"pollAfterSeconds":%d}}`, owner))}, deadline)
		if wait := rev.Due.Sub(now); wait < 30*time.Second || wait > time.Minute {
			t.Fatal("cadence", owner, wait)
		}
		if rev.State != "RUNNING" || rev.Attempts != 7 || !before.CanAdvance(rev) {
			t.Fatal("a successful reading spent the retry budget", n, rev.State, rev.Attempts)
		}
		now = rev.Due
	}
	owner := now.Add(5 * time.Minute)
	rev.observed(now, orchestration.Result{Observation: orchestration.OwnerObservation{Due: owner}}, deadline)
	if !rev.Due.Equal(owner) {
		t.Fatal("transport wait shortened", rev.Due)
	}
	before := rev
	if before.CanAdvance(before) {
		t.Fatal("unchanged checkpoint accepted")
	}
	late := start.Add(48 * time.Hour)
	rev.observed(late, orchestration.Result{}, deadline)
	if rev.State != "RUNNING" || len(rev.Reasons) != 0 || !before.CanAdvance(rev) || !rev.Due.Equal(late.Add(15*time.Minute)) {
		t.Fatal("observation stopped", rev.State, rev.Due)
	}
}
