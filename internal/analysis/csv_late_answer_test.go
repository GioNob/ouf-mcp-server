package analysis

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// lateOwner answers the last proposal after MCP has stopped waiting for it. The
// clock of the test moves only while the practice waits.
type lateOwner struct {
	*practiceOwner
	clock   time.Duration // since the start
	late    bool
	sent    time.Duration // the dispatch without an answer
	records time.Duration // when the owner records it, zero never
	reads   []time.Duration
	broken  int // reads of the practice that fail before the next good one
}

func newLateOwner(t *testing.T) *lateOwner {
	o := &lateOwner{practiceOwner: newPracticeOwner(t)}
	bridge := o.run.c.Service.Gateway.(*tableAdoptionBridge)
	original := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch req.RowOperation {
		case orchestration.RowPropose:
			o.settleClock()
			if o.revision == 0 && len(o.propose) == 0 {
				o.keys = append(o.keys, req.IdempotencyKey)
				o.sent, o.late = o.clock, true
				o.clock += 10 * time.Second
				return orchestration.GatewayResponse{}, context.DeadlineExceeded
			}
			if o.revision != 0 { // The owner already has this command.
				o.keys = append(o.keys, req.IdempotencyKey)
				return liveResponse(csvObject{"practiceRef": o.run.store.draft.Start.CSV.Pin.PracticeRef, "state": "VERIFYING", "version": o.version, "next": o.next}), nil
			}
		case orchestration.RowPin:
			if o.broken > 0 && o.run.store.rev != nil && o.run.store.rev.State == CSVUncertain {
				o.broken--
				return semanticProblem(503, ""), nil
			}
		case orchestration.RowReconcile:
			o.settleClock()
			o.practiceOwner.reads++
			o.reads = append(o.reads, o.clock)
		}
		return original(req)
	}
	return o
}

func (o *lateOwner) settleClock() {
	if o.late && o.records != 0 && o.revision == 0 && o.clock >= o.sent+o.records {
		o.accept(orchestration.GatewayRequest{})
	}
}

// wake lets the wait of the practice pass, then reads once as the chat does.
func (o *lateOwner) wake(t *testing.T) CSVRevision {
	t.Helper()
	if r := o.run.store.rev; r != nil {
		if d := time.Until(r.Due); d > 0 {
			o.clock += d
			r.Due = r.Due.Add(-d)
			if !r.ResendAt.IsZero() {
				r.ResendAt = r.ResendAt.Add(-d)
			}
		}
	}
	r, err := o.run.step(nil)
	if err != nil {
		t.Fatal(err, r.State, r.Reasons)
	}
	return r
}

// after makes the practice go through n failed deliveries before the late one,
// as on a computer under load.
func (o *lateOwner) after(t *testing.T, n int) {
	t.Helper()
	for range n {
		o.propose = append(o.propose, o.refuse(503, ""))
	}
	for range 200 {
		if o.wake(t); o.late {
			return
		}
	}
	t.Fatal("never sent", len(o.keys), o.run.store.rev.State, o.clock)
}

func (o *lateOwner) verified(t *testing.T) time.Duration {
	t.Helper()
	for range 60 {
		if r := o.wake(t); r.State == "VERIFYING" {
			return o.clock - o.sent
		} else if r.State != CSVUncertain {
			t.Fatal(r.State, r.Reasons)
		}
	}
	t.Fatal("never noticed")
	return 0
}

// The owner takes longer than MCP waits. Earlier failures of other deliveries
// must not decide how late the answer is noticed.
func TestLateAnswerIsNoticedSoon(t *testing.T) {
	for _, failures := range []int{0, 4} {
		for _, takes := range []time.Duration{time.Second, 15 * time.Second, 40 * time.Second, 2 * time.Minute} {
			o := newLateOwner(t)
			o.records = takes
			o.after(t, failures)
			sent := len(o.keys)
			noticed := o.verified(t)
			if late := noticed - max(takes, 10*time.Second); late > max(8*time.Second, takes*7/10) {
				t.Errorf("after %d failures an answer of %s is noticed %s late", failures, takes, late)
			}
			if failures == 4 && len(o.keys) != sent {
				t.Errorf("an answer of %s was sent again %d times", takes, len(o.keys)-sent)
			}
		}
	}
}

// A read that fails on the way to the receipt does not lose a quarter of an hour.
func TestLateAnswerAfterAFailedRead(t *testing.T) {
	o := newLateOwner(t)
	o.records = 15 * time.Second
	o.after(t, 4)
	o.broken = 1
	if noticed := o.verified(t); noticed > 40*time.Second {
		t.Fatal("noticed after", noticed)
	}
}

// MCP restarts while it waits for the answer. The slot is still open, and its
// lease ends without an outcome or is still running.
func TestLateAnswerAfterARestart(t *testing.T) {
	for _, state := range []string{"RUNNING", "UNKNOWN"} {
		o := newLateOwner(t)
		o.records = 15 * time.Second
		o.after(t, 4)
		r := o.run.store.rev
		r.DispatchOpen, r.Due, r.ResendAt = true, time.Now().Add(time.Second), time.Time{} // eleven seconds from the dispatch
		r.Looks, r.ConsecutiveFailures = 0, 4
		for id := range attemptIDs(o.run) {
			if a := o.run.c.Service.Admission.(*tableAdoptionBridge).Attempt(id); a.AttemptState == "RUNNING" {
				a.AttemptState = state
			}
		}
		sent := len(o.keys)
		if noticed := o.verified(t); noticed > 40*time.Second || len(o.keys) != sent {
			t.Error(state, "noticed after", noticed, "sent again", len(o.keys)-sent)
		}
	}
}

// Nobody answers for hours: the looks slow down, no send is anticipated and no
// look spends an attempt. Every pause has its own random part, so the test
// checks each pause against its declared least and never a total of reads.
func TestMissingAnswerIsNotAskedContinuously(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newLateOwner(t)
		o.after(t, 4)
		start, attempts, sends := o.clock, o.run.store.rev.Attempts, len(o.keys)
		last, looks := o.clock, 0
		for o.clock < start+2*time.Hour {
			sent, reads := o.sent, len(o.reads)
			if r := o.wake(t); r.State != CSVUncertain {
				t.Fatal(r.State, r.Reasons)
			}
			if len(o.reads) > reads+1 {
				t.Fatal("one wait, reads", len(o.reads)-reads)
			}
			if o.sent != sent {
				// The time of the next dispatch can cut the last look short.
				if gap := o.sent - sent; gap < 15*time.Minute {
					t.Fatal("sent again after", gap)
				}
				last, looks = o.clock, 0
				continue
			}
			looks++
			least := time.Duration(float64(firstLook) * math.Pow(1.5, float64(looks-1)))
			if pause := o.clock - last; pause < least {
				t.Fatal("look", looks, "after", pause, "instead of", least)
			}
			last = o.clock
		}
		sends, attempts = len(o.keys)-sends, o.run.store.rev.Attempts-attempts
		if sends < 6 || sends > 8 || attempts > sends+1 {
			t.Fatal("in two hours: sends", sends, "attempts", attempts)
		}
	})
}
