package analysis

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/probe"
)

type failingLinkStore struct {
	*linkWorkerStore
	visited []string
	fault   error
}

func (s *failingLinkStore) CSVSnapshot(ctx context.Context, scope Scope, id, sum string) (TableDraft, []TableReviewItem, *CSVRevision, error) {
	s.visited = append(s.visited, id)
	if s.fault != nil {
		return TableDraft{}, nil, nil, s.fault
	}
	if id == "first" {
		return TableDraft{}, nil, nil, ErrProfile
	}
	return s.liveStore.CSVSnapshot(ctx, scope, id, sum)
}

func TestCSVLinkIsolation(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, 55*time.Second)
	s := &failingLinkStore{linkWorkerStore: w.Store.(*linkWorkerStore)}
	w.Store = s
	d := &r.store.draft
	q.Observe(d.Start.ID, r.i)
	q.proofs["first"] = batchAuthority{identity: r.i, expires: time.Now().Add(50 * time.Second), lastUsed: time.Time{}}
	p := q.proofs[d.Start.ID]
	p.lastUsed = time.Now().Add(-time.Second)
	q.proofs[d.Start.ID] = p
	before := d.Terms.Serial
	for _, id := range []string{"first", d.Start.ID} {
		worked, err := w.runCSVLink(ctx, q)
		if err != nil || !worked || len(s.visited) == 0 || s.visited[len(s.visited)-1] != id {
			t.Fatal(id, worked, err, s.visited)
		}
	}
	if _, left := q.proofs["first"]; left || d.Terms.Serial <= before || d.Terms.CatalogReads != 1 {
		t.Fatal("second practice did not advance", left, d.Terms.Serial, d.Terms.CatalogReads)
	}
}

func TestCSVLinkReschedule(t *testing.T) {
	r, w, q, ctx := linkDispatch(t, 55*time.Second)
	id := r.store.draft.Start.ID
	q.Observe(id, r.i)
	now := time.Now()
	w.Now = func() time.Time { return now }
	s := &failingLinkStore{linkWorkerStore: w.Store.(*linkWorkerStore), fault: ErrConflict}
	w.Store = s
	if worked, err := w.runCSVLink(ctx, q); err != nil || !worked || !q.proofs[id].resumeAt.Equal(now.Add(time.Second)) {
		t.Fatal("conflict", worked, err, q.proofs[id].resumeAt)
	}
	now = now.Add(time.Second)
	s.fault = &net.OpError{Op: "dial", Err: ErrUnavailable}
	if _, err := w.runCSVLink(ctx, q); err != s.fault || len(q.proofs) != 1 {
		t.Fatal("store outage", err)
	}
	wait := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: w.now, Backoff: 20 * time.Second})
	s.fault = attemptFailure(wait, nil)
	if worked, err := w.runCSVLink(ctx, q); err != nil || !worked || q.proofs[id].resumeAt.Before(wait.Due()) {
		t.Fatal("wait", worked, err, q.proofs[id].resumeAt)
	}
}

func TestCheckpointDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		last := time.Now()
		attempts := 0
		BatchWorker{}.runLoop(ctx, slog.Default(), func(context.Context) (bool, error) {
			attempts++
			elapsed := time.Since(last)
			if attempts == 12 {
				if elapsed != 90*time.Second {
					t.Errorf("Retry-After: %s", elapsed)
				}
				cancel()
			} else if elapsed > time.Minute {
				t.Errorf("attempt %d: %s", attempts, elapsed)
			}
			last = time.Now()
			if attempts == 11 {
				return false, probe.Failure{Err: ErrUnavailable, Hint: "90"}
			}
			return false, ErrUnavailable
		}, 1)
	})
}
