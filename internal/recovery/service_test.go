package recovery

import (
	"context"
	"errors"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"testing"
	"testing/synctest"
	"time"
)

type fakeStore struct {
	closed    int
	held      []uuid.UUID
	candidate Candidate
	applied   []OwnerEvidence
}

func (f *fakeStore) CloseLostReads(context.Context, time.Time, int) (int, error) {
	n := f.closed
	f.closed = 0
	return n, nil
}

func TestLostReadsSettledDespiteMissingRoute(t *testing.T) {
	store := &fakeStore{closed: 1, candidate: Candidate{BackendRequestID: "command"}}
	w := service(store, fakeOwner{err: ErrRouteUnavailable})
	for _, want := range []int{1, 0} {
		got, err := w.RunOnce(t.Context(), time.Now())
		if err != nil || got.Reconciled != want || got.Unresolved != 1 {
			t.Fatalf("got %+v %v, want %d settled reads and one unresolved command", got, err, want)
		}
	}
}

func (f *fakeStore) HoldRecovery(_ context.Context, id uuid.UUID, _ string) error {
	f.held = append(f.held, id)
	return nil
}

func (f *fakeStore) MarkStaleAndClaim(context.Context, time.Time, time.Time, string, time.Duration, int) ([]Candidate, error) {
	return []Candidate{f.candidate}, nil
}
func (f *fakeStore) ApplyOwnerEvidence(_ context.Context, _ uuid.UUID, _ string, e OwnerEvidence) error {
	f.applied = append(f.applied, e)
	return nil
}
func (f *fakeStore) ExpireUnknown(context.Context, time.Time, time.Time, int) (int, error) {
	return 0, nil
}

type fakeOwner struct {
	e   OwnerEvidence
	err error
}

func (f fakeOwner) QueryOutcome(context.Context, OwnerQuery) (OwnerEvidence, error) {
	return f.e, f.err
}
func service(store *fakeStore, owner fakeOwner) Service {
	return Service{Store: store, Owner: owner, WorkerID: "worker-1", Lease: time.Minute, AdmissionGrace: time.Minute, MaxUnknownHold: time.Hour, Batch: 1}
}
func TestDeterministicOwnerOutcomeIsApplied(t *testing.T) {
	id := uuid.New()
	store := &fakeStore{candidate: Candidate{id, "backend-1", "udp", "cap", "corr"}}
	result, err := service(store, fakeOwner{e: OwnerEvidence{BackendRequestID: "backend-1", Outcome: "SUCCEEDED", OutcomeCode: "OK", ActualToolCalls: 1}}).RunOnce(context.Background(), time.Now())
	if err != nil || result.Reconciled != 1 || len(store.applied) != 1 {
		t.Fatalf("%+v %v", result, err)
	}
}

type incompleteReceiptStore struct{ fakeStore }

func (s *incompleteReceiptStore) ApplyOwnerEvidence(ctx context.Context, id uuid.UUID, worker string, e OwnerEvidence) error {
	if e.Outcome == "SUCCEEDED" {
		return ErrObjectEvidenceRequired
	}
	return s.fakeStore.ApplyOwnerEvidence(ctx, id, worker, e)
}

func TestReceiptWithoutObjectsIsNotInvalidEvidence(t *testing.T) {
	store := new(incompleteReceiptStore)
	store.candidate.BackendRequestID = "request"
	w := service(&store.fakeStore, fakeOwner{e: OwnerEvidence{BackendRequestID: "request", Outcome: "SUCCEEDED"}})
	w.Store = store
	result, err := w.RunOnce(t.Context(), time.Now())
	if err != nil || result.Unresolved != 1 || result.Reconciled != 0 || len(store.held) != 0 || len(store.applied) != 1 || store.applied[0].OutcomeCode != ErrObjectEvidenceRequired.Error() {
		t.Fatal(result, store.held, store.applied, err)
	}
}

func TestMissingRecoveryRouteIsTerminal(t *testing.T) {
	for _, cause := range []error{ErrRouteUnavailable, ErrCredentialRejected, orchestration.ErrTransportPermanent} {
		store := &fakeStore{candidate: Candidate{uuid.New(), "backend-1", "onboarding", "ouf.managed-source.onboarding.create", "corr"}}
		result, err := service(store, fakeOwner{err: cause}).RunOnce(t.Context(), time.Now())
		if err != nil || result.Unresolved != 1 || result.Reconciled != 0 || result.StillUnknown != 0 || len(store.applied) != 1 || store.applied[0].Outcome != "UNRESOLVED" || store.applied[0].OutcomeCode != cause.Error() {
			t.Fatalf("cause %v: %+v %v", cause, result, err)
		}
	}
}
func TestUnavailableOwnerPreservesUnknown(t *testing.T) {
	store := &fakeStore{candidate: Candidate{uuid.New(), "backend-1", "udp", "cap", "corr"}}
	result, err := service(store, fakeOwner{err: errors.New("down")}).RunOnce(context.Background(), time.Now())
	if err != nil || result.StillUnknown != 1 || store.applied[0].Outcome != "UNKNOWN" {
		t.Fatalf("%+v %v", result, err)
	}
}

type ownerWait struct{ error }

func (ownerWait) RetryAfter() string { return "172800" }

func TestRecoveryKeepsOwnerFloorAcross48Hours(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := &fakeStore{candidate: Candidate{uuid.New(), "backend-1", "udp", "cap", "corr"}}
	w := service(store, fakeOwner{err: ownerWait{errors.New("down")}})
	w.Now = func() time.Time { return now }
	result, err := w.RunOnce(t.Context(), now)
	if err != nil || result.StillUnknown != 1 || !store.applied[0].NotBefore.Equal(now.Add(48*time.Hour)) {
		t.Fatal(result, store.applied, err)
	}
}

type recoveryQueue struct {
	fakeStore
	expired bool
}

func (s *recoveryQueue) MarkStaleAndClaim(_ context.Context, _, _ time.Time, _ string, _ time.Duration, limit int) ([]Candidate, error) {
	queue := []Candidate{{AttemptID: uuid.New(), BackendRequestID: "bad"}, {AttemptID: uuid.New(), BackendRequestID: "good"}}
	queue = queue[len(s.held)+len(s.applied):]
	return queue[:min(limit, len(queue))], nil
}

func (s *recoveryQueue) ExpireUnknown(context.Context, time.Time, time.Time, int) (int, error) {
	s.expired = true
	return 0, nil
}

func TestInvalidEvidenceDoesNotStarveOtherClaims(t *testing.T) {
	store := new(recoveryQueue)
	w := service(&store.fakeStore, fakeOwner{e: OwnerEvidence{BackendRequestID: "good", Outcome: "SUCCEEDED"}})
	w.Store, w.Batch = store, 2
	result, err := w.RunOnce(t.Context(), time.Now())
	if !errors.Is(err, ErrInvalidOwnerEvidence) || len(store.held) != 1 || result.Reconciled != 1 || len(store.applied) != 1 || store.applied[0].BackendRequestID != "good" || !store.expired {
		t.Fatal(result, err, store.expired)
	}
}

func TestMismatchedEvidenceCannotResolveAttempt(t *testing.T) {
	store := &fakeStore{candidate: Candidate{uuid.New(), "backend-1", "udp", "cap", "corr"}}
	_, err := service(store, fakeOwner{e: OwnerEvidence{BackendRequestID: "other", Outcome: "SUCCEEDED"}}).RunOnce(context.Background(), time.Now())
	if !errors.Is(err, ErrInvalidOwnerEvidence) || len(store.applied) != 0 {
		t.Fatalf("err=%v", err)
	}
}

type slowFirst struct{}

func (slowFirst) QueryOutcome(ctx context.Context, q OwnerQuery) (OwnerEvidence, error) {
	if q.BackendRequestID == "bad" {
		<-ctx.Done()
		return OwnerEvidence{}, ctx.Err()
	}
	return OwnerEvidence{BackendRequestID: q.BackendRequestID, Outcome: "SUCCEEDED"}, nil
}
func TestSlowRecoveryClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := new(recoveryQueue)
		store.closed = 1
		w := service(&store.fakeStore, fakeOwner{})
		w.Store, w.Owner, w.Batch = store, slowFirst{}, 50
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		got, err := w.RunOnce(ctx, time.Now())
		if err != nil || got.Reconciled != 2 || got.StillUnknown != 1 || !store.expired {
			t.Fatal(got, err)
		}
	})
}

type delayedLookup struct{}

func (delayedLookup) QueryOutcome(context.Context, OwnerQuery) (OwnerEvidence, error) {
	time.Sleep(4 * time.Second)
	return OwnerEvidence{}, ownerWait{errors.New("down")}
}
func TestRecoveryDelayPerResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := new(recoveryQueue)
		w := service(&store.fakeStore, fakeOwner{})
		w.Store, w.Owner, w.Batch = store, delayedLookup{}, 2
		start := time.Now()
		if _, err := w.RunOnce(t.Context(), start); err != nil || len(store.applied) != 2 {
			t.Fatal(err)
		}
		for i, e := range store.applied {
			if !e.NotBefore.Equal(start.Add(48*time.Hour + time.Duration(i+1)*4*time.Second)) {
				t.Errorf("item %d: %s", i, e.NotBefore.Sub(start))
			}
		}
	})
}
