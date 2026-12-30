package orchestration

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
)

type linkLedger struct {
	sync.Mutex
	claims   map[string]AdmissionDecision
	calls    []GatewayRequest
	first    GatewayResponse
	lost     bool
	accepted map[string]GatewayResponse
}

func (l *linkLedger) Reserve(_ context.Context, in AdmissionRequest) (AdmissionDecision, error) {
	l.Lock()
	defer l.Unlock()
	if d, ok := l.claims[in.IdempotencyKey]; ok {
		d.Replay = true
		return d, nil
	}
	d := AdmissionDecision{AttemptID: in.AttemptID, AttemptState: "ADMITTED"}
	l.claims[in.IdempotencyKey] = d
	return d, nil
}
func (*linkLedger) Dispatch(context.Context, uuid.UUID, string, time.Duration, int64) error {
	return nil
}
func (l *linkLedger) Reconcile(_ context.Context, id uuid.UUID, _ Cost, out AttemptOutcome) error {
	l.Lock()
	defer l.Unlock()
	for k, d := range l.claims {
		if d.AttemptID == id {
			d.AttemptState = "FAILED"
			if out.Success {
				d.AttemptState = "SUCCEEDED"
			}
			d.Observation = out.Observation()
			d.ResultID = out.ResultID
			l.claims[k] = d
		}
	}
	return nil
}
func (l *linkLedger) Execute(_ context.Context, in GatewayRequest, _ time.Duration) (GatewayResponse, error) {
	l.Lock()
	defer l.Unlock()
	l.calls = append(l.calls, in)
	if len(l.calls) == 1 && !l.lost {
		return l.first, nil
	}
	if receipt, ok := l.accepted[in.IdempotencyKey]; ok {
		return receipt, nil
	}
	receipt := GatewayResponse{Status: 200, Body: []byte(`{"requestId":"` + uuid.NewString() + `"}`)}
	l.accepted[in.IdempotencyKey] = receipt
	if l.lost {
		return GatewayResponse{Status: 200}, io.ErrUnexpectedEOF
	}
	return receipt, nil
}

func TestCSVLinkResume(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		header   string
		replicas int
	}{
		{"throttle", 429, "", 1},
		{"restart", 429, "15", 1},
		{"invalid", 503, "bad", 1},
		{"negative", 503, "-1", 1},
		{"excessive", 503, "999999", 1},
		{"lost", 0, "", 1},
		{"replicas", 429, "", 2},
		{"early", 425, "", 1},
		{"server", 500, "", 1},
		{"timeout", 408, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := &linkLedger{
					claims: map[string]AdmissionDecision{}, accepted: map[string]GatewayResponse{},
					first: GatewayResponse{Status: tc.status, RetryAfter: tc.header, Problem: &Problem{Status: tc.status}},
					lost:  tc.status == 0,
				}
				service := func() Service {
					return Service{Auth: &fakeAuth{true}, Gateway: l, Admission: l, FingerprintKey: make([]byte, 32)}
				}
				in := invocation()
				in.Identity.ActorType, in.Identity.Delegation = "HUMAN", "proof"
				in.Owner, in.OperationClass, in.CapabilityID = "semantic", "COMMAND", "ouf.semantic.discovery"
				in.GatewayBindingRef = "capability://" + in.CapabilityID
				in.Maximum.ResultBytes = 1024
				in.Arguments = []byte(`{"idempotencyKey":"csv-link:11111111-1111-4111-8111-111111111111","requestedArtifactType":"RELATIONSHIP"}`)
				s := service()
				var failures CSVLinkFailures
				r, err := s.Call(failures.Context(t.Context()), in)
				d := DecideAttempt(AttemptEvent{Operation: CSVSearch, Result: r, Err: err})
				if d.Action() != Wait || tc.header == "999999" && time.Until(d.Due()) < 999998*time.Second || tc.header != "999999" && d.Due().After(time.Now().Add(time.Minute)) {
					t.Fatal(d, err)
				}
				if tc.header == "15" && time.Until(d.Due()) < 14*time.Second {
					t.Fatal("owner floor lost")
				}
				stop := DecideAttempt(AttemptEvent{Operation: Schedule, Result: Result{Decision: d}, Number: 128, Limit: 128})
				if stop.Action() != Wait || time.Until(stop.Due()) < SlowRetry || stop.Due().Before(d.Due()) {
					t.Fatal(stop)
				}
				failures.Record(r, d)
				wait := DecideAttempt(AttemptEvent{Operation: Schedule, Result: Result{Decision: d}, Backoff: 5 * time.Second, Number: 1, Limit: 128})
				if wait.Action() != Wait || time.Until(wait.Due()) < 5*time.Second {
					t.Fatal(wait)
				}
				time.Sleep(time.Until(wait.Due()))
				checkpoint, err := json.Marshal(failures)
				if err != nil || failures != 1 {
					t.Fatal(failures, err)
				}
				var wg sync.WaitGroup
				for range tc.replicas {
					wg.Go(func() {
						next := s
						slot := failures
						if tc.name != "throttle" {
							next = service()
							slot = 0
							if err := json.Unmarshal(checkpoint, &slot); err != nil {
								t.Error(err)
								return
							}
						}
						r, err := next.Call(slot.Context(t.Context()), in)
						if err != nil || !r.Replay && len(r.Body) == 0 {
							t.Error(r, err)
						}
					})
				}
				wg.Wait()
				if len(l.accepted) != 1 || len(l.calls) != 2 || len(l.claims) != 2 || l.calls[0].IdempotencyKey != l.calls[1].IdempotencyKey || l.calls[0].RequestHash != l.calls[1].RequestHash {
					t.Fatal("dispatch/claim counts", len(l.calls), len(l.claims))
				}
			})
		})
	}
}

func TestCSVSearchBoundaries(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409, 422, 451} {
		d := DecideAttempt(AttemptEvent{Operation: CSVSearch, Result: Result{Observation: OwnerObservation{Status: status, Reason: InvalidWindow}}})
		if d.Action() != Stop {
			t.Fatal(status, d)
		}
	}
	for _, err := range []error{context.DeadlineExceeded, &net.DNSError{IsTemporary: true}} {
		d := DecideAttempt(AttemptEvent{Operation: CSVSearch, Err: err})
		var failures CSVLinkFailures
		failures.Record(Result{}, d)
		if d.Action() != Wait || failures != 0 {
			t.Fatal(d, failures)
		}
		next := DecideAttempt(AttemptEvent{Operation: Schedule, Result: Result{Decision: d}, Backoff: 15 * time.Second, Deadline: time.Now().Add(10 * time.Second)})
		if next.Action() != Wait || time.Until(next.Due()) < 14*time.Second {
			t.Fatal(next)
		}
	}
	for _, state := range []string{"RUNNING", "ADMITTED", "SUCCEEDED"} {
		r := Result{Replay: true, AttemptState: state, AttemptID: uuid.New(), Observation: OwnerObservation{Due: time.Now().Add(time.Minute)}}
		var failures CSVLinkFailures
		failures.Record(r, DecideAttempt(AttemptEvent{Operation: CSVSearch, Result: r}))
		if failures != 0 {
			t.Fatal(state)
		}
	}
}

type heldOwner struct{ response GatewayResponse }

func (g *heldOwner) Execute(ctx context.Context, _ GatewayRequest, _ time.Duration) (GatewayResponse, error) {
	<-ctx.Done()
	return g.response, ctx.Err()
}

// The page's own window may cut a search. Only an owner that stays silent
// for its whole timeout leaves a wait for the next reader.
func TestCSVSearchWindowLeavesNoOwnerWait(t *testing.T) {
	for _, own := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			a := &waitClockAdmission{}
			s := Service{Auth: &fakeAuth{true}, Gateway: &heldOwner{}, Admission: a, FingerprintKey: make([]byte, 32)}
			in := invocation()
			in.Identity.ActorType, in.Identity.Delegation = "HUMAN", "proof"
			ctx := WithCSVSearchRetry(t.Context())
			if own {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, time.Second)
				defer cancel()
			} else {
				in.Timeout = 3 * time.Second
				s.Gateway = &timedOutOwner{}
			}
			if _, err := s.Call(ctx, in); err == nil {
				t.Fatal("cut call accepted")
			}
			saved, err := s.SavedObservation(t.Context(), in.Identity, in.CapabilityID, in.OperationClass, in.Arguments)
			if err != nil || saved.Code != "OWNER_NETWORK_INTERRUPTED" {
				t.Fatal(saved, err)
			}
			gate := DecideAttempt(AttemptEvent{Operation: Resume, Result: Result{Observation: saved}})
			if want := map[bool]AttemptAction{true: Proceed, false: Wait}[own]; gate.Action() != want {
				t.Fatal(own, gate.Action(), saved)
			}
		})
	}
}

type timedOutOwner struct{}

func (*timedOutOwner) Execute(ctx context.Context, _ GatewayRequest, d time.Duration) (GatewayResponse, error) {
	call, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	<-call.Done()
	return GatewayResponse{}, call.Err()
}

func TestDispatchDeadlineAttribution(t *testing.T) {
	for _, tc := range []struct {
		name, retryAfter, reason string
		window, delay            time.Duration
	}{
		{"caller first", "", callerDeadline, time.Second, 0},
		{"equal", "", callerDeadline, 2 * time.Second, 0},
		{"caller with owner floor", "60", callerDeadline, time.Second, time.Minute},
		{"owner first", "", "OWNER_TIMEOUT", 3 * time.Second, time.Duration(PollIntervalSeconds) * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := &waitClockAdmission{}
				g := &heldOwner{response: GatewayResponse{RetryAfter: tc.retryAfter}}
				s := Service{Auth: &fakeAuth{true}, Gateway: g, Admission: a, FingerprintKey: make([]byte, 32)}
				in := invocation()
				in.OperationClass, in.CapabilityID = "READ", "urban.acquisition.read"
				in.GatewayBindingRef = "capability://" + in.CapabilityID
				in.Timeout = 2 * time.Second
				ctx, cancel := context.WithTimeout(t.Context(), tc.window)
				defer cancel()
				start := time.Now()
				r, err := s.Call(ctx, in)
				if err != context.DeadlineExceeded || time.Since(start) != min(tc.window, in.Timeout) {
					t.Fatal(err, time.Since(start))
				}
				saved, err := s.SavedObservation(t.Context(), in.Identity, in.CapabilityID, in.OperationClass, in.Arguments)
				var due time.Time
				if tc.delay > 0 {
					due = time.Now().Add(tc.delay)
				}
				if err != nil || saved != r.Observation || saved.Code != "OWNER_NETWORK_INTERRUPTED" ||
					saved.Reason != tc.reason || !saved.Due.Equal(due) {
					t.Fatal(saved, err)
				}
			})
		})
	}
}

func TestCallerDeadlineKeepsDispatchedEffectUncertain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &waitClockAdmission{}
		s := Service{Auth: &fakeAuth{true}, Gateway: &heldOwner{}, Admission: a, FingerprintKey: make([]byte, 32)}
		in := invocation()
		in.Identity.ActorType, in.Identity.Delegation = "HUMAN", "proof"
		in.Owner, in.OperationClass, in.CapabilityID = "semantic", "COMMAND", "ouf.semantic.propose"
		in.GatewayBindingRef = "capability://" + in.CapabilityID
		in.IdempotencyKey, in.BatchEffectFence = uuid.NewString(), uuid.NewString()
		in.Arguments, _ = json.Marshal(map[string]string{"commandKey": in.IdempotencyKey})
		ctx, cancel := context.WithTimeout(t.Context(), in.Timeout)
		defer cancel()
		r, err := s.Call(ctx, in)
		if err != context.DeadlineExceeded || !r.Decision.Uncertain() || !a.outcome.Decision.Uncertain() ||
			r.Decision.Action() != Wait || r.Decision.Reason() != callerDeadline {
			t.Fatal(r.Decision, a.outcome.Decision, err)
		}
	})
}
