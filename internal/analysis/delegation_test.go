package analysis

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func targetQueue(o *cardOwner) (BatchWorker, *BatchDecisionAuthorities, context.Context) {
	w := BatchWorker{Store: &targetWorkerStore{liveStore: o.store}, Service: o.c.Service, Manifest: o.c.Manifest, Mandates: o.ctx.Value(batchMandateContextKey{}).(BatchMandateGateway)}
	q := new(BatchDecisionAuthorities)
	return w, q, WithCSVLinks(o.ctx, q)
}

func TestTargetDelegationEffects(t *testing.T) {
	for _, mode := range []string{"stop", "saved"} {
		t.Run(mode, func(t *testing.T) {
			o := newCardOwner(t, false)
			step := waitingTarget(t, o)
			w, q, ctx := targetQueue(o)
			switch mode {
			case "stop":
				o.store.rev.TargetStop = "INCOMPATIBLE"
			case "saved":
				step()
				step()
			}
			s, r := o.store.draft.Start, *o.store.rev
			before := Digest(r)
			bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
			bridge.calls = nil
			if mode == "saved" {
				store := &wakeStore{targetWorkerStore: w.Store.(*targetWorkerStore), wake: CSVTargetWake{AnalysisID: s.ID, PracticeRef: s.CSV.Pin.PracticeRef, RequestID: r.wakeRequest(), Scope: IdentityScope(o.i), Revision: r.Revision, Serial: r.Serial, Failures: 3}}
				w.Store = store
				w.Mandates = shortTicket{&wakeGateway{BatchMandateGateway: w.Mandates, o: o}}
				if _, err := w.runSavedTarget(ctx); err != nil || store.wake.Failures != 3 || store.due.Before(time.Now()) || store.due.After(time.Now().Add(6*time.Second)) || len(q.proofs) != 0 {
					t.Fatal(err, store.wake.Failures, store.due)
				}
			} else {
				o.i.Delegation = linkDelegation(35 * time.Second)
				q.Observe(s.ID, o.i)
				if _, err := w.runCSVLink(ctx, q); err != nil || len(q.proofs) != 0 {
					t.Fatal(err, len(q.proofs))
				}
			}
			for _, req := range bridge.calls {
				if req.OperationClass == "COMMAND" {
					t.Fatal(req.CapabilityID)
				}
			}
			if Digest(*o.store.rev) != before {
				t.Fatal("journal changed", o.store.rev.State, o.store.rev.TargetDispatches)
			}
		})
	}
}

type shortTicket struct{ *wakeGateway }

func (g shortTicket) CSVTarget(ctx context.Context, key BatchMandateKey, wake CSVTargetWake) (orchestration.GatewayResponse, error) {
	r, err := g.wakeGateway.CSVTarget(ctx, key, wake)
	body := previewObject(r.Body)
	body["delegation"] = linkDelegation(35 * time.Second)
	r.Body, _ = json.Marshal(body)
	return r, err
}

func TestTargetDelegationRenewedDuringTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newCardOwner(t, false)
		step := waitingTarget(t, o)
		step()
		step()
		w, q, ctx := targetQueue(o)
		id := o.store.draft.Start.ID
		o.i.Delegation = linkDelegation(time.Minute)
		q.Observe(id, o.i)
		old := o.i
		bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
		send := bridge.execute
		refreshed := false
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if !refreshed {
				refreshed = true
				time.Sleep(52300 * time.Millisecond)
				o.i.Delegation = linkDelegation(time.Minute)
				if _, err := o.c.CSVAdvance(ctx, o.i, o.store.draft.Start); err != nil {
					t.Fatal(err)
				}
			}
			if req.RowOperation == orchestration.RowPropose && req.Identity.Delegation == old.Delegation {
				t.Error("old turn sent")
			}
			return send(req)
		}
		if _, err := w.runCSVLink(ctx, q); err != nil || !refreshed || o.store.rev.State != CSVPrepared || o.store.rev.Dispatches != 0 {
			t.Fatal(err, refreshed, o.store.rev.State)
		}
		q.Observe(id, old)
		if _, err := w.runCSVLink(ctx, q); err != nil || o.proposals != 2 || o.store.rev.State != "VERIFYING" {
			t.Fatal(err, o.proposals, o.store.rev.State)
		}
	})
}

func TestTargetDelegation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newCardOwner(t, false)
		step := waitingTarget(t, o)
		step()
		step()
		r := *o.store.rev
		if r.State != CSVPrepared {
			t.Fatal(r.State)
		}
		w, q, ctx := targetQueue(o)
		id := o.store.draft.Start.ID
		bridge := o.c.Service.Gateway.(*tableAdoptionBridge)
		send := bridge.execute
		calls := 0
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.RowOperation == orchestration.RowPropose {
				calls++
				time.Sleep(12 * time.Second)
			}
			return send(req)
		}
		o.i.Delegation = linkDelegation(time.Minute)
		q.Observe(id, o.i)
		time.Sleep(52300 * time.Millisecond)
		if _, err := w.runCSVLink(ctx, q); err != nil {
			t.Fatal(err)
		}
		if calls != 0 || o.store.rev.Dispatches != 0 || o.store.rev.Attempts != r.Attempts || o.store.rev.State != CSVPrepared || o.store.rev.DispatchOpen || !o.store.rev.Due.IsZero() {
			t.Fatalf("7.7s left: calls=%d dispatches=%d state=%s", calls, o.store.rev.Dispatches, o.store.rev.State)
		}
		time.Sleep(2 * time.Minute)
		if worked, err := w.runCSVLink(ctx, q); err != nil || worked {
			t.Fatal(worked, err)
		}
		o.store.restart(t)
		q = new(BatchDecisionAuthorities)
		ctx = WithCSVLinks(o.ctx, q)
		o.i.Delegation = linkDelegation(time.Minute)
		if _, err := o.c.CSVAdvance(ctx, o.i, o.store.draft.Start); err != nil {
			t.Fatal(err)
		}
		// The owner is still working when a second chat and a second
		// worker see the same saved dispatch.
		done := make(chan error, 1)
		go func() { _, err := w.runCSVLink(ctx, q); done <- err }()
		synctest.Wait()
		if calls != 1 || !o.store.rev.DispatchOpen {
			t.Fatal("no fenced dispatch", calls)
		}
		if _, err := o.c.CSVAdvance(ctx, o.i, o.store.draft.Start); err != nil {
			t.Fatal(err)
		}
		if _, err := w.runCSVLink(ctx, q); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil || calls != 1 || o.store.rev.State != "VERIFYING" || o.store.rev.CommandKey != r.CommandKey {
			t.Fatal(err, calls, o.store.rev.State)
		}
	})
}
