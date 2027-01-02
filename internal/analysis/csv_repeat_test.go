package analysis

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func checkCSVLook(t *testing.T, n int, wait time.Duration) {
	t.Helper()
	base := min(longestLook, time.Duration(float64(firstLook)*math.Pow(1.5, float64(min(n-1, 14)))))
	if wait < base || wait > min(longestLook, base+base/5) {
		t.Fatalf("look %d: %v", n, wait)
	}
}

type lateCSVGateway struct {
	tableWorkerFixtureGateway
	requestsSeen []BatchMandateDispatch
	lost         int
}

func (g *lateCSVGateway) Dispatch(_ context.Context, r BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	g.requestsSeen = append(g.requestsSeen, r)
	if len(g.requestsSeen) <= g.lost {
		return orchestration.GatewayResponse{}, "", context.DeadlineExceeded
	}
	return g.response, "binding", nil
}

func TestLateCSVDispatch(t *testing.T) {
	for _, stage := range []string{BatchRequest, TableRowClasses, TableAssess} {
		t.Run(stage, func(t *testing.T) {
			d, items, snap, _, ctx := interactiveCSV(t)
			start := time.Now().UTC()
			m := &d.Start.Mandate
			m.Binding = testCSVActiveBinding(*m, d.Start.ID, start.Add(batchBudget))
			pub := items[0].Disposition.Publication
			col := TableWorkItem{Name: items[0].Name, State: TableWorkState{Started: start, Stage: stage, Intent: "sigla", Attempts: 40, ConsecutiveFailures: 4}}
			id := uuid.NewString()
			reply := csvObject{"requestId": id, "state": "PENDING"}
			switch stage {
			case TableRowClasses:
				col.Ordinal = -1
				reply = csvObject{"catalogHash": d.CatalogHash, "recommendedRef": d.RowClass.ClassRef, "candidates": []any{csvObject{"classRef": d.RowClass.ClassRef, "evidence": []any{}, "gaps": []any{}, "definition": csvObject{"text": "definition", "predicate": "urn:label", "sourceRef": "urn:source", "release": "one", "fileSha256": strings.Repeat("a", 64)}}}}
			case TableAssess:
				col.State.Options = []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}
				reply = csvObject{"verdict": "FIT", "assessRef": id, "bindingHash": strings.Repeat("f", 64), "expiresAt": start.Add(30 * time.Hour), "evidence": []any{csvObject{"code": "IDENTITY_TRANSFORM", "ordinal": 0, "details": csvObject{"version": 1}}}, "gaps": []any{}, "reasonCodes": []string{}}
			}
			for _, lost := range []int{1, 100} {
				now := start
				g := &lateCSVGateway{lost: lost}
				g.view = m.BoundView()
				g.response = liveResponse(reply)
				job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, ClassRef: d.RowClass.ClassRef, Columns: []TableWorkItem{col}}
				step := func() TableWorkResult {
					t.Helper()
					job.Lease = now.Add(BatchLease)
					job.Revision++
					w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
					out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{Languages: []string{"it"}})
					if err != nil || len(out) != 1 {
						t.Fatal(err)
					}
					return out[0]
				}
				for n := 1; n <= lost; n++ {
					r := step()
					if r.BlockCode != "" || r.State.Attempts != 40 || r.State.ConsecutiveFailures != 4 || r.State.ReplyLooks != n {
						t.Fatal(n, r.BlockCode, r.State.Attempts, r.State.ReplyLooks)
					}
					checkCSVLook(t, n, r.Due.Sub(now))
					data, _ := json.Marshal(r.State)
					job.Columns[0].State = TableWorkState{}
					if err := json.Unmarshal(data, &job.Columns[0].State); err != nil {
						t.Fatal(err)
					}
					now = r.Due
				}
				saved := job.Columns[0]
				r := step()
				if r.BlockCode != "" || len(g.requestsSeen) != lost+1 || r.State.ReplyLooks != 0 || stage == BatchRequest && r.State.RequestID != id || stage == TableRowClasses && r.RowClass == nil || stage == TableAssess && r.Disposition.Preferred == nil {
					t.Fatal("answer", lost, r.BlockCode, len(g.requestsSeen))
				}
				first := g.requestsSeen[0]
				for _, req := range g.requestsSeen[1:] {
					if string(req.Arguments) != string(first.Arguments) || string(req.TableContext) != string(first.TableContext) {
						t.Fatal("changed command")
					}
				}
				job.Columns[0] = saved
				now = start.Add(batchBudget)
				if r := step(); r.BlockCode != "" || len(g.requestsSeen) != lost+2 {
					t.Fatal("deadline", r.BlockCode)
				}
			}
		})
	}
}

func TestLateCSVAdmissions(t *testing.T) {
	for _, tool := range []string{csvOpen, TableAssess} {
		t.Run(tool, func(t *testing.T) {
			for _, lost := range []int{1, 4, 100} {
				d, _, snap, i, ctx := interactiveCSV(t)
				i.Scopes = append(i.Scopes, csvOpen)
				sum, _ := snap.Checksum()
				b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
				d.Start.Epoch = decisionEpoch(b.decision)
				d.Start.Authority = BatchAuthorityBinding(i)
				key := uuid.NewString()
				effects := map[string]bool{}
				b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if lost == 1 && len(b.calls) == 1 {
						return orchestration.GatewayResponse{}, context.DeadlineExceeded
					}
					effects[r.IdempotencyKey] = true
					if len(b.calls) <= lost {
						return orchestration.GatewayResponse{}, context.DeadlineExceeded
					}
					return liveResponse(csvObject{"sourceId": "s", "onboardingVersionId": uuid.NewString()}), nil
				}
				admission := &csvWindowAdmission{tableAdoptionBridge: b, remaining: 10000}
				step := func() (orchestration.Result, error) {
					service := &orchestration.Service{Auth: b, Admission: admission, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}
					if tool == csvOpen {
						c := Coordinator{Manifest: snap, Service: service}
						return c.csvCall(ctx, i, sum, "", csvOpen, 0, csvCreate(d.Start.Profile, i.TenantID))
					}
					w := BatchWorker{Manifest: snap, Service: service}
					return w.callTableReview(ctx, i, sum, &d.Start, TableAssess, csvObject{"expectedRevision": 1}, key, json.RawMessage(`{"profile":{"profileVersion":1}}`))
				}
				var elapsed time.Duration
				for n := 1; n <= lost; n++ {
					r, err := step()
					if err == nil || len(b.calls) != n || r.AttemptID == uuid.Nil || !r.Decision.Look() {
						t.Fatal(n, err, len(b.calls))
					}
					row := b.Attempt(r.AttemptID)
					wait := row.Observation.Due.Sub(row.Observation.At)
					checkCSVLook(t, n, wait)
					row.AttemptState = "UNKNOWN"
					if n == 1 || n == 50 {
						again, err := step()
						if err == nil || !again.Observation.Due.Equal(row.Observation.Due) || len(b.calls) != n {
							t.Fatal("early replay", err)
						}
					}
					elapsed += wait
					row.Observation.Due = time.Now().Add(-time.Second)
					b.Attempt(uuid.MustParse(b.calls[0].AttemptID)).Observation.At = time.Now().Add(-elapsed)
					if lost == 4 {
						admission.remaining = n
						_, err := step()
						d := orchestration.DecisionFromError(err)
						if !d.AdmissionWait() || len(b.calls) != n || elapsed >= time.Minute {
							t.Fatal("window", n, err, len(b.calls), elapsed)
						}
						admission.remaining = 10000
					}
				}
				if _, err := step(); err != nil || len(b.calls) != lost+1 || len(effects) != 1 {
					t.Fatal("answer", err, len(b.calls), len(effects))
				}
				for _, r := range b.calls {
					if string(r.Arguments) != string(b.calls[0].Arguments) || string(r.TableContext) != string(b.calls[0].TableContext) {
						t.Fatal("changed command")
					}
				}
				b.Attempt(uuid.MustParse(b.calls[0].AttemptID)).Observation.At = time.Now().Add(-batchBudget)
				if _, err := step(); err != nil || len(b.calls) < lost+1 || len(b.calls) > lost+2 || len(effects) != 1 {
					t.Fatal("late receipt", err, len(b.calls))
				}
			}
		})
	}
}

func TestCSVRepeatExceptions(t *testing.T) {
	d, items, snap, _, ctx := interactiveCSV(t)
	now := time.Now()
	g := &lateCSVGateway{lost: 1}
	g.view = d.Start.Mandate.BoundView()
	w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
	job := TableWork{Start: d.Start, CatalogHash: d.CatalogHash, ClassRef: d.RowClass.ClassRef, Lease: now.Add(BatchLease), Revision: 1}
	pub := items[0].Disposition.Publication
	job.Columns = []TableWorkItem{{State: TableWorkState{Started: now, Attempts: 4, ConsecutiveFailures: 4, Stage: TableAssess, Options: []TableWorkOption{{TermRef: pub.SemanticID, Publication: pub}}}}}
	check := func() {
		t.Helper()
		out, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{})
		if err != nil || len(out) != 1 || out[0].State.Attempts != 5 || out[0].State.ReplyLooks != 0 || out[0].Due.Sub(now) < 15*time.Minute {
			t.Fatal(err, out)
		}
	}
	job.Start.CSV = nil
	t.Setenv(TableCatalogSetting, job.CatalogHash)
	check()
	job.Start = d.Start
	job.Columns[0].State.Attempts = 4
	g.response = semanticProblem(503, "ROW_PIN_PENDING")
	check()
	if repeatCSV("other", true) || repeatCSV(TableAssess, false) {
		t.Fatal("unproven replay")
	}
}

func TestCSVRepeatBudget(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	for _, status := range []int{0, 408, 425, 503, 409} {
		response := orchestration.GatewayResponse{Status: status}
		var err error
		if status == 0 {
			err = context.DeadlineExceeded
		}
		if status == 503 {
			response = semanticProblem(status, "ROW_PIN_PENDING")
		}
		seen := orchestration.ObserveOwner(response, err, now)
		d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.OpenCSV, Clock: func() time.Time { return now }, Result: orchestration.Result{AttemptID: uuid.New(), Observation: seen, Problem: response.Problem}, Err: err, Number: MaxRetryAttempts, Limit: MaxRetryAttempts, Backoff: 15 * time.Minute, LookBackoff: 5 * time.Second})
		if status != 0 {
			if d.Look() || status == 409 && d.Action() != orchestration.Stop || status != 409 && (d.Action() != orchestration.Wait || d.Due().Before(now.Add(15*time.Minute))) {
				t.Fatal(status, d)
			}
			continue
		}
		if !d.Look() || d.Action() != orchestration.Wait || d.Due().Sub(now) != 5*time.Second {
			t.Fatal(d)
		}
		r := CSVRevision{Started: now, Attempts: 4}
		r.pause(now, d)
		if r.Attempts != 4 || !r.Due.Equal(d.Due()) {
			t.Fatal(r.Attempts, r.Due)
		}
	}
}

type proposalWindow struct {
	*tableAdoptionBridge
	capability string
	end        time.Time
	keys       []string
}

func (w *proposalWindow) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if in.CapabilityID == csvReview {
		w.keys = append(w.keys, in.IdempotencyKey)
	}
	if in.CapabilityID == w.capability {
		now := time.Now()
		w.end = now.Add(30 * time.Second)
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "EQUIVALENT_ATTEMPTS", now, w.end)
	}
	return w.tableAdoptionBridge.Reserve(ctx, in)
}

func TestCSVProposalAdmissionCheckpoint(t *testing.T) {
	o := newPracticeOwner(t)
	w := &proposalWindow{tableAdoptionBridge: o.run.c.Service.Admission.(*tableAdoptionBridge), capability: csvReview}
	o.run.c.Service.Admission = w
	first := o.until(t, state(CSVPrepared))
	if len(w.keys) != 1 || len(o.keys) != 0 || !first.Due.Equal(w.end) || first.Dispatches != 0 || first.AdmissionWaits != 1 {
		t.Fatal("unsent reservation", first.State, first.Dispatches, first.Due, w.end)
	}
	if !first.AtRequestLimit() {
		t.Fatal("the limit is not told")
	}
	early, err := o.run.step(nil)
	if err != nil || early.Serial != first.Serial || !early.Due.Equal(w.end) || len(w.keys) != 1 {
		t.Fatal("early replay", err, early.Serial)
	}
	// A full window at the edge of the budget must still allow delivery.
	r := o.run.store.rev
	r.Attempts = MaxRetryAttempts - 2 + r.AdmissionWaits
	r.ConsecutiveFailures = 4
	for range 3 {
		next, err := o.step(t)
		if err != nil || next.State != CSVPrepared || !next.Due.Equal(w.end) || next.Dispatches != 0 || next.ConsecutiveFailures != 4 || next.sessionAttempts() != MaxRetryAttempts-2 {
			t.Fatal("window", err, next.State, next.Dispatches, next.ConsecutiveFailures, next.sessionAttempts())
		}
	}
	// The same clock after another cause, and another state, are not a limit.
	failed := *o.run.store.rev
	failed.pause(time.Now(), orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule}))
	sentOnce := *o.run.store.rev
	sentOnce.State = CSVUncertain
	if !o.run.store.rev.AtRequestLimit() || failed.AtRequestLimit() || sentOnce.AtRequestLimit() || (CSVRevision{State: CSVPrepared}).AtRequestLimit() {
		t.Fatal("limit", o.run.store.rev.Due, failed.Due)
	}
	w.capability = ""
	sent, err := o.step(t)
	if err != nil || sent.State != "VERIFYING" || sent.AtRequestLimit() || sent.Dispatches != 1 || len(o.keys) != 1 || len(w.keys) != 5 {
		t.Fatal("resume", err, sent.State, sent.Dispatches, len(o.keys), len(w.keys))
	}
	for _, k := range w.keys {
		if k != first.CommandKey {
			t.Fatal("changed admission key")
		}
	}
	w.capability = pinRead
	read, err := o.step(t)
	if err != nil || read.State != sent.State || read.Attempts != sent.Attempts+1 || read.sessionAttempts() != sent.sessionAttempts() || !read.Due.Equal(w.end) || read.ConsecutiveFailures != 0 {
		t.Fatal("read checkpoint", err, read.State, read.Attempts, read.Due)
	}
	var j CSVTerms
	j.restoreRevision(read)
	if j.Attempts != read.chargedAttempts() {
		t.Fatal("charged a wait during revalidation")
	}
}

func TestCSVAdmissionKeepsUncertainDispatch(t *testing.T) {
	now := time.Now().UTC()
	open := CSVRevision{Started: now, State: CSVUncertain, Delivery: DeliveryUncertain, DispatchOpen: true, Dispatches: 2, EarlierUnknown: true, ConsecutiveFailures: 3}
	window := orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "TOOL_CALLS", now, now.Add(time.Minute))
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, PriorUnknown: true, Reopening: true, Err: window})
	wait := open
	wait.pause(now, decision)
	wait.Serial++
	if !decision.Uncertain() || !open.CanAdvance(wait) || !wait.Due.Equal(now.Add(time.Minute)) || wait.sessionAttempts() != 0 {
		t.Fatal("lost reservation", wait.State, wait.Due)
	}
	invalid := wait
	invalid.State, invalid.Delivery = CSVPrepared, DeliveryPrepared
	invalid.DispatchOpen, invalid.EarlierUnknown = false, false
	invalid.Dispatches--
	if open.CanAdvance(invalid) {
		t.Fatal("returned an uncertain slot")
	}
	invalid = wait
	invalid.AdmissionWaits++
	if open.CanAdvance(invalid) {
		t.Fatal("credited two waits for one checkpoint")
	}
}

func TestCSVWindowBetweenLostReplies(t *testing.T) {
	d, items, _, i, ctx := interactiveCSV(t)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Store: store}
	start := time.Now().UTC().Add(time.Minute)
	d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, d.Start.ID, start.Add(batchBudget))
	now := start
	p := &CSVPipeline{Retry: CSVMeaningRetry{Attempts: 3}}
	meaning := CSVMeaningRetry{Attempts: 3, Deadline: start.Add(batchBudget)}
	rev := CSVRevision{Started: start, State: CSVPrepared, Attempts: 3, ConsecutiveFailures: 3}
	j := CSVTerms{Stage: "DISCOVERY", Started: start, Attempts: 3, ConsecutiveFailures: 3, Mirror: &csvCatalogMirror{Gap: 1, Stage: BatchRequest}}
	review := TableReviewJob{Effect: TableReviewEffect{Started: start, Sent: true, ConsecutiveFailures: 3}}
	var local time.Duration
	step := func(dec orchestration.Decision, due time.Time) {
		t.Helper()
		err := &BatchMandateError{dec}
		p.columnFailures(now, []error{err})
		meaning.pause(dec)
		rev.pause(now, dec)
		r, e := c.csvTermsFailure(ctx, i, "sum", d, j, err)
		if e != nil || r.State != "CSV_TERMS" || r.ConsecutiveFailures != 3 || rev.ConsecutiveFailures != 3 {
			t.Fatal(e, r.State, r.ConsecutiveFailures, rev.ConsecutiveFailures)
		}
		store.restart(t)
		j = *store.draft.Terms
		var reviewDue time.Time
		finishTablePause(func(next orchestration.Decision) (bool, error) {
			reviewDue = next.Due()
			return true, nil
		}, &review, dec, now)
		if review.Effect.ConsecutiveFailures != 3 || review.Effect.Looks != 0 {
			t.Fatal("receipt counters changed")
		}
		work := TableWork{Start: d.Start, Columns: []TableWorkItem{{State: TableWorkState{Started: start, Attempts: 4, ConsecutiveFailures: 3}}}}
		out := tableRetry(work, dec, now)[0]
		for name, got := range map[string]time.Time{"columns": p.Retry.Due, "meaning": meaning.Due, "proposal": rev.Due, "terms": j.Due, "review": reviewDue, "work": out.Due} {
			if !got.Equal(due) || got.Sub(now) < firstLook {
				t.Fatalf("%s: got %v want %v", name, got.Sub(now), due.Sub(now))
			}
		}
		if p.Retry.Attempts != 3 || meaning.Attempts != 3 || rev.Attempts != 3 || j.Attempts != 3 || out.State.Attempts != 3 || out.State.ConsecutiveFailures != 3 {
			t.Fatal("charged a wait")
		}
		now = due
	}
	clock := func() time.Time { return now }
	window := func(end time.Time) orchestration.Decision {
		err := orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "EQUIVALENT_ATTEMPTS", now, end)
		return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Assess, Clock: clock, Err: err})
	}
	for n := 1; n <= 4; n++ {
		end := now.Add(time.Minute)
		obs := orchestration.ObserveOwner(orchestration.GatewayResponse{}, context.DeadlineExceeded, now)
		lost := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Assess, Clock: clock, LookBackoff: lookPause(n), Err: context.DeadlineExceeded, Result: orchestration.Result{Observation: obs}})
		local += lost.Due().Sub(now)
		step(lost, lost.Due())
		step(window(end), end)
	}
	if local >= time.Minute || now.Sub(start) != 4*time.Minute {
		t.Fatal(local, now.Sub(start))
	}
	running := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Assess, Clock: clock, Result: orchestration.Result{Replay: true, AttemptState: "RUNNING", Observation: orchestration.OwnerObservation{Status: 503}}})
	step(running, maxTime(now.Add(firstLook), running.Due()))
	rev.pause(now, window(now.Add(time.Second)))
	if rev.Due.Sub(now) != firstLook {
		t.Fatal(rev.Due.Sub(now))
	}
	end := start.Add(batchBudget)
	rev.pause(now, window(end))
	meaning.pause(window(end))
	if rev.State != CSVPrepared || meaning.Stop != "" || rev.Due.Before(end) || meaning.Due.Before(end) {
		t.Fatal(rev.State, meaning.Stop)
	}
}
