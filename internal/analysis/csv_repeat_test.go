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
				if r := step(); r.BlockCode != "RETRY_BUDGET_EXHAUSTED" || len(g.requestsSeen) != lost+1 {
					t.Fatal("deadline", r.BlockCode)
				}
			}
		})
	}
}

func TestLateCSVAdmissions(t *testing.T) {
	for _, tool := range []string{csvOpen, TableAssess} {
		t.Run(tool, func(t *testing.T) {
			for _, lost := range []int{1, 100} {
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
				step := func() (orchestration.Result, error) {
					service := &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}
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
				if _, err := step(); err == nil || len(b.calls) != lost+1 {
					t.Fatal("deadline", err)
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
			if d.Look() || d.Action() != orchestration.Stop {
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
