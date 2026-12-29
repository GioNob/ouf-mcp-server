package analysis

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type dueReviewStore struct{ matrixReviewStore }

func (s *dueReviewStore) ClaimTableReviewEffect(_ context.Context, _ Scope, _, _ string, now time.Time) (TableReviewJob, error) {
	if now.Before(s.due) {
		return TableReviewJob{}, nil
	}
	return s.job, nil
}

func TestLateTableReviewAnswer(t *testing.T) { exerciseLateReview(t, false) }

func TestLateCSVTermsAnswer(t *testing.T) { exerciseLateReview(t, true) }

// Both journals submit the same collection. The first call loses its answer
// after four failures. Only the waits advance the simulated clock.
func exerciseLateReview(t *testing.T, terms bool) {
	t.Helper()
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, mode := range []string{"late", "lost", "deadline", "fault"} {
		t.Run(mode, func(t *testing.T) {
			d, items, snap, i, ctx := interactiveCSV(t)
			i.Scopes = append(i.Scopes, "ouf.semantic.proposal.read", "ouf.semantic.approval.request")
			d.Start.Authority = BatchAuthorityBinding(i)
			b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(b.decision)
			service := &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}
			id := uuid.NewString()
			rows := []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:column", ArtifactType: "PROPERTY"}, RevisionID: uuid.NewString(), Version: "1"}}
			answer := liveResponse(reviewPage(d.AnalysisID, id, "UNDER_REVIEW", "", time.Now().Add(time.Hour), rows, "", 0, 100, "", 0))
			var sends []orchestration.GatewayRequest
			var elapsed time.Duration
			reads, effects := 0, 0
			b.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if req.CapabilityID == "ouf.semantic.proposal.read" {
					reads++
					if mode == "fault" {
						return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
					}
					if mode == "late" && elapsed >= 10*time.Second {
						effects = 1
						return answer, nil
					}
					if terms {
						return liveResponse(reviewPage(d.AnalysisID, id, "COLLECTING", "", time.Time{}, rows, "", 0, 100, "", 0)), nil
					}
					return semanticProblem(404, "PROPOSAL_RECEIPT_NOT_FOUND"), nil
				}
				sends = append(sends, req)
				if len(sends) == 1 {
					return orchestration.GatewayResponse{}, context.DeadlineExceeded
				}
				effects++
				return answer, nil
			}
			now := time.Now()
			table := &dueReviewStore{}
			table.job = TableReviewJob{Draft: d, Fence: uuid.NewString(), Ordinal: -1,
				Effect: TableReviewEffect{Stage: "SUBMIT", BatchID: id, Started: now, ConsecutiveFailures: 4, Attempts: 4}}
			store := &liveStore{draft: d, items: items}
			store.draft.Terms = &CSVTerms{Stage: "SUBMIT", Started: now, Attempts: 4, ConsecutiveFailures: 4, Limit: 100,
				Pin: &d.Start.CSV.Pin, BatchID: id, Added: 1, Command: CSVCommand{CommandKey: uuid.NewString()}, Missing: rows}
			sum, _ := snap.Checksum()
			var due time.Time
			var attempts int
			var done, held bool
			step := func() {
				t.Helper()
				if terms {
					c := Coordinator{Store: store, Service: service, Manifest: snap}
					j := reloadTerms(t, *store.draft.Terms)
					r, err := c.csvTermsStep(ctx, i, sum, store.draft, items, j, nil)
					if err != nil {
						t.Fatal(err)
					}
					due, attempts, done, held = r.Due, r.Attempts, r.Terms.Stage == "REVIEW", r.State == "HELD"
					return
				}
				ready := !now.Before(table.due)
				raw, err := json.Marshal(table.job.Effect)
				table.job.Effect = TableReviewEffect{}
				if err != nil || json.Unmarshal(raw, &table.job.Effect) != nil {
					t.Fatal("restart", err)
				}
				table.job.Until = now.Add(time.Minute)
				w := BatchWorker{Store: table, Manifest: snap, Service: service, Now: func() time.Time { return now },
					Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}}}
				if ok, err := w.runTableReviewEffect(ctx, d.AnalysisID, i, table.job.Until); ok != ready || err != nil {
					t.Fatal(ok, err)
				}
				due, attempts, done, held = table.due, table.job.Effect.Attempts, table.job.Effect.Stage == "DONE", table.code != ""
			}
			step()
			if len(sends) != 1 || attempts != 5 || due.Sub(now) < 5*time.Second || due.Sub(now) > 7*time.Second {
				t.Fatal("first look", len(sends), attempts, due.Sub(now))
			}
			step()
			if reads != 0 || len(sends) != 1 {
				t.Fatal("early call")
			}
			for range 20 {
				wait := due.Sub(now)
				if terms {
					j := store.draft.Terms
					wait = time.Until(j.Due)
					j.Due = time.Time{}
					j.Effect.ResendAt = j.Effect.ResendAt.Add(-wait)
				} else {
					now = due
				}
				elapsed += wait
				if mode == "deadline" {
					table.job.Effect.Started = now.Add(-batchBudget)
					store.draft.Terms.Started = time.Now().Add(-batchBudget)
				}
				step()
				if mode == "deadline" {
					if held || reads != 1 || len(sends) != 1 {
						t.Fatal("lost late receipt", held, reads, len(sends))
					}
					return
				}
				if mode == "fault" {
					delay := due.Sub(now)
					if terms {
						delay = time.Until(due)
					}
					if len(sends) != 1 || reads != 1 || delay < 15*time.Minute-time.Second || delay > 18*time.Minute+time.Second {
						t.Fatal("fault lost its backoff", len(sends), reads, delay)
					}
					return
				}
				if attempts != 5 || held {
					t.Fatal("receipt spent an attempt or stopped", attempts, held)
				}
				if done {
					if mode != "late" || elapsed > 17*time.Second || reads != 2 || effects != 1 || len(sends) != 1 {
						t.Fatal(elapsed, reads, effects, len(sends))
					}
					return
				}
				if due.IsZero() || !terms && !due.After(now) {
					step()
					if mode != "lost" || !done || elapsed < 15*time.Minute-time.Second || elapsed > 18*time.Minute+time.Second ||
						reads > 14 || effects != 1 || len(sends) != 2 || sends[0].IdempotencyKey != sends[1].IdempotencyKey ||
						sends[0].RequestHash != sends[1].RequestHash || sends[0].AttemptID == sends[1].AttemptID {
						t.Fatal("resend", elapsed, reads, effects, len(sends))
					}
					return
				}
			}
			t.Fatal("too many reads", reads)
		})
	}
}
