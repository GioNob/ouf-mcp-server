package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVAdoptionInterruptedBeforeAdmission(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "false")
	d, _, snap, i, ctx := interactiveCSV(t)
	sum, _ := snap.Checksum()
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), BindingHash: Digest("fit"), ExpiresAt: time.Now().Add(-time.Minute)}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
	// BeginTableAdoption was durable, but Reserve was never reached. The
	// same command now reopens the pending binding after the lease.
	_, decision, err := w.ResolveTableAdoption(ctx, i, sum, d, 0, candidate, uuid.NewString(), true)
	if !decision.HoldBinding() || !decision.Uncertain() || !errors.Is(err, orchestration.ErrReceiptRequired) || len(b.calls) != 0 {
		t.Fatalf("unprotected claim: %v %v %v calls=%d", decision.State(), decision.Action(), err, len(b.calls))
	}
}

func TestCSVLiveAdoptChainEnds(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	sum, _ := snap.Checksum()
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: semanticProblem(429, "RATE_LIMITED")}
	d.Start.Epoch = decisionEpoch(b.decision)
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	a := liveAssessment("urn:root", "urn:property", nil)
	items[0].Disposition.Preferred = &TableCandidate{TableAssessment: a, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
	j := CSVTerms{Stage: "ADOPT", Pin: &d.Start.CSV.Pin, Command: CSVCommand{CommandKey: uuid.NewString()}, Missing: []CSVTermUse{{CSVTerm: a.Terms[1]}}}
	for n := 1; n <= 2; n++ {
		err := j.semantic(ctx, w, i, sum, d, items)
		if mandateDecision(err).Action() != orchestration.Wait || len(b.calls) != n || j.Effect.Sent {
			t.Fatal("expected 429", err, len(b.calls))
		}
		row := b.Attempt(uuid.MustParse(b.calls[n-1].AttemptID))
		row.Observation.Due = time.Now().Add(-time.Second)
		j = reloadTerms(t, j)
	}
	items[0].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Minute)
	err := j.semantic(ctx, w, i, sum, d, items)
	if err != nil || !j.RenewProof || j.Stage != "ADOPT" || j.Effect.CommandKey != "" || len(b.calls) != 2 {
		t.Fatal("empty tail should allow fresh assessment", err, len(b.calls))
	}
	j.transitionTerms(reconcileTerms)
	if j.Stage != "PIN" || j.Pending != "" || j.RenewProof {
		t.Fatal("still pending", j.Pending)
	}
}

func TestCSVLiveReceiptOutcomes(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, "ouf.semantic.proposal.read")
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	for _, stage := range []string{"ADOPT", "VALIDATE", "ADD", "REMOVE", "SUBMIT", "RESUBMIT"} {
		for _, tc := range []struct {
			code             string
			status           int
			confirmed, retry bool
			retryAfter       string
		}{
			{"PROPOSAL_RECEIPT_NOT_FOUND", 404, false, true, ""},
			{"PROPOSAL_RECEIPT_NOT_FOUND", 404, true, false, ""},
			{"PROPOSAL_RECEIPT_NOT_FOUND", 503, false, false, ""},
			{"PROPOSAL_RECEIPT_NOT_FOUND", 404, false, false, "90"},
			{"NOT_FOUND", 404, false, false, ""},
			{"GATEWAY_TIMEOUT", 504, false, false, ""},
		} {
			t.Run(fmt.Sprintf("%s/%s-%d-confirmed=%t-delay=%s", stage, tc.code, tc.status, tc.confirmed, tc.retryAfter), func(t *testing.T) {
				b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: semanticProblem(tc.status, tc.code)}
				b.reply.RetryAfter = tc.retryAfter
				d.Start.Epoch = decisionEpoch(b.decision)
				w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
				key := uuid.NewString()
				j := CSVTerms{Stage: stage, BatchID: uuid.NewString(), ExpiredID: uuid.NewString(), Command: CSVCommand{CommandKey: uuid.NewString()}, Effect: TableReviewEffect{CommandKey: key, Sent: true, RevisionID: uuid.NewString()}, Confirmed: tc.confirmed, Slot: 3}
				err := j.semantic(ctx, w, i, sum, d, items)
				j = reloadTerms(t, j)
				if len(b.calls) != 1 || b.calls[0].CapabilityID != "ouf.semantic.proposal.read" || j.Effect.CommandKey != key || j.Stage != stage {
					t.Fatal("unbound reconciliation", err)
				}
				if tc.retryAfter != "" && (mandateDecision(err).Action() != orchestration.Wait || time.Until(mandateDecision(err).Due()) < 85*time.Second) {
					t.Fatal("lost Retry-After on negative receipt")
				}
				if tc.code == "NOT_FOUND" && !errors.Is(err, orchestration.ErrCapabilityInactive) {
					t.Fatal("generic 404 changed meaning", err)
				}
				if tc.retry {
					if err != nil || j.Effect.Sent || j.Slot != 4 || j.transitionTerms(resumeTerms) != querySemantic {
						t.Fatal("missing admission", err)
					}
				} else if err == nil || !j.Effect.Sent || j.Slot != 3 || j.transitionTerms(resumeTerms) != reconcileTerm {
					t.Fatal("ambiguous receipt permitted dispatch", err)
				}
			})
		}
	}
}

func TestCSVLiveTimeoutWithoutEffect(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, stage := range []string{"SUBMIT", "RESUBMIT"} {
		t.Run(stage, func(t *testing.T) {
			d, items, snap, i, ctx := interactiveCSV(t)
			i.Scopes = append(i.Scopes, "ouf.semantic.proposal.read", "ouf.semantic.approval.request")
			d.Start.Authority = BatchAuthorityBinding(i)
			sum, _ := snap.Checksum()
			b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(b.decision)
			w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			id := uuid.NewString()
			rows := []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:column", ArtifactType: "PROPERTY"}, RevisionID: uuid.NewString(), Version: "1"}}
			j := CSVTerms{Stage: stage, Limit: 100, Pin: &d.Start.CSV.Pin, BatchID: id, Added: 1, Command: CSVCommand{CommandKey: uuid.NewString()}, Missing: rows}
			page := reviewPage(d.AnalysisID, id, "COLLECTING", "", time.Time{}, rows, "", 0, 100, "", 0)
			if stage == "RESUBMIT" {
				page = reviewPage(d.AnalysisID, id, "EXPIRED", "", time.Now().Add(-time.Minute), rows, "", 0, 100, "", 0)
				j.BatchID, j.ExpiredID, j.ExpiredVersion, j.Expired, j.ReviewIDs = "", id, page["version"].(string), rows, []string{rows[0].RevisionID}
			}
			b.reply = semanticProblem(504, "GATEWAY_TIMEOUT")
			if err := j.semantic(ctx, w, i, sum, d, items); mandateDecision(err).Action() != orchestration.Wait || !j.Effect.Sent {
				t.Fatal("expected uncertain timeout", err)
			}
			j = reloadTerms(t, j)
			b.reply = liveResponse(page)
			// A stale read cannot contradict an already committed admission.
			committed := reloadTerms(t, j)
			committed.Confirmed = true
			if err := committed.observeBatch(d, b.reply.Body); !errors.Is(err, errTermsChanged) || committed.transitionTerms(resumeTerms) != reconcileTerm || committed.Slot != 0 {
				t.Fatal("replayed committed command on negative read", err)
			}
			if stage == "RESUBMIT" {
				unavailable := slices.Clone(rows)
				unavailable[0].Outcome = "NOT_READY"
				empty := reviewPage(d.AnalysisID, id, "EXPIRED", "", time.Now().Add(-time.Minute), unavailable, "", 0, 100, "", 0)
				if err := committed.observeBatch(d, liveResponse(empty).Body); !errors.Is(err, errTermsChanged) || committed.transitionTerms(resumeTerms) != reconcileTerm || committed.Slot != 0 {
					t.Fatal("abandoned a confirmed successor on a lagging empty read", err)
				}
			}
			if err := j.semantic(ctx, w, i, sum, d, items); err != nil || j.Effect.Sent || j.Stage != stage || j.Slot != 1 {
				t.Fatal("no progress after owner read", err, j.Stage, j.Effect.Sent)
			}
			j = reloadTerms(t, j)
			if stage == "RESUBMIT" {
				id = uuid.NewString()
			}
			// A fully used transport namespace needs a durable renewal.
			// The owner identity still cannot change across that boundary.
			if stage == "RESUBMIT" {
				j.Slot = MaxRetryAttempts
				if err := j.semantic(ctx, w, i, sum, d, items); !errors.Is(err, ErrConflict) || len(b.calls) != 2 {
					t.Fatal("sent beyond admission cap", err)
				}
				j.Recoveries = []CSVTermRecovery{{DecisionRef: uuid.NewString(), PriorAttempts: MaxRetryAttempts, Limit: MaxRetryAttempts}}
			}
			b.reply = liveResponse(reviewPage(d.AnalysisID, id, "UNDER_REVIEW", "", time.Now().Add(time.Hour), rows, "", 0, 100, "", 0))
			if err := j.semantic(ctx, w, i, sum, d, items); err != nil || len(b.calls) != 3 {
				t.Fatal("retry", err, len(b.calls))
			}
			a, z := b.calls[0], b.calls[2]
			if a.AttemptID == z.AttemptID || a.IdempotencyKey != z.IdempotencyKey || a.RequestHash != z.RequestHash || !bytes.Equal(a.Arguments, z.Arguments) || b.calls[1].CapabilityID != "ouf.semantic.proposal.read" {
				t.Fatal("changed command or skipped reconciliation")
			}
		})
	}
}

func TestCSVLiveSuccessorEligibleMembers(t *testing.T) {
	d, _, _ := csvFixture(t)
	parent, child := uuid.NewString(), uuid.NewString()
	j := CSVTerms{Stage: "REVIEW", BatchNumber: 1, BatchID: parent, Limit: 100}
	for _, name := range []string{"urn:ready", "urn:unavailable"} {
		j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: name, ArtifactType: "PROPERTY"}, RevisionID: uuid.NewString(), Version: "1", Ordinal: len(j.Missing)})
	}
	rows := append([]CSVTermUse(nil), j.Missing...)
	rows[1].Outcome = "NOT_READY"
	page := reviewPage(d.AnalysisID, parent, "EXPIRED", "", time.Now().Add(-time.Hour), rows, "", 0, 100, "", 0, child)
	if err := j.observeBatch(d, liveResponse(page).Body); err != nil || j.BatchID != child || len(j.ReviewIDs) != 1 {
		t.Fatal("parent", err)
	}
	j = reloadTerms(t, j)
	page = reviewPage(d.AnalysisID, child, "DECIDED", uuid.NewString(), time.Now(), rows[:1], "", 0, 100, "", 0)
	if err := j.observeBatch(d, liveResponse(page).Body); err != nil || j.Stage != "CHANGE" || !j.Missing[0].Approved || j.Missing[1].Approved || j.Index != 1 || len(j.History[parent].Items) != 2 || len(j.History[child].Items) != 1 {
		t.Fatal("wrong successor membership", err)
	}
}

// Vary readiness across consecutive reads. Once the owner links the cards,
// only its frozen snapshot can identify the revisions actually transferred.
func TestCSVLiveRenewalReadiness(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, size := range []int{2, 12} {
		for excluded := range size {
			for _, loss := range []string{"direct", "before", "after", "concurrent", "empty-then-linked", "swap", "between-pages"} {
				if loss == "between-pages" && size <= 10 {
					continue
				}
				t.Run(fmt.Sprintf("%d/%d/%s", size, excluded, loss), func(t *testing.T) {
					d, items, snap, i, ctx := interactiveCSV(t)
					i.Scopes = append(i.Scopes, "ouf.semantic.proposal.read", "ouf.semantic.approval.request")
					d.Start.Authority = BatchAuthorityBinding(i)
					sum, _ := snap.Checksum()
					b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
					d.Start.Epoch = decisionEpoch(b.decision)
					w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
					parent, child := uuid.NewString(), uuid.NewString()
					end := time.Now().UTC().Add(-time.Hour)
					rows := make([]CSVTermUse, size)
					for n := range rows {
						rows[n] = CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:p%d", n), ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: n, RevisionID: uuid.NewString(), Version: "1", Outcome: "EXPIRED"}
					}
					page := func(terms []CSVTermUse, offset int, link ...string) csvObject {
						return reviewPage(d.AnalysisID, parent, "EXPIRED", "", end, terms, "", offset, 100, "", 0, link...)
					}
					version := page(rows, 0)["version"].(string)
					j := CSVTerms{Stage: "CONTEXT", Limit: 100, Pin: &d.Start.CSV.Pin, Command: CSVCommand{CommandKey: uuid.NewString()},
						ExpiredID: parent, ExpiredVersion: version, Expired: rows, Missing: slices.Clone(rows),
						History: map[string]CSVTermBatch{parent: {State: "EXPIRED", Version: version, Items: rows}}}
					for n := range j.Missing {
						j.Missing[n].Outcome, j.Missing[n].RevisionID = "", ""
					}
					frozen := slices.Clone(rows)
					frozen[excluded].Outcome = "NOT_READY"
					ready := slices.Delete(slices.Clone(rows), excluded, excluded+1)
					set := uuid.NewString()
					var sends, parents, children, preflight int
					changed := slices.Clone(rows)
					changed[(excluded+1)%size].Outcome = "NOT_READY"
					linked := loss == "concurrent"
					b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						args := previewObject(r.Arguments)
						if args["batchAction"] == "RESUBMIT" {
							if linked || args["reviewBatchId"] != parent {
								t.Fatal("duplicate or unrelated effect")
							}
							sends++
							if loss == "before" && sends == 1 {
								return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
							}
							linked = true
							if loss == "empty-then-linked" {
								return semanticProblem(409, "SEM_REVIEW_BATCH_EMPTY"), nil
							}
							if loss == "after" {
								return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
							}
							return liveResponse(reviewPage(d.AnalysisID, child, "UNDER_REVIEW", "", time.Now().Add(time.Hour), ready, "", 0, 100, "", 0)), nil
						}
						var read struct{ ItemsOffset int }
						if json.Unmarshal(r.Arguments, &read) != nil {
							t.Fatal("invalid page request")
						}
						offset := read.ItemsOffset
						switch args["reviewBatchId"] {
						case parent:
							if !linked {
								preflight++
								// Before the freeze a different revision may be
								// unavailable at each boundary, even with equal totals.
								if loss == "swap" || loss == "before" && sends == 0 || loss == "between-pages" && preflight > 1 {
									return liveResponse(page(changed, offset)), nil
								}
								return liveResponse(page(rows, offset)), nil
							}
							if offset != parents*10 {
								t.Fatal("skipped frozen page", offset)
							}
							parents++
							return liveResponse(page(frozen, offset, child)), nil
						case child:
							if parents != (size+9)/10 || offset != children*10 {
								t.Fatal("unverified predecessor or skipped child page")
							}
							children++
							return liveResponse(reviewPage(d.AnalysisID, child, "DECIDED", set, end, ready, "", offset, 100, "", 0)), nil
						}
						t.Fatal("unexpected request")
						return orchestration.GatewayResponse{}, ErrConflict
					}
					for step := 0; step < 16 && j.Stage != "CHANGE"; step++ {
						err := j.semantic(ctx, w, i, sum, d, items)
						if err != nil && mandateDecision(err).Action() != orchestration.Wait {
							t.Fatal(step, j.Stage, err)
						}
						j = reloadTerms(t, j)
					}
					if loss == "between-pages" && preflight != 4 {
						t.Fatal("mixed versions of the parent", preflight)
					}
					if j.Stage != "CHANGE" || j.Index != excluded || j.ExpiredID != "" || j.Missing[excluded].Outcome != "NOT_READY" || j.Missing[excluded].Approved || len(j.History[parent].Items) != size || j.History[parent].Items[excluded].Outcome != "NOT_READY" || !sameMembers(ready, j.History[child].Items) {
						t.Fatal("wrong transfer", j.Stage, j.Index, parents, children)
					}
					next := CSVTerms{Stage: "PIN"}
					if j.transitionTerms(changeColumn) != recollect || next.inherit(j) != nil || len(next.PreviousApprovals) != size-1 || len(next.Retained)+len(next.Expired) != 0 {
						t.Fatal("excluded revision cannot be changed")
					}
					j.Command.ExpectedRevision = d.Revision
					checkRenewalChoice(t, d, j, size, excluded)
				})
			}
		}
	}
}

func checkRenewalChoice(t *testing.T, d TableDraft, j CSVTerms, size, ordinal int) {
	t.Helper()
	choice := TableCandidate{TermRef: "urn:other", TableAssessment: TableAssessment{AssessRef: uuid.NewString(), Verdict: "FIT", ExpiresAt: time.Now().Add(time.Hour)}}
	columns := make([]TableReviewItem, size)
	columns[ordinal].Ordinal = ordinal
	columns[ordinal].Search.Assessments = []TableCandidate{choice}
	columns[ordinal].Disposition.Alternatives = []TableCandidate{choice}
	d.Terms = &j
	view := d.CSVCorrection(columns, nil)
	if len(view.Items) != 1 || view.Items[0].Ordinal != ordinal || view.Terms == nil || view.Terms.Search == nil {
		t.Fatal("wrong correction target")
	}
	if got, ok := view.Terms.SelectFIT(*view.Terms.Search, view.Terms.Index, choice.AssessRef, time.Now()); !ok || got.Preferred.TermRef != choice.TermRef {
		t.Fatal("unexecutable alternative")
	}
}

// Move the last transferable member across every position, including the
// second page. Zero can first appear after the command, between receipt
// pages, or after a previous negative read permitted another admission.
func TestCSVLiveEmptyRenewal(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, size := range []int{2, 12} {
		for last := range size {
			for _, boundary := range []string{"command", "between-pages", "retry", "recovered"} {
				if boundary == "between-pages" && size <= 10 {
					continue
				}
				for _, lost := range []bool{false, true} {
					t.Run(fmt.Sprintf("%d/%d/%s/lost=%t", size, last, boundary, lost), func(t *testing.T) {
						runEmptyRenewal(t, size, last, boundary, lost)
					})
				}
			}
		}
	}
}

func runEmptyRenewal(t *testing.T, size, last int, boundary string, lost bool) {
	t.Helper()
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, "ouf.semantic.proposal.read", "ouf.semantic.approval.request")
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	parent := uuid.NewString()
	var tail []CSVTermUse
	var collecting string
	if boundary == "retry" {
		collecting = uuid.NewString()
		tail = []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:tail", ArtifactType: "PROPERTY"}, RevisionID: uuid.NewString(), Version: "1", Ordinal: size}}
	}
	end := time.Now().UTC().Add(-time.Hour)
	rows := make([]CSVTermUse, size)
	for n := range rows {
		rows[n] = CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:p%d", n), ArtifactType: "PROPERTY", Role: "COLUMN"}, Ordinal: (n + last) % size, RevisionID: uuid.NewString(), Version: "1", Outcome: "EXPIRED"}
	}
	page := func(terms []CSVTermUse, offset int) csvObject {
		return reviewPage(d.AnalysisID, parent, "EXPIRED", "", end, terms, "", offset, 100, collecting, len(tail))
	}
	empty := slices.Clone(rows)
	for n := range empty {
		empty[n].Outcome = "NOT_READY"
	}
	prior := rows
	if boundary == "recovered" {
		prior = empty
	}
	version := page(prior, 0)["version"].(string)
	j := CSVTerms{Stage: "CONTEXT", Limit: 100, Pin: &d.Start.CSV.Pin, Started: time.Now().UTC(), Command: CSVCommand{CommandKey: uuid.NewString(), ExpectedRevision: d.Revision},
		ExpiredID: parent, ExpiredVersion: version, Expired: prior, Missing: slices.Concat(tail, rows), Added: len(tail), BatchID: collecting,
		History: map[string]CSVTermBatch{parent: {State: "EXPIRED", Version: version, Items: prior}}}
	for n := len(tail); n < len(j.Missing); n++ {
		j.Missing[n].Outcome, j.Missing[n].RevisionID = "", ""
	}
	ready := slices.Clone(empty)
	ready[last].Outcome = "EXPIRED"
	// If zero was already proven before dispatch, the fresh plan can
	// recollect directly. No RESUBMIT admission needs reconciliation.
	if boundary == "command" {
		early := reloadTerms(t, j)
		for off := 0; off < size; off += 10 {
			if err := early.observeBatch(d, liveResponse(page(empty, off)).Body); err != nil {
				t.Fatal("empty preflight", err)
			}
			early = reloadTerms(t, early)
		}
		if early.Stage != "CONTEXT" || early.ExpiredID != "" || early.Effect.Sent {
			t.Fatal("dispatched an empty preflight")
		}
		if err := early.observeBatch(d, liveResponse(page(empty, 0)).Body); err != nil || early.Stage != "ADOPT" || early.transitionTerms(resumeTerms) != querySemantic {
			t.Fatal("cannot recollect after empty preflight", err)
		}
	}
	store.draft.Terms = &j
	step := func(response orchestration.GatewayResponse, offset int) {
		t.Helper()
		b.reply = response
		before := len(b.calls)
		store.draft.Terms.Due = time.Time{} // advance past the simulated wait
		if boundary == "retry" && offset < 0 && response.Status == 409 {
			// Crash after admission, before saving the decision. Reopening
			// must recover the typed conflict without a second dispatch.
			store.interrupt = true
			_, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
			if !errors.Is(err, errLiveCrash) || len(b.calls) != before+1 {
				t.Fatal("missed interrupted checkpoint", err)
			}
			store.interrupt = false
			store.restart(t)
		}
		r, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
		if err != nil || len(b.calls) != before+1 || r.Terms == nil || r.Terms.Serial != j.Serial+1 {
			t.Fatal("no durable continuation", j.Stage, err, r.Reasons)
		}
		var args struct {
			ReviewBatchID, BatchAction string
			ItemsOffset                int
		}
		req := b.calls[before]
		if json.Unmarshal(req.Arguments, &args) != nil || args.ReviewBatchID != parent ||
			offset < 0 && args.BatchAction != "RESUBMIT" || offset >= 0 && (req.CapabilityID != "ouf.semantic.proposal.read" || args.ItemsOffset != offset) {
			t.Fatal("unexpected dispatch", args, offset)
		}
		store.restart(t)
		j = *store.draft.Terms
	}
	if boundary == "recovered" && size > 10 {
		step(liveResponse(page(empty, 0)), 0)
		step(liveResponse(page(ready, 10)), 10)
	}
	for off := 0; off < size; off += 10 {
		step(liveResponse(page(ready, off)), off)
	}
	if j.Stage != "RESUBMIT" || j.Effect.Sent {
		t.Fatal("missing preflight", j.Stage)
	}
	timeout := semanticProblem(504, "GATEWAY_TIMEOUT")
	if boundary == "retry" {
		step(timeout, -1)
		for off := 0; off < size; off += 10 {
			step(liveResponse(page(ready, off)), off)
		}
		if j.Slot != 1 || j.Effect.Sent {
			t.Fatal("negative receipt did not release a slot")
		}
	}
	reply := semanticProblem(409, "SEM_REVIEW_BATCH_EMPTY")
	if lost {
		reply = timeout
	}
	step(reply, -1)
	key := j.Effect.CommandKey
	checkPending := func() {
		t.Helper()
		if key == "" || j.Effect.CommandKey != key || j.Confirmed || j.transitionTerms(resumeTerms) != reconcileTerm || j.History[parent].Version != page(ready, 0)["version"] {
			t.Fatal("resolved without full evidence", j.Stage, j.Offset)
		}
	}
	checkPending()
	if boundary == "recovered" {
		step(timeout, 0)
		checkPending()
	}
	if boundary == "between-pages" {
		step(liveResponse(page(ready, 0)), 0)
		checkPending()
		step(liveResponse(page(empty, 10)), 10)
		checkPending()
	}
	for off := 0; off < size; off += 10 {
		step(liveResponse(page(empty, off)), off)
		if off+10 < size {
			checkPending()
		}
	}
	h := j.History[parent]
	if j.Stage != "CHANGE" || j.Reason != "CSV_TERMS_EXPIRED" || j.Index != rows[0].Ordinal || j.Effect.CommandKey != "" || j.Effect.Sent || j.Slot != 0 ||
		h.Successor != "" || h.Version != page(empty, 0)["version"] || !sameMembers(rows, h.Items) {
		t.Fatal("empty renewal did not reopen the draft", j.Stage, j.Reason, j.Index)
	}
	for n, term := range j.Missing[len(tail):] {
		if term.Approved || term.Outcome != "NOT_READY" || term.ValidationRun != "" || h.Items[n].Outcome != "NOT_READY" {
			t.Fatal("stale member", n)
		}
	}
	next := CSVTerms{Stage: "PIN"}
	if j.transitionTerms(changeColumn) != recollect || next.inherit(j) != nil || !sameMembers(next.Retained, tail) || next.BatchID != collecting ||
		len(next.PreviousApprovals)+len(next.Expired) != 0 || next.ExpiredID != "" {
		t.Fatal("unavailable members carried into correction")
	}
	checkRenewalChoice(t, d, j, len(j.Missing), rows[0].Ordinal)
}

func TestCSVLiveRefusedCorrectionStale(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	_, _, reading := csvFixture(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	first, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.State, first.OwnerVersion, first.Feedback = "CHANGES_REQUESTED", 3, []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "Controlla la chiave."}}
	reading.Answer = "Chiave verificata"
	refused, err := BuildCSV(d, items, reading, &first)
	if err != nil || refused.Correction == nil {
		t.Fatal("missing correction", err)
	}
	refused.Reading, refused.Attempts, refused.CommandKey = &reading, 7, uuid.NewString()
	refused.refuse(TableAssessBindingStale)
	stillActive, err := BuildCSV(d, items, reading, &refused)
	if err != nil || stillActive.Correction == nil || previewObject(stillActive.Basis)["plan"].(csvObject)["change"] == nil {
		t.Fatal("lost active THS request", err)
	}
	store := &liveStore{draft: d, items: items, rev: &refused}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	p := d.Start.CSV.Pin
	p.Version++
	b.reply = liveResponse(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": 4, "lockVersion": 4, "revision": first.Revision, "basisHash": first.BasisHash, "state": "STALE", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")})
	if _, err = c.termsPracticeVersion(ctx, i, sum, d, p, &refused); err != nil {
		t.Fatal(err)
	}
	store.restart(t)
	next, err := BuildCSV(store.draft, store.items, *store.rev.Reading, store.rev)
	if err != nil || next.Revision != refused.Revision || next.OwnerVersion != 4 || store.rev.Attempts != 7 || store.rev.Correction == nil || next.Correction != nil || previewObject(next.Basis)["plan"].(csvObject)["change"] != nil {
		t.Fatal("stale THS correction", err, next.Revision, next.OwnerVersion)
	}
}

// Generate both exhaustion boundaries at every automatic checkpoint. No
// owner dispatch is permitted between exhaustion and explicit confirmation.
func TestCSVLiveFiniteCheckpoints(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	_, _, reading := csvFixture(t)
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	for _, stage := range []string{"PIN", "ASSESS", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "REMOVE", "SUBMIT", "RESUBMIT", "REVIEW", "READY"} {
		for _, limit := range []string{"attempts", "deadline"} {
			cmd := CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: d.Revision, Reading: reading}
			j := newCSVTerms(cmd, d.Start.CSV.Pin, time.Now().UTC(), MaxRetryAttempts)
			if limit == "deadline" {
				j.Attempts = 1
				j.Started = j.Started.Add(-batchBudget)
			}
			j.Stage, j.Serial, j.Due = stage, 1, time.Now().Add(time.Minute)
			j.Effect = TableReviewEffect{Sent: true, CommandKey: uuid.NewString()}
			store := &liveStore{draft: d, items: items}
			store.draft.Terms = j
			c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			held, err := c.CSVStep(ctx, i, store.draft.Start, nil)
			if err != nil || held.State != "HELD" || held.Terms.RecoveryKey() == "" || len(b.calls) != 0 {
				t.Fatal(stage, limit, "no executable recovery", err, held.State)
			}
			store.restart(t)
			cmd.CommandKey = held.Terms.RecoveryKey()
			resumed, err := c.CSVStep(ctx, i, store.draft.Start, &cmd)
			if err != nil || resumed.Terms == nil || resumed.Terms.Stage != "PIN" || resumed.Terms.Effect.CommandKey != j.Effect.CommandKey || !resumed.Terms.Effect.Sent || resumed.Attempts != j.Attempts || len(resumed.Recoveries) != 1 || len(b.calls) != 0 {
				t.Fatal(stage, limit, "lost checkpoint", err)
			}
		}
	}
}

// A read limit in READY keeps the proofs. The next step still proves mandate,
// epoch, pin and practice version before it prepares a proposal.
func TestCSVLiveReadyResume(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, change := range []string{"", "limit", "catalog", "practice", "expired", "older", "mandate", "epoch", "correction", "draft after correction"} {
		t.Run("resume "+change, func(t *testing.T) {
			d, items, snap, i, ctx := interactiveCSV(t)
			_, _, reading := csvFixture(t)
			i.Scopes = append(i.Scopes, csvRead, csvReview, "ouf.semantic.consultation.read")
			d.Start.Authority = BatchAuthorityBinding(i)
			d.Start.CSV.Pin.AccessPolicyRef = testPolicy
			b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			if change == "correction" || change == "draft after correction" {
				b.decision.BundleVersion = 1
			}
			d.Start.Epoch = decisionEpoch(b.decision)
			mandates, view := 0, d.Start.Mandate.BoundView()
			cmd := CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: d.Revision, Reading: reading}
			pin, version := d.Start.CSV.Pin, d.Start.CSV.PracticeVersion
			class := PublishedMatch{SemanticID: d.RowClass.ClassRef, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: pin.Catalog.PublicationSetID}
			d.RowClass.Candidates = []TableClassCandidate{{ClassRef: class.SemanticID, Definition: json.RawMessage(`{"text":"Un oggetto di prova."}`), Publication: &class, Published: publicationJSON(class)}}
			for n := range items {
				if p := items[n].Disposition.Publication; p != nil {
					proof := liveAssessment(d.RowClass.ClassRef, p.SemanticID, map[string]PublishedMatch{p.SemanticID: *p, class.SemanticID: class})
					items[n].Disposition.Preferred = &TableCandidate{TableAssessment: proof, TermRef: p.SemanticID, SubjectRef: d.RowClass.ClassRef, Path: []string{p.SemanticID}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
					fixtureMeaning(&items[n])
				} else {
					items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Nota tecnica"}
				}
			}
			var first *CSVRevision
			if change == "correction" || change == "draft after correction" {
				r1, err := BuildCSV(d, items, reading, nil)
				if err != nil {
					t.Fatal(err)
				}
				r1.State, r1.OwnerVersion = "CHANGES_REQUESTED", 3
				r1.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "Verifica la chiave."}}
				first, version = &r1, r1.OwnerVersion
				d.Revision, cmd.ExpectedRevision = 81, 81
				cmd.Reading.Answer = "Ho ricontrollato la chiave."
			}
			j := newCSVTerms(cmd, pin, time.Now().UTC(), 1)
			j.Stage, j.Serial, j.Due, j.OwnerVersion, j.Pin = "READY", 1, time.Now().Add(time.Minute), version, &pin
			j.Required = []string{d.RowClass.ClassRef}
			for _, item := range items {
				if j.NeedsTerm(item) {
					j.Required = append(j.Required, item.Disposition.Publication.SemanticID)
				}
			}
			slices.Sort(j.Required)
			store := &liveStore{draft: d, items: items, rev: first}
			store.draft.Terms = j
			b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				switch {
				case r.RowOperation == orchestration.RowPin && change == "limit":
					return semanticProblem(429, "RATE_LIMITED"), nil
				case r.RowOperation == orchestration.RowPin:
					return liveResponse(pin), nil
				case r.CapabilityID == csvRead && first != nil && change != "draft after correction":
					return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": version, "lockVersion": version, "revision": first.Revision, "basisHash": first.BasisHash, "state": first.State, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
				case r.CapabilityID == csvRead:
					return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": version, "lockVersion": 1, "revision": 0, "state": "DRAFT", "next": practiceDone("ROW_DRAFT_OPEN", "Pratica aperta. Avvia la verifica della tabella.")}), nil
				}
				return semanticProblem(503, "SERVICE_UNAVAILABLE"), nil
			}
			c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			step := func() (CSVRevision, error) {
				return c.CSVAdvance(WithBatchMandateGateway(ctx, tableReviewMandateCheck{view: view, onRead: func() { mandates++ }}), i, store.draft.Start)
			}
			// Status reads before the due time cost no attempt and no call.
			for range 3 {
				if r, err := step(); err != nil || r.Terms.Stage != "READY" || len(b.calls) != 0 || store.draft.Terms.Attempts != 1 || store.draft.Terms.Serial != 1 {
					t.Fatal("wait not kept", err, r.Terms.Stage, len(b.calls))
				}
			}
			store.draft.Terms.Due = time.Now().Add(-time.Second)
			switch change {
			case "catalog":
				pin.Version++
				pin.Catalog.PublicationSetID, pin.Catalog.Hash = uuid.NewString(), "sha256:"+Digest("new")
			case "practice":
				version++
			case "expired", "older":
				// A proof that expires during the journal keeps its value. One
				// that had expired before the journal started never had any.
				for n := range items {
					if c := items[n].Disposition.Preferred; c != nil {
						c.ExpiresAt = store.draft.Terms.Started.Add(map[string]time.Duration{"expired": time.Nanosecond, "older": -time.Second}[change])
					}
				}
			case "mandate":
				view.State = "REVOKED"
			case "epoch":
				b.decision.DecisionRef, b.decision.BundleVersion = "other", 9
			}
			mandates = 0
			if first != nil {
				store.restart(t)
				copyManifest := *snap
				copyManifest.Capabilities = slices.Clone(snap.Capabilities)
				for n, cap := range copyManifest.Capabilities {
					if cap.ToolName == previewTool(d.Start.Profile.UnitRef) {
						copyManifest.Capabilities[n].PublicationState = "REVOKED"
					}
				}
				c.Manifest = &copyManifest
				if _, err := step(); SafeError(err) != ErrPreviewBinding.Error() || len(b.calls) != 0 {
					t.Fatal("local preview gate", err, len(b.calls))
				}
				c.Manifest = snap
			}
			if change == "draft after correction" {
				version = 1
				r, err := step()
				if err != nil || r.Revision != 81 || r.RevisionScope() != "TABLE_DRAFT" || !r.Due.After(time.Now()) || store.rev.Revision != 1 || store.draft.Terms.Attempts != 2 {
					t.Fatalf("draft after correction: err=%v revision=%d due=%v attempts=%d", err, r.Revision, r.Due, r.Attempts)
				}
				store.restart(t)
				if store.draft.Terms.Stage != "READY" || store.draft.Terms.Command.CommandKey != cmd.CommandKey {
					t.Fatal("lost proof or command while waiting for R1")
				}
				store.draft.Terms.Due = time.Now().Add(-time.Second)
				change, version = "correction", first.OwnerVersion
			}
			_, err := step()
			saved := store.draft.Terms
			switch change {
			case "correction":
				if err != nil || store.rev.Revision != 2 || store.rev.Correction == nil || store.rev.Due.IsZero() {
					t.Fatal("correction after wait", err, store.rev.Revision, store.rev.State)
				}
				return
			case "", "expired":
				if err != nil || store.rev == nil || saved != nil || mandates == 0 || len(b.calls) < 2 || b.calls[0].RowOperation != orchestration.RowPin || b.calls[1].CapabilityID != csvRead {
					t.Fatal("not prepared from fresh checks", err, mandates, len(b.calls))
				}
				return
			case "limit":
				if err != nil || saved.Stage != "READY" || saved.Attempts != 2 || !saved.Due.After(time.Now()) {
					t.Fatal("limit discarded the proofs", err, saved.Stage)
				}
			case "epoch":
				// The version changed under a settled start: nothing is sent and
				// nothing is closed. The next read decides (SettleEpoch).
				if err != nil || saved.Stage != "READY" || !saved.Due.After(time.Now()) || len(b.calls) != 0 {
					t.Fatal("a new version closed the work", err, saved.Stage, len(b.calls))
				}
			case "mandate":
				if err == nil && saved.Stage != "HELD" || len(b.calls) != 0 {
					t.Fatal("authority not checked", err, saved.Stage)
				}
			default:
				if err != nil || !saved.Renew || saved.Stage == "READY" {
					t.Fatal("real change ignored", err, saved.Stage)
				}
			}
			if store.rev != nil {
				t.Fatal("proposal prepared")
			}
		})
	}
}

// Columns share one pin. Before any new draft the journal reads it again: a
// limit keeps every verified column, a new catalogue starts from PIN.
func TestCSVLiveFreshPinBeforeDrafts(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, change := range []string{"", "limit", "catalog"} {
		t.Run("pin "+change, func(t *testing.T) {
			d, items, snap, i, ctx := interactiveCSV(t)
			_, _, reading := csvFixture(t)
			b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(b.decision)
			d.RowClass.Candidates = []TableClassCandidate{{ClassRef: d.RowClass.ClassRef, Definition: json.RawMessage(`{"text":"Un oggetto di prova."}`), Published: json.RawMessage("null")}}
			pin := d.Start.CSV.Pin
			j := newCSVTerms(CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: d.Revision, Reading: reading}, pin, time.Now().UTC(), 0)
			j.Stage, j.Serial, j.Index, j.Pin, j.Refreshed = "ASSESS", 1, len(items), &pin, map[int]TableCandidate{}
			for n := range items {
				p := items[n].Disposition.Publication
				if p == nil {
					items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Nota tecnica"}
					continue
				}
				c := TableCandidate{TableAssessment: liveAssessment(d.RowClass.ClassRef, p.SemanticID, nil), TermRef: p.SemanticID, SubjectRef: d.RowClass.ClassRef, Path: []string{p.SemanticID}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
				items[n].Disposition = TableDisposition{Kind: "CANDIDATE", Preferred: &c}
				j.Refreshed[n] = c
			}
			store := &liveStore{draft: d, items: items}
			store.draft.Terms = j
			if change == "catalog" {
				pin.Version++
				pin.Catalog.PublicationSetID, pin.Catalog.Hash = uuid.NewString(), "sha256:"+Digest("new")
				old := d.Start.CSV.Pin
				j.Pin = &old
			}
			b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.RowOperation != orchestration.RowPin {
					t.Fatal("effect before a fresh pin", r.CapabilityID)
				}
				if change == "limit" {
					return semanticProblem(429, "RATE_LIMITED"), nil
				}
				return liveResponse(pin), nil
			}
			c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			r, err := c.CSVStep(ctx, i, store.draft.Start, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]string{"": "CONTEXT", "limit": "ASSESS", "catalog": "PIN"}[change]
			if r.Terms.Stage != want || len(b.calls) != 1 || change == "limit" && (r.Terms.Index != len(items) || len(r.Terms.Refreshed) != 2 || r.Due.IsZero()) {
				t.Fatal(r.Terms.Stage, r.Terms.Reason, r.Terms.Index, len(b.calls))
			}
		})
	}
}
