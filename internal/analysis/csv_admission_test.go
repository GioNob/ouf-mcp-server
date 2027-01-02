package analysis

import (
	"context"
	"errors"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type csvCharges struct {
	*minuteGuard
	last orchestration.AdmissionRequest
	cost orchestration.Cost
}

func (a *csvCharges) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	a.last = in
	return a.minuteGuard.Reserve(ctx, in)
}

func (a *csvCharges) Reconcile(ctx context.Context, id uuid.UUID, cost orchestration.Cost, out orchestration.AttemptOutcome) error {
	a.cost = cost
	return a.minuteGuard.Reconcile(ctx, id, cost, out)
}

func TestCSVInternalAdmissions(t *testing.T) {
	r := newPracticeOwner(t).run
	d := r.store.draft
	s := d.Start
	bridge := r.c.Service.Admission.(*tableAdoptionBridge)
	charges := &csvCharges{minuteGuard: &minuteGuard{tableAdoptionBridge: bridge, calls: map[string]int{}}}
	r.c.Service.Admission = charges
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		return liveResponse(csvObject{"ok": true}), nil
	}
	sum, _ := r.c.Manifest.Checksum()
	hash, _ := mutationHash("PROPOSE", csvObject{"commandKey": r.cmd.CommandKey})
	q := CSVRevision{CommandKey: r.cmd.CommandKey, RequestHash: hash}.reconcileQuery(s)
	pin := s.CSV.Pin
	for _, tc := range []struct {
		id   string
		op   orchestration.RowOperation
		args csvObject
	}{
		{csvRead, orchestration.RowReconcile, q},
		{csvRead, 0, csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}},
		{pinRead, orchestration.RowPin, csvObject{"profileId": s.Profile.ProfileID, "profileVersion": s.Profile.Version}},
		{csvRead, orchestration.RowRead, csvObject{"batchId": s.ID, "analysisId": s.CSV.ModelID, "practiceRef": pin.PracticeRef, "unitProfileRef": s.Profile.unitProfileRef(), "view": "ROW_MODEL", "contract": rowV2}},
	} {
		for n := 1; n <= 4; n++ {
			if _, err := r.c.csvCall(r.ctx, r.i, sum, s.Epoch, tc.id, tc.op, tc.args, pin); err != nil {
				t.Fatalf("op %d read %d: %v", tc.op, n, err)
			}
		}
		if charges.last.BudgetProfile != "ouf.csv-control-budget.v1" || !charges.last.StatusRead || charges.last.InternalWaitRead || charges.cost.ToolCalls != 1 || charges.cost.DistinctObjects != 1 || charges.cost.ResultBytes < 1 {
			t.Errorf("op %d profile %q, status %t, cost %+v", tc.op, charges.last.BudgetProfile, charges.last.StatusRead, charges.cost)
		}
	}
	q["practiceRef"] = uuid.NewString()
	if _, err := r.c.csvCall(r.ctx, r.i, sum, s.Epoch, csvRead, orchestration.RowReconcile, q, pin); err == nil {
		t.Error("mismatched practice admitted")
	}
	w := BatchWorker{Service: r.c.Service, Manifest: r.c.Manifest}
	// A selector alone does not prove a saved receipt.
	page := csvObject{"reviewBatchId": uuid.NewString(), "itemsOffset": 0}
	_, _ = w.callTableReview(r.ctx, r.i, sum, &s, "semantic.proposal.read", page, "")
	if charges.last.StatusRead || charges.last.BudgetProfile != orchestration.ReviewBatchReadBudgetProfile {
		t.Fatal("free batch read exempted")
	}
	for _, journal := range []CSVTerms{
		{Stage: "ADD", Effect: TableReviewEffect{Sent: true, CommandKey: uuid.NewString()}},
		{Stage: "SUBMIT", BatchID: page["reviewBatchId"].(string), Offset: 10, PageVersion: Digest("version"), Effect: TableReviewEffect{Sent: true, CommandKey: uuid.NewString()}},
		{Stage: "REVIEW", BatchID: page["reviewBatchId"].(string)},
	} {
		for range 4 {
			// The synthetic body is deliberately not a receipt. Each new
			// worker must be able to reread the same journal position.
			j := journal
			charges.last = orchestration.AdmissionRequest{}
			err := j.semantic(r.ctx, w, r.i, sum, d, nil)
			if !errors.Is(err, ErrProfile) || !charges.last.StatusRead || charges.last.InternalWaitRead || charges.last.BudgetProfile != orchestration.ReviewBatchReadBudgetProfile {
				t.Fatalf("receipt status %t, profile %q: %v", charges.last.StatusRead, charges.last.BudgetProfile, err)
			}
		}
	}
	bad := CSVTerms{Stage: "SUBMIT", BatchID: uuid.NewString(), Offset: 10, Effect: TableReviewEffect{Sent: true}}
	_ = bad.semantic(r.ctx, w, r.i, sum, d, nil)
	if charges.last.StatusRead {
		t.Fatal("unversioned continuation exempted")
	}
	for n := 1; n <= 3; n++ {
		_, err := r.c.Service.Call(r.ctx, orchestration.Invocation{
			Identity: r.i, Owner: "semantic", CapabilityID: "ouf.semantic.search", OperationClass: "READ", GatewayBindingRef: "capability://ouf.semantic.search", ManifestChecksum: sum,
			Arguments: []byte(`{"query":"strada"}`), IdempotencyKey: uuid.NewString(), CorrelationID: uuid.NewString(),
			Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: orchestration.AdmissionWindow,
			Maximum: orchestration.Cost{ToolCalls: 1, ResultBytes: 262144, DistinctObjects: 100},
		})
		if n < 3 && err != nil || n == 3 && !errors.Is(err, orchestration.ErrToolSelectionStall) {
			t.Fatalf("agent search %d: %v", n, err)
		}
	}
}
