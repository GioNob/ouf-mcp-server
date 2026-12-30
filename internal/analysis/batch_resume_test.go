package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Model the single RUNNING column left by seed-batch after CREATE reached
// the owner. The old server leaves its fence and due_at unchanged.
type resumeBatchStore struct {
	BatchWorkerStore
	job  BatchWork
	last BatchWorkResult
}

func (s *resumeBatchStore) ClaimBatchDecisionWork(_ context.Context, _ Scope, id, _, _ string, now time.Time, _ int) (BatchWork, error) {
	if id != s.job.AnalysisID || now.Before(s.job.LeaseUntil) || s.last.EffectState == "REFUSED" {
		return BatchWork{}, nil
	}
	s.job.Fence = uuid.NewString()
	s.job.LeaseUntil = now.Add(BatchWorkLease(s.job.Stage))
	if ReviewEffectStage(s.job.Stage) {
		// prepareBatchClaim loads the validation key from review_arguments.
		var review struct{ CommandKey string }
		if err := json.Unmarshal(s.job.Columns[0].EffectArguments, &review); err != nil {
			return BatchWork{}, err
		}
		s.job.Columns[0].EffectKey = review.CommandKey
	}
	return s.job, nil
}

func (s *resumeBatchStore) BatchDecisionAttempt(_ context.Context, _ Scope, fence, stage string, _ []byte) (orchestration.Result, bool, error) {
	return orchestration.Result{AttemptState: "RUNNING"}, fence == s.job.PreviousFence && stage == BatchPropose, nil
}

func (*resumeBatchStore) BeginBatchDispatch(context.Context, BatchWork, []int, time.Time) error {
	return nil
}

func (s *resumeBatchStore) FinishBatchWork(_ context.Context, _ Scope, job BatchWork, results []BatchWorkResult, _ *orchestration.Decision, now time.Time) error {
	if len(results) != 1 || job.Fence != s.job.Fence || !now.Before(job.LeaseUntil) {
		return ErrConflict
	}
	s.last = results[0]
	if s.last.Stage == BatchValidate {
		s.job.Stage, s.job.PreviousFence, s.job.LeaseUntil = BatchValidate, "", s.last.Due
		col := &s.job.Columns[0]
		col.EffectRevision, col.EffectArguments = s.last.EffectRef, s.last.EffectNextArgs
	}
	return nil
}

func TestBatchWorkLeaseByStage(t *testing.T) {
	for _, stage := range []string{BatchPropose, BatchAdopt, BatchDraft, BatchReviewInspect, BatchValidate, BatchReviewAdd} {
		if got := BatchWorkLease(stage); got != manifest.StandardTimeout+10*time.Second {
			t.Errorf("%s lease %s", stage, got)
		}
	}
	for _, stage := range []string{BatchPublished, BatchRequest, BatchStatus, BatchCandidates} {
		if got := BatchWorkLease(stage); got != 3*manifest.StandardTimeout+10*time.Second {
			t.Errorf("%s lease %s", stage, got)
		}
	}
}

func TestPredecessorReturnBatchResume(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		key, revision := uuid.NewString(), uuid.NewString()
		bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified", BundleID: "d080", BundleVersion: 1}}
		store := &resumeBatchStore{job: BatchWork{
			AnalysisID: Digest("predecessor-return"), Epoch: decisionEpoch(bridge.decision),
			Stage: BatchPropose, PreviousFence: uuid.NewString(), LeaseUntil: start.Add(BatchWorkLease(BatchPropose)),
			Columns: []BatchWorkColumn{{EffectKey: key, RetryAttempts: 1, RetryStarted: start,
				EffectArguments: []byte(fmt.Sprintf(`{"commandKey":%q,"semanticId":"urn:fixture:NewProperty"}`, key))}},
		}}
		// Same receipt and failed validation as predecessor_return/owner.py.
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var body string
			switch req.CapabilityID {
			case "ouf.semantic.proposal.read":
				if string(req.Arguments) != fmt.Sprintf(`{"commandKey":%q}`, key) || time.Since(start) < BatchWorkLease(BatchPropose) {
					t.Error("premature or mismatched receipt read")
				}
				proposal := fmt.Sprintf(`"revisionId":%q,"status":"DRAFT","rowVersion":0,"semanticId":"urn:fixture:NewProperty"`, revision)
				body = fmt.Sprintf(`{%s,"operation":"CREATE","state":"DRAFT","historicalSnapshot":true,"ownerStateMustBeRechecked":true,"result":{%s}}`, proposal, proposal)
			case "ouf.semantic.review.prepare":
				var input BatchReviewInput
				if json.Unmarshal(req.Arguments, &input) != nil || input.RevisionID != revision || input.ExpectedRowVersion != 0 || req.IdempotencyKey != batchReviewKey(key, BatchValidate) {
					t.Error("validation did not match the stored receipt")
				}
				body = fmt.Sprintf(`{"status":"FAIL","revision_id":%q,"validated_row_version":0,"validation_run_id":%q}`, revision, uuid.NewString())
			default:
				t.Errorf("unexpected dispatch %s", req.CapabilityID)
			}
			return orchestration.GatewayResponse{Status: 200, Body: []byte(body)}, nil
		}
		worker := BatchWorker{Manifest: m, Store: store, Service: &orchestration.Service{
			Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true,
		}}
		time.Sleep(5 * time.Second)
		// resume-batch supplies one fresh proof. SQL polling never renews it.
		claims := fmt.Sprintf(`{"v":1,"purpose":"mcp-execute","exp":%d}`, time.Now().Unix()+59)
		q := new(BatchDecisionAuthorities)
		q.Observe(store.job.AnalysisID, orchestration.Identity{
			ServicePrincipalID: "mcp", PrincipalID: "analyst", TenantID: "ci", ActorType: "HUMAN",
			Delegation: base64.RawURLEncoding.EncodeToString([]byte(claims)) + ".d080-fixture",
			Scopes:     []string{"ouf.managed-source.preview", "ouf.semantic.propose", "ouf.semantic.proposal.read", "ouf.semantic.review.prepare"},
		})
		ctx, cancel := context.WithCancel(t.Context())
		go worker.RunDecisionEffects(ctx, slog.Default(), q)
		time.Sleep(75 * time.Second)
		cancel()
		synctest.Wait()
		r := store.last
		if r.EffectState != "REFUSED" || r.EffectCode != "SEMANTIC_VALIDATION_FAILED" || r.EffectRef != revision || r.State != "READY_FOR_DECISION" || len(bridge.calls) != 2 {
			t.Fatalf("lease %s, calls %d, outcome %s/%s", BatchWorkLease(BatchPropose), len(bridge.calls), r.EffectState, r.EffectCode)
		}
	})
}
