package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

type incompleteAdoptionStore struct{ BatchWorkerStore }

func (incompleteAdoptionStore) BeginBatchDispatch(context.Context, BatchWork, []int, time.Time) error {
	return nil
}
func (incompleteAdoptionStore) BatchDecisionAttempt(context.Context, Scope, string, string, []byte) (orchestration.Result, bool, error) {
	return orchestration.Result{AttemptState: "SUCCEEDED"}, true, nil
}

func TestBatchIncompleteAdoptionReadsOnce(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: orchestration.GatewayResponse{Body: []byte("{}"), Status: 200}}
	now := time.Now()
	w := BatchWorker{Manifest: snapshot, Store: incompleteAdoptionStore{}, Now: func() time.Time { return now }, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "user", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test", Scopes: []string{"ouf.semantic.discovery", "ouf.semantic.discovery.adopt", "ouf.semantic.proposal.read"}}
	job := BatchWork{AnalysisID: strings.Repeat("a", 64), Epoch: decisionEpoch(bridge.decision), Stage: BatchAdopt, Fence: uuid.NewString(), Columns: []BatchWorkColumn{{EffectKey: uuid.NewString(), EffectArguments: []byte("{}")}}}
	job.Columns[0].EffectArguments, _ = json.Marshal(map[string]string{"commandKey": job.Columns[0].EffectKey, "requestId": uuid.NewString(), "candidateId": uuid.NewString()})
	run := func() BatchWorkResult {
		results, _, err := w.decisionEffect(t.Context(), i, "checksum", job)
		if err != nil || len(results) != 1 {
			t.Fatal(err, results)
		}
		return results[0]
	}
	first := run()
	if len(bridge.calls) != 1 || first.EffectState != "PENDING" || first.Due.Before(now.Add(5*time.Second)) {
		t.Fatalf("unverified acknowledgement: %+v calls %d", first, len(bridge.calls))
	}
	now = first.Due
	job.PreviousFence, job.Fence = job.Fence, uuid.NewString()
	last := run()
	if last.EffectState != "HELD" || last.EffectCode != "OUTCOME_REQUIRES_RECONCILIATION" || len(bridge.calls) != 2 || bridge.calls[0].CapabilityID != "ouf.semantic.discovery.adopt" || bridge.calls[1].CapabilityID != "ouf.semantic.proposal.read" {
		t.Fatal(last, len(bridge.calls))
	}
}

type expiredTableReviewStore struct {
	BatchWorkerStore
	TableReviewEffects
	job    TableReviewJob
	paused bool
}

func (s *expiredTableReviewStore) ClaimTableReviewEffect(context.Context, Scope, string, string, time.Time) (TableReviewJob, error) {
	return s.job, nil
}

func (s *expiredTableReviewStore) FinishTableReviewEffect(_ context.Context, job TableReviewJob, d orchestration.Decision, _ time.Time) error {
	due, code := d.Due(), d.BlockCode()
	s.paused = due.IsZero() && code == TableAssessBindingStale && job.Ordinal == s.job.Ordinal &&
		job.Effect.Stage == "ADOPT" && !job.Effect.Sent
	return nil
}

type tableReviewMandateCheck struct {
	BatchMandateGateway
	view   BatchMandateView
	onRead func()
}

func (g tableReviewMandateCheck) Read(context.Context, BatchMandateKey) (BatchMandateView, error) {
	g.onRead()
	return g.view, nil
}

func TestTableReviewAssessmentExpiryPausesBeforeAdoption(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	startRef := uuid.NewString()
	view := BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE",
		AnalysisID: strings.Repeat("a", 64), ExpiresAtMs: now.Add(time.Hour).UnixMilli()}
	raw, err := json.Marshal(struct {
		BatchMandateView
		StartRef string `json:"startRef"`
	}{view, startRef})
	if err != nil {
		t.Fatal(err)
	}
	binding := base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	mandate := BatchMandate{StartRef: startRef, Ref: view.Ref, Generation: 1, Version: 1, State: "ACTIVE", Binding: binding}
	catalog := strings.Repeat("b", 64)
	t.Setenv(TableCatalogSetting, catalog)
	store := &expiredTableReviewStore{job: TableReviewJob{
		Draft:   TableDraft{AnalysisID: view.AnalysisID, Phase: "SUBMITTED", CatalogHash: catalog, Start: BatchStart{ID: view.AnalysisID, Mandate: mandate}},
		Ordinal: 13, Fence: uuid.NewString(), Until: now.Add(BatchLease),
		Effect: TableReviewEffect{Stage: "ADOPT"},
		Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &TableCandidate{
			TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:13", ExpiresAt: now.Add(time.Second)},
		}},
	}}
	gateway := tableReviewMandateCheck{view: view, onRead: func() { now = now.Add(2 * time.Second) }}
	w := BatchWorker{Manifest: snapshot, Store: store, Mandates: gateway, Now: func() time.Time { return now }}
	worked, err := w.runTableReviewEffect(t.Context(), view.AnalysisID, orchestration.Identity{}, now.Add(time.Minute))
	if err != nil || !worked || !store.paused {
		t.Fatal(worked, store.paused, err)
	}
}

type tableAdoptionBridge struct {
	attemptledger.Ledger
	decision orchestration.AuthorizationDecision
	reply    orchestration.GatewayResponse
	execute  func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error)
	calls    []orchestration.GatewayRequest
}

func (b *tableAdoptionBridge) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return b.decision, nil
}

func (b *tableAdoptionBridge) Execute(_ context.Context, req orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	b.calls = append(b.calls, req)
	if b.execute != nil {
		return b.execute(req)
	}
	return b.reply, nil
}

func TestTableAdoptionBridgePreservesBindingStaleWithoutReceiptRead(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	catalog := strings.Repeat("c", 64)
	t.Setenv(TableCatalogSetting, catalog)
	bridge := &tableAdoptionBridge{
		decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified", BundleID: "bundle", BundleVersion: 4},
		reply: orchestration.GatewayResponse{Status: http.StatusConflict,
			Problem: &orchestration.Problem{Status: http.StatusConflict, Code: TableAssessBindingStale}},
	}
	draft := TableDraft{AnalysisID: strings.Repeat("a", 64), CatalogHash: catalog, RowClass: TableRowClass{ClassRef: "urn:class"},
		Start: BatchStart{Epoch: decisionEpoch(bridge.decision),
			Profile: Profile{UnitRef: "table:0", Version: 1}, Mandate: BatchMandate{Generation: 3}}}
	candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:13",
		BindingHash: strings.Repeat("b", 64), ExpiresAt: time.Now().Add(time.Hour)},
		Origin: TableCandidateRef{TermRef: "urn:coord"}, AssessmentBinding: tableAssessmentBinding(draft.Start, draft.RowClass.ClassRef, catalog)}
	w := BatchWorker{Manifest: snapshot, Service: &orchestration.Service{Auth: bridge, Gateway: bridge, Admission: bridge,
		FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	i := orchestration.Identity{ServicePrincipalID: "service", PrincipalID: "human", TenantID: "tenant", ActorType: "HUMAN", Delegation: "fixture"}
	key := uuid.NewString()
	if _, err := w.AdoptTableAssessment(t.Context(), i, sum, draft, 13, candidate, key); !errors.Is(err, ErrTableAssessBindingStale) {
		t.Fatal(err)
	}
	bridge.reply = orchestration.GatewayResponse{Status: 429, RetryAfter: "20", Problem: &orchestration.Problem{Status: 429, Code: "RATE_LIMITED"}}
	retryKey := uuid.NewString()
	for _, delta := range []time.Duration{0, time.Minute} {
		w.Now = func() time.Time { return time.Now().Add(delta) }
		_, err := w.AdoptTableAssessment(t.Context(), i, sum, draft, 13, candidate, retryKey)
		if TableErrorCode(err) != "RATE_LIMITED" {
			t.Errorf("XLSX 429 after %v: %v", delta, err)
		}
	}
	if len(bridge.calls) != 2 {
		t.Fatalf("dispatches %d", len(bridge.calls))
	}
	call := bridge.calls[0]
	var args map[string]string
	if err := json.Unmarshal(call.Arguments, &args); err != nil || args["assessRef"] != candidate.AssessRef ||
		args["profileDigest"] != candidate.AssessmentBinding.ProfileDigest || args["catalogHash"] != catalog ||
		call.IdempotencyKey != key || call.AuthorizationDecisionRef != bridge.decision.DecisionRef {
		t.Fatal(args, err)
	}
}

func TestTableReviewAdoptReceiptMustMatchOrdinalAndBinding(t *testing.T) {
	assessment := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:13",
		BindingHash: strings.Repeat("a", 64), ExpiresAt: time.Now().Add(time.Hour)}, Origin: TableCandidateRef{TermRef: "urn:coord"}}
	job := TableReviewJob{Ordinal: 13, Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &assessment},
		Effect: TableReviewEffect{Stage: "ADOPT"}, Draft: TableDraft{AnalysisID: strings.Repeat("b", 64), MappingHash: "sha256:" + strings.Repeat("c", 64),
			CatalogHash: strings.Repeat("d", 64), RowClass: TableRowClass{ClassRef: "urn:class"},
			Start: BatchStart{Profile: Profile{UnitRef: "table:0", Version: 1}, Mandate: BatchMandate{Generation: 3}}}}
	assessment.AssessmentBinding = tableAssessmentBinding(job.Draft.Start, job.Draft.RowClass.ClassRef, job.Draft.CatalogHash)
	tool, args, key, mutate, err := tableReviewRequest(job, time.Now())
	if err != nil || !mutate || key == "" || tool != "semantic.discovery.adopt" || len(args) != 3 || args["assessRef"] != assessment.AssessRef ||
		args["profileDigest"] != assessment.AssessmentBinding.ProfileDigest || args["catalogHash"] != job.Draft.CatalogHash {
		t.Fatal(tool, args, key, mutate, err)
	}
	for _, drift := range []func(*TableDraft){
		func(d *TableDraft) { d.Start.Profile.Version++ },
		func(d *TableDraft) { d.CatalogHash = strings.Repeat("e", 64) },
		func(d *TableDraft) { d.RowClass.ClassRef = "urn:other" },
		func(d *TableDraft) { d.Start.Mandate.Generation++ },
	} {
		stale := job
		drift(&stale.Draft)
		if _, _, _, _, err := tableReviewRequest(stale, time.Now()); err != ErrTableAssessBindingStale {
			t.Fatal("stale binding accepted", err)
		}
	}
	job.Effect.Sent = true
	tool, args, _, mutate, err = tableReviewRequest(job, time.Now())
	if err != nil || mutate || tool != "semantic.proposal.read" || args["commandKey"] != key {
		t.Fatal(tool, args, mutate, err)
	}
	response := map[string]any{"status": "ACTIVE", "revisionId": uuid.NewString(), "assessRef": assessment.AssessRef,
		"bindingHash": assessment.BindingHash, "targetOrdinal": 29, "semanticId": "urn:coord", "semanticVersion": "1", "publicationSetId": uuid.NewString()}
	raw, _ := json.Marshal(response)
	if reason := tableReviewResponse(&job, false, raw); reason != InvalidOwner {
		t.Fatal("cross-ordinal receipt accepted", reason)
	}
	response["targetOrdinal"] = 13
	response["origin"] = "PUBLISHED"
	response["candidateId"] = nil
	raw, _ = json.Marshal(response)
	if reason := tableReviewResponse(&job, false, raw); reason != InvalidOwner {
		t.Fatal("missing explicit null requestId", reason)
	}
	response["requestId"] = nil
	raw, _ = json.Marshal(response)
	if reason := tableReviewResponse(&job, false, raw); reason != "" || job.Effect.Stage != "DONE" || job.Effect.Publication == nil {
		t.Fatal(reason, job.Effect)
	}
}

func TestTableAdoptionTimeoutAndFailedReceiptReadRequireReconciliation(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	catalog := strings.Repeat("c", 64)
	t.Setenv(TableCatalogSetting, catalog)
	bridge := &tableAdoptionBridge{
		decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified", BundleID: "bundle", BundleVersion: 4},
	}
	draft := TableDraft{AnalysisID: strings.Repeat("a", 64), CatalogHash: catalog, RowClass: TableRowClass{ClassRef: "urn:class"},
		Start: BatchStart{Epoch: decisionEpoch(bridge.decision),
			Profile: Profile{UnitRef: "table:0", Version: 1}, Mandate: BatchMandate{Generation: 3}}}
	candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:13",
		BindingHash: strings.Repeat("b", 64), ExpiresAt: time.Now().Add(time.Hour)},
		Origin: TableCandidateRef{TermRef: "urn:coord"}, AssessmentBinding: tableAssessmentBinding(draft.Start, draft.RowClass.ClassRef, catalog)}
	w := BatchWorker{Manifest: snapshot, Service: &orchestration.Service{Auth: bridge, Gateway: bridge, Admission: bridge,
		FingerprintKey: make([]byte, 32), RequireDelegation: true}, Now: func() time.Time { return time.Now().Add(time.Minute) }}
	i := orchestration.Identity{ServicePrincipalID: "service", PrincipalID: "human", TenantID: "tenant", ActorType: "HUMAN", Delegation: "fixture"}
	key := uuid.NewString()
	body, _ := json.Marshal(map[string]any{"status": "ACTIVE", "origin": "PUBLISHED", "revisionId": uuid.NewString(),
		"assessRef": candidate.AssessRef, "bindingHash": candidate.BindingHash, "targetOrdinal": 13, "requestId": nil, "candidateId": nil,
		"semanticId": candidate.Origin.TermRef, "semanticVersion": "1", "publicationSetId": uuid.NewString()})
	receipt, _ := json.Marshal(map[string]any{"operation": "ADOPT", "result": json.RawMessage(body),
		"historicalSnapshot": true, "ownerStateMustBeRechecked": true})
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if len(bridge.calls) == 1 {
			if req.CapabilityID != "ouf.semantic.discovery.adopt" || req.IdempotencyKey != key {
				t.Fatal("expected the original adoption request", req.CapabilityID)
			}
			return orchestration.GatewayResponse{}, context.DeadlineExceeded
		}
		var args map[string]string
		if req.CapabilityID != "ouf.semantic.proposal.read" || json.Unmarshal(req.Arguments, &args) != nil || len(args) != 1 || args["commandKey"] != key {
			t.Fatal("expected the original command's receipt", req.CapabilityID, args)
		}
		if len(bridge.calls) == 2 {
			return orchestration.GatewayResponse{}, errors.New("receipt read unavailable")
		}
		return orchestration.GatewayResponse{Status: http.StatusOK, Body: receipt}, nil
	}
	if _, err := w.AdoptTableAssessment(t.Context(), i, sum, draft, 13, candidate, key); !errors.Is(err, ErrTableAdoptionReceiptRequired) || len(bridge.calls) != 2 {
		t.Fatal("failed receipt read settled the fence", err, len(bridge.calls))
	}
	candidate.ExpiresAt = time.Now().Add(-time.Hour)
	// Native recovery has reclaimed the original dispatch after its lease.
	bridge.Attempt(uuid.MustParse(bridge.calls[0].AttemptID)).AttemptState = "UNKNOWN"
	got, err := w.ReconcileTableAdoption(t.Context(), i, sum, draft, 13, candidate, key)
	if err != nil || len(bridge.calls) != 3 || string(got) != string(body) {
		t.Fatal("reconciliation failed", err, len(bridge.calls), string(got))
	}
}

func TestTableReviewResubmitUsesPredecessorAndReconcilesSuccessor(t *testing.T) {
	first, successor, command := uuid.NewString(), uuid.NewString(), uuid.NewString()
	draft := TableDraft{AnalysisID: strings.Repeat("a", 64)}
	job := TableReviewJob{Draft: draft, Effect: TableReviewEffect{Stage: "RESUBMIT", PreviousBatchID: first,
		BatchID: first, CommandKey: command, Attempts: 6, Started: time.Now().Add(-3 * time.Hour)}}
	tool, args, key, mutating, err := tableReviewRequest(job, time.Now())
	if err != nil || !mutating || tool != "semantic.approval.request" || args["batchAction"] != "RESUBMIT" ||
		args["reviewContextRef"] != draft.AnalysisID || args["reviewBatchId"] != first || key != command {
		t.Fatal(tool, args, key, mutating, err)
	}
	job.Effect.Sent = true
	tool, args, key, mutating, err = tableReviewRequest(job, time.Now())
	if err != nil || mutating || tool != "semantic.proposal.read" || args["reviewBatchId"] != first || key != "" {
		t.Fatal(tool, args, key, mutating, err)
	}
	for _, state := range []string{"EXPIRED", "DECIDED"} {
		recovered := job
		body := map[string]any{"kind": "REVIEW_BATCH", "reviewContextRef": draft.AnalysisID, "reviewBatchId": first, "state": state}
		raw, _ := json.Marshal(body)
		if reason := tableReviewResponse(&recovered, true, raw); reason != "OUTCOME_REQUIRES_RECONCILIATION" {
			t.Fatal(reason)
		}
		body["successorBatchId"] = successor
		raw, _ = json.Marshal(body)
		if reason := tableReviewResponse(&recovered, true, raw); reason != "" || recovered.Effect.BatchID != successor ||
			recovered.Effect.PreviousBatchID != first || recovered.Effect.Attempts != job.Effect.Attempts ||
			!recovered.Effect.Started.Equal(job.Effect.Started) {
			t.Fatal(reason, recovered.Effect)
		}
	}
}

func TestTableReviewResubmitRequiresTerminalOwnerOutcome(t *testing.T) {
	for _, tt := range []struct {
		name, owner string
		want        bool
	}{
		{"expired", `{"state":"EXPIRED","counts":{"expired":2},"allowedActions":["RESUBMIT_REVIEW"]}`, true},
		{"rejected", `{"state":"DECIDED","counts":{"rejected":1},"allowedActions":["REVISE_ITEMS"]}`, true},
		{"changes requested", `{"state":"DECIDED","counts":{"changesRequested":1},"allowedActions":["RESUBMIT_REVIEW"]}`, true},
		{"fully published", `{"state":"DECIDED","counts":{"published":2},"allowedActions":["NONE"]}`, false},
		{"open", `{"state":"UNDER_REVIEW","allowedActions":["WAIT_HUMAN_DECISION"]}`, false},
		{"no eligible revision", `{"state":"EXPIRED","counts":{"expired":0},"allowedActions":["NONE"]}`, false},
		{"already resubmitted", `{"state":"EXPIRED","counts":{"expired":2},"allowedActions":["RESUBMIT_REVIEW"],"successorBatchId":"abc"}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var owner tableOwnerContext
			if err := json.Unmarshal([]byte(tt.owner), &owner); err != nil || owner.canResubmit() != tt.want {
				t.Fatal(owner, err)
			}
		})
	}
}

type matrixReviewStore struct {
	BatchWorkerStore
	job  TableReviewJob
	due  time.Time
	code string
}

func (s *matrixReviewStore) ClaimTableReviewEffect(context.Context, Scope, string, string, time.Time) (TableReviewJob, error) {
	return s.job, nil
}
func (s *matrixReviewStore) BeginTableReviewEffect(_ context.Context, job TableReviewJob, _ time.Time) error {
	s.job = job
	return nil
}
func (s *matrixReviewStore) FinishTableReviewEffect(_ context.Context, job TableReviewJob, d orchestration.Decision, _ time.Time) error {
	due, code := d.Due(), d.BlockCode()
	s.job, s.due, s.code = job, due, code
	return nil
}

func TestCSVReviewAttemptMatrix(t *testing.T) {
	d, _, snap, i, ctx := interactiveCSV(t)
	now := time.Now()
	candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:one", ExpiresAt: now.Add(time.Hour)}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
	for _, tc := range attemptledger.Cases {
		t.Run(tc.Code+tc.After, func(t *testing.T) {
			b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}, reply: attemptledger.Response(tc.Status, tc.Code, tc.After)}
			store := &matrixReviewStore{job: TableReviewJob{Draft: d, Until: now.Add(time.Minute), Fence: uuid.NewString(), Disposition: TableDisposition{Preferred: &candidate}, Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: uuid.NewString()}}}
			w := BatchWorker{Store: store, Manifest: snap, Now: func() time.Time { return now }, Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}}, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			ok, err := w.runTableReviewEffect(ctx, d.AnalysisID, i, now.Add(time.Minute))
			if !ok || err != nil || len(b.calls) != 1 || store.job.Effect.Sent != tc.Uncertain || store.due.After(now) != tc.Wait || (store.code == "") != tc.Wait {
				t.Fatalf("calls=%d sent=%t due=%v code=%s err=%v", len(b.calls), store.job.Effect.Sent, store.due, store.code, err)
			}
		})
	}
}
