package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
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
	timeouts []time.Duration
}

func (b *tableAdoptionBridge) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return b.decision, nil
}

func (b *tableAdoptionBridge) Execute(_ context.Context, req orchestration.GatewayRequest, timeout time.Duration) (orchestration.GatewayResponse, error) {
	b.timeouts = append(b.timeouts, timeout)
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
	if _, err = w.AdoptTableAssessment(t.Context(), i, sum, draft, 13, candidate, key); !errors.Is(err, ErrTableAssessBindingStale) {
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
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview})
	tool, args, key, mutate, err := reviewRequestFor(job, time.Now(), resume)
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
		if _, _, _, _, err := reviewRequestFor(stale, time.Now(), resume); err != ErrTableAssessBindingStale {
			t.Fatal("stale binding accepted", err)
		}
	}
	job.Effect.Sent = true
	resume = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview, PriorUnknown: job.Effect.Sent})
	tool, args, _, mutate, err = reviewRequestFor(job, time.Now(), resume)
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
	// An unknown fault of the read waits like an unavailable owner. The binding stays held.
	_, err = w.AdoptTableAssessment(t.Context(), i, sum, draft, 13, candidate, key)
	if held := orchestration.DecisionFromError(err); held.Action() != orchestration.Wait || !held.HoldBinding() || len(bridge.calls) != 2 {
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
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview})
	tool, args, key, mutating, err := reviewRequestFor(job, time.Now(), resume)
	if err != nil || !mutating || tool != "semantic.approval.request" || args["batchAction"] != "RESUBMIT" ||
		args["reviewContextRef"] != draft.AnalysisID || args["reviewBatchId"] != first || key != command {
		t.Fatal(tool, args, key, mutating, err)
	}
	job.Effect.Sent = true
	resume = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview, PriorUnknown: job.Effect.Sent})
	tool, args, key, mutating, err = reviewRequestFor(job, time.Now(), resume)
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
	decision orchestration.Decision
	job      TableReviewJob
	due      time.Time
	code     string
}

func (s *matrixReviewStore) ClaimTableReviewEffect(context.Context, Scope, string, string, time.Time) (TableReviewJob, error) {
	return s.job, nil
}
func (s *matrixReviewStore) BeginTableReviewEffect(_ context.Context, job TableReviewJob, _ time.Time) error {
	s.job = job
	return nil
}
func (s *matrixReviewStore) FinishTableReviewEffect(_ context.Context, job TableReviewJob, d orchestration.Decision, _ time.Time) error {
	s.decision = d
	due, code := d.Due(), d.BlockCode()
	s.job, s.due, s.code = job, due, code
	return nil
}

func TestTableOwnerReadMatrix(t *testing.T) {
	draft, items, snap, i, ctx := interactiveCSV(t)
	t.Setenv(TableCatalogSetting, draft.CatalogHash)
	i.Scopes = append(i.Scopes, "ouf.semantic.consultation.read")
	draft.Start.Authority = BatchAuthorityBinding(i)
	draft.Phase, draft.SemanticPrepared, draft.SemanticBatchID = "SUBMITTED", true, uuid.NewString()
	pub := items[0].Disposition.Publication
	class := *pub
	class.SemanticID = draft.RowClass.ClassRef
	draft.RowClass.Candidates = []TableClassCandidate{{ClassRef: class.SemanticID, Publication: &class}}
	pin, _ := json.Marshal(draft.Start.CSV.Pin)
	const (
		owner    = "OWNER_REQUEST_FAILED"
		inactive = "ANALYSIS_CAPABILITY_INACTIVE"
		conflict = "ANALYSIS_REVISION_CONFLICT"
		shape    = "CSV_REQUEST_SHAPE_REJECTED"
		scope    = "ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED"
		receipt  = "SEMANTIC_RECEIPT_READ_REQUIRED"
	)
	// Permanent columns: 400, 403, 404, 409, 422. Historical projections from
	// origin/main 6d0cb85: confirmation, TableErrorCode, MCP SafeError and worker checkpoint.
	type refusals [5]string
	historical := refusals{owner, owner, owner, owner, owner}
	csv := refusals{shape, scope, inactive, conflict, owner}
	proof := refusals{receipt, receipt, receipt, receipt, receipt}
	for _, caller := range []struct {
		name            string
		historical, csv refusals
	}{
		{"verifyTableMapping", refusals{inactive, inactive, inactive, inactive, inactive}, csv},
		{"tableBatchPublications", refusals{conflict, conflict, conflict, conflict, conflict}, csv},
		{"VerifyTableReviewAvailability", historical, csv},
		{"TableReviewCanResubmit", historical, csv},
		{"AssessTableTarget", refusals{inactive, "authorization denied", inactive, inactive, inactive}, refusals{shape, "authorization denied", inactive, ErrAttemptStopped.Error(), ErrAttemptStopped.Error()}},
		{"runTableReviewEffect/context", historical, csv},
		{"runTableReviewEffect/receipt", historical, csv},
		{"readTableReceipt/reconcile", proof, proof},
	} {
		for _, mode := range []string{"historical", "CSV"} {
			d, codes := draft, caller.csv
			if mode == "historical" {
				d.Start.CSV, codes = nil, caller.historical
			}
			for index, status := range []int{400, 403, 404, 409, 422, 429, 503, 0} {
				name := fmt.Sprint(status)
				if status == 0 {
					name = "timeout"
				}
				t.Run(caller.name+"/"+mode+"/"+name, func(t *testing.T) {
					now := time.Now()
					due := now.UTC().Truncate(time.Second).Add(90 * time.Second)
					b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
					reads := 0
					b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						if r.RowOperation == orchestration.RowPin {
							return orchestration.GatewayResponse{Status: 200, Body: pin}, nil
						}
						if r.CapabilityID == "ouf.semantic.discovery.adopt" {
							return orchestration.GatewayResponse{}, orchestration.ErrIdempotencyOutcomeUnknown
						}
						reads++
						if status == 0 {
							return orchestration.GatewayResponse{}, context.DeadlineExceeded
						}
						return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: owner}, RetryAfter: due.Format(http.TimeFormat)}, nil
					}
					store := &matrixReviewStore{job: TableReviewJob{Draft: d, Until: now.Add(time.Minute), Fence: uuid.NewString()}}
					w := BatchWorker{Store: store, Manifest: snap, Now: func() time.Time { return now },
						Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}},
						Service:  &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
					var err error
					switch caller.name {
					case "verifyTableMapping":
						_, err = w.VerifyTableMapping(ctx, i, "sum", d, nil)
					case "tableBatchPublications":
						err = w.tableBatchPublications(ctx, i, "sum", d, d.SemanticBatchID, nil)
					case "VerifyTableReviewAvailability":
						err = w.VerifyTableReviewAvailability(ctx, i, "sum", d)
					case "TableReviewCanResubmit":
						_, err = w.TableReviewCanResubmit(ctx, i, "sum", d)
					case "AssessTableTarget":
						in := TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, d.RowClass.ClassRef, pub.SemanticID)}
						in.Target.Transform.ID = "IDENTITY"
						_, err = w.AssessTableTarget(ctx, i, "sum", d, TableWorkItem{}, TableWorkOption{TermRef: pub.SemanticID, Publication: pub}, in)
					case "runTableReviewEffect/context", "runTableReviewEffect/receipt":
						store.job.Effect.Stage = "CONTEXT"
						if caller.name == "runTableReviewEffect/receipt" {
							store.job.Effect = TableReviewEffect{Stage: "PROPOSE", Sent: true}
						}
						if ok, e := w.runTableReviewEffect(ctx, d.AnalysisID, i, store.job.Until); !ok || e != nil {
							t.Fatal(ok, e)
						}
					case "readTableReceipt/reconcile":
						candidate := TableCandidate{TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: "urn:assess:one", ExpiresAt: now.Add(time.Hour)}, AssessmentBinding: tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)}
						_, err = w.AdoptTableAssessment(ctx, i, "sum", d, 0, candidate, uuid.NewString())
					}
					if reads != 1 {
						t.Fatalf("owner reads=%d, err=%v, checkpoint=%s", reads, err, store.code)
					}
					decision := orchestration.DecisionFromError(err)
					code := TableErrorCode(err)
					if store.decision.Valid() {
						decision, code = store.decision, store.code
					} else if caller.name == "AssessTableTarget" {
						code = SafeError(err)
					}
					retryable := decision.Action() == orchestration.Wait
					if index < len(codes) {
						if code != codes[index] || retryable || !decision.Due().IsZero() {
							t.Fatalf("code=%s retryable=%t due=%v, want %s false zero", code, retryable, decision.Due(), codes[index])
						}
						return
					}
					// ObserveOwner uses the owner clock for HTTP and a five-second
					// floor on timeout. First-attempt backoff adds at most 20%.
					want, reason := owner, "TRANSIENT_OWNER_WAIT"
					latest := due
					if status == 0 {
						want, reason = "OWNER_NETWORK_INTERRUPTED", "OWNER_TIMEOUT"
						due = decision.Observation().At.Add(5 * time.Second)
						latest = due.Add(time.Microsecond)
						if store.decision.Valid() || caller.name == "AssessTableTarget" && mode == "CSV" {
							latest = due.Add(time.Second)
						}
					}
					if !retryable || decision.Code() != want || decision.Reason() != reason || decision.Due().Before(due) || decision.Due().After(latest) {
						t.Fatalf("code=%s reason=%s retryable=%t due=%v, want %s %s true [%v,%v]", decision.Code(), decision.Reason(), retryable, decision.Due(), want, reason, due, latest)
					}
				})
			}
		}
	}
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

// Useful answers are not failures: only consecutive ones climb the ladder.
func TestTableReviewBackoffFollowsFailures(t *testing.T) {
	d, _, snap, i, ctx := interactiveCSV(t)
	now := time.Now()
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	store := &matrixReviewStore{job: TableReviewJob{Draft: d, Ordinal: -1, Fence: uuid.NewString(), Effect: TableReviewEffect{Stage: "CONTEXT", Attempts: 9, Started: now}}}
	w := BatchWorker{Store: store, Manifest: snap, Now: func() time.Time { return now }, Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}}, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	run := func() {
		t.Helper()
		store.job.Until = now.Add(time.Minute)
		if ok, err := w.runTableReviewEffect(ctx, d.AnalysisID, i, store.job.Until); !ok || err != nil || store.code != "" {
			t.Fatal(ok, store.code, err)
		}
	}
	pause := func(attempts int, delay time.Duration) {
		t.Helper()
		b.reply = attemptledger.Response(503, "OWNER_REQUEST_FAILED", "")
		run()
		if got := store.due.Sub(now); got < delay || got > delay+delay/5+time.Second || store.job.Effect.Attempts != attempts {
			t.Errorf("attempt %d waits %v, want %v", store.job.Effect.Attempts, got, delay)
		}
		now = store.due
	}
	pause(10, 5*time.Second)
	pause(11, 15*time.Second)
	b.reply = liveResponse(csvObject{"reviewContextRef": d.AnalysisID, "limits": csvObject{"maxItems": 100}, "allowedActions": []string{"ADD", "SUBMIT"}})
	run()
	if store.job.Effect.Stage != "COLLECT" {
		t.Fatal(store.job.Effect.Stage)
	}
	store.job.Effect.Stage = "CONTEXT"
	pause(13, 5*time.Second)
}

type fullProvider struct {
	matrixReviewStore
	reservations int
}

func (s *fullProvider) BeginTableReviewEffect(context.Context, TableReviewJob, time.Time) error {
	s.reservations++
	return ErrBatchDispatchBudget
}
func TestMandateBeforeProviderSlot(t *testing.T) {
	d, _, snap, i, ctx := interactiveCSV(t)
	t.Setenv(TableCatalogSetting, d.CatalogHash)
	now := time.Now()
	view := d.Start.Mandate.BoundView()
	view.State = "REVOKED"
	obs := orchestration.ObserveOwner(attemptledger.Response(503, "OWNER_REQUEST_FAILED", "3600"), nil, now)
	for name, g := range map[string]BatchMandateGateway{"revoked": tableReviewMandateCheck{view: view, onRead: func() {}}, "later": failedMandate{failure: &BatchMandateError{ownerDecision(orchestration.Mandate, obs, nil, now)}}} {
		s := new(fullProvider)
		s.job = TableReviewJob{Draft: d, Fence: uuid.NewString(), Until: now.Add(time.Minute)}
		w := BatchWorker{Store: s, Manifest: snap, Mandates: g}
		if _, err := w.runTableReviewEffect(ctx, d.AnalysisID, i, s.job.Until); err != nil || s.reservations != 0 || name == "revoked" && s.code != "MANDATE_REVOKED" || name == "later" && s.due.Before(now.Add(time.Hour)) {
			t.Error(name, err, s.code, s.due.Sub(now), s.reservations)
		}
	}
}
