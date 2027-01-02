package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/evidence"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
)

// MCP-61K-03. Restart, scoped negative lookup, competing recovery and expiry.
func TestSourceAPIIntentRecovery(t *testing.T) {
	dsn := os.Getenv("MCP_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx, store, manifest := controlStore(t)
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: uuid.NewString()}
	key := uuid.NewString()
	args := json.RawMessage(`{"collection":"one","commandKey":"` + key + `"}`)
	intent, err := store.SourceAPIIntent(ctx, i, key, args)
	if err != nil || intent.AdmissionKey != key {
		t.Fatal(intent, err)
	}
	other, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for _, actor := range []orchestration.Identity{
		{ServicePrincipalID: "other", PrincipalID: i.PrincipalID, TenantID: i.TenantID},
		{ServicePrincipalID: i.ServicePrincipalID, PrincipalID: "other", TenantID: i.TenantID},
		{ServicePrincipalID: i.ServicePrincipalID, PrincipalID: i.PrincipalID, TenantID: "other"},
	} {
		v, err := other.SourceAPIIntent(ctx, actor, key, nil)
		if err != nil || v.Arguments != nil {
			t.Fatal("cross-scope recovery", err)
		}
	}
	if _, err := other.SourceAPIIntent(ctx, i, key, json.RawMessage(`{"collection":"different"}`)); !errors.Is(err, orchestration.ErrIdempotencyConflict) {
		t.Fatal("conflicting intent", err)
	}
	req := controlRequest(manifest, i.TenantID)
	req.Identity = i
	req.Identity.ActorType = "HUMAN"
	req.BudgetProfile, req.CapabilityID, req.Owner, req.OperationClass = "", "ouf.source.api.prepare", "onboarding", "COMMAND"
	req.IdempotencyKey = key
	admitted, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// A negative lookup from the second connection cannot supersede either
	// a worker about to dispatch or a worker waiting for the owner.
	for _, state := range []string{"ADMITTED", "RUNNING"} {
		saved, err := other.SourceAPIIntent(ctx, i, key, nil)
		if err != nil || !saved.HasAttempt || saved.Recoverable || saved.AdmissionKey != key {
			t.Fatal(state, saved, err)
		}
		if err := other.AdvanceSourceAPI(ctx, i, key, key, time.Now()); !errors.Is(err, orchestration.ErrSourceAPIBudget) {
			t.Fatal("superseded active worker", state, err)
		}
		replay, err := other.Reserve(ctx, req)
		if err != nil || !replay.Replay || replay.AttemptID != admitted.AttemptID {
			t.Fatal("second reservation", state, replay, err)
		}
		if state == "ADMITTED" {
			if err := store.Dispatch(ctx, admitted.AttemptID, uuid.NewString(), time.Second, admitted.LockVersion); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.SourceAPIDispatchReturned(ctx, admitted.AttemptID); err != nil {
		t.Fatal(err)
	}
	outcomes := make(chan error, 2)
	for _, connection := range []*Store{store, other} {
		go func(s *Store) { outcomes <- s.AdvanceSourceAPI(ctx, i, key, key, time.Now()) }(connection)
	}
	a, b := <-outcomes, <-outcomes
	if !(a == nil && errors.Is(b, orchestration.ErrSourceAPIBudget) || b == nil && errors.Is(a, orchestration.ErrSourceAPIBudget)) {
		t.Fatal("generation advanced twice", a, b)
	}
	current, err := other.SourceAPIIntent(ctx, i, key, args)
	if err != nil || current.AdmissionKey == key || !current.Deadline.Equal(intent.Deadline) {
		t.Fatal("reopen changed budget or intent", current, err)
	}
	if _, err := other.Reserve(ctx, req); !errors.Is(err, orchestration.ErrSourceAPIBudget) {
		t.Fatal("superseded generation still admitted", err)
	}
	if err := other.Dispatch(ctx, admitted.AttemptID, uuid.NewString(), time.Second, admitted.LockVersion); err == nil {
		t.Fatal("superseded worker still dispatched")
	}
	if err := other.AdvanceSourceAPI(ctx, i, key, current.AdmissionKey, current.Deadline); !errors.Is(err, orchestration.ErrSourceAPIBudget) {
		t.Fatal("renewed expired budget", err)
	}
}

func TestCodelistProjectPauseRestart(t *testing.T) {
	if os.Getenv("MCP_TEST_DATABASE_URL") == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx, store, manifest := controlStore(t)
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: uuid.NewString(), ActorType: "HUMAN"}
	key := uuid.NewString()
	args, _ := json.Marshal(map[string]any{"analysisId": key, "codelistProposals": []any{map[string]string{"field": "f1"}}})
	intent, err := store.SourceAPIIntent(ctx, i, key, args)
	if err != nil {
		t.Fatal(err)
	}
	req := controlRequest(manifest, i.TenantID)
	req.Identity = i
	req.BudgetProfile, req.CapabilityID, req.Owner, req.OperationClass, req.IdempotencyKey = "", "ouf.source.api.prepare", "onboarding", "COMMAND", key
	a, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Dispatch(ctx, a.AttemptID, uuid.NewString(), time.Second, a.LockVersion); err != nil {
		t.Fatal(err)
	}
	due := time.Now().Add(2 * time.Hour).Truncate(time.Microsecond)
	if err = store.PauseRowProject(ctx, a.AttemptID, due); err != nil {
		t.Fatal(err)
	}
	other, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	saved, err := other.SourceAPIIntent(ctx, i, key, args)
	if err != nil || !saved.Recoverable || saved.AdmissionKey != key || !saved.NotBefore.Equal(due) || !saved.Deadline.Equal(intent.Deadline) {
		t.Fatal("lost recovery checkpoint", err)
	}
}

// Only an answer that came back and said no counts as a refusal of the owner.
func TestSourceAPIIntentRefused(t *testing.T) {
	if os.Getenv("MCP_TEST_DATABASE_URL") == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx, store, manifest := controlStore(t)
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: uuid.NewString(), ActorType: "HUMAN"}
	for code, refused := range map[string]bool{"SOURCE_API_OWNER_ERROR": true, "SOURCE_UNAVAILABLE": false} {
		key := uuid.NewString()
		read := func() orchestration.SourceAPIIntent {
			t.Helper()
			intent, err := store.SourceAPIIntent(ctx, i, key, json.RawMessage(`{"commandKey":"`+key+`"}`))
			if err != nil {
				t.Fatal(err)
			}
			return intent
		}
		if read().Refused {
			t.Fatal("refused before leaving")
		}
		req := controlRequest(manifest, i.TenantID)
		req.Identity = i
		req.BudgetProfile, req.CapabilityID, req.Owner, req.OperationClass, req.IdempotencyKey = "", "ouf.source.api.prepare", "onboarding", "COMMAND", key
		a, err := store.Reserve(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.Dispatch(ctx, a.AttemptID, uuid.NewString(), time.Second, a.LockVersion); err != nil {
			t.Fatal(err)
		}
		if read().Refused {
			t.Fatal("refused on its way")
		}
		if err = store.Reconcile(ctx, a.AttemptID, orchestration.Cost{ToolCalls: 1}, orchestration.AttemptOutcome{Code: code}); err != nil {
			t.Fatal(err)
		}
		if got := read(); got.Refused != refused || got.Recoverable == refused {
			t.Fatal(code, got.Refused, got.Recoverable)
		}
	}
}

func TestSourceAPITransientReadBudget(t *testing.T) {
	ctx, store, manifest := controlStore(t)
	req := controlRequest(manifest, uuid.NewString())
	req.BudgetProfile, req.CapabilityID = "", "ouf.source.api.bindings.read"
	req.AttemptTimeout = 10 * time.Second
	req.SourceAPIReadKey = hash64("catalogue")
	admission, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Dispatch(ctx, admission.AttemptID, uuid.NewString(), req.AttemptTimeout, admission.LockVersion); err != nil {
		t.Fatal(err)
	}
	b := admission.SourceAPIRead
	b.Schedule(time.Now(), req.AttemptTimeout, &orchestration.Problem{Status: 503, RetryAfter: "23"}, nil)
	if err := store.Reconcile(ctx, admission.AttemptID, orchestration.Cost{ToolCalls: 1}, orchestration.AttemptOutcome{Code: b.Code, SourceAPIRead: b}); err != nil {
		t.Fatal(err)
	}
	other, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	req.IdempotencyKey, req.AttemptID = uuid.NewString(), uuid.New()
	checkBlocked := func(exhausted bool) {
		t.Helper()
		_, err := other.Reserve(ctx, req)
		var budget *orchestration.SourceAPIReadBudget
		if !errors.As(err, &budget) || budget.Exhausted != exhausted {
			t.Fatal("unexpected admission", err)
		}
		var count int
		if err := other.pool.QueryRow(ctx, `select count(*) from ouf_mcp.tool_attempt where tenant_id=$1`, req.Identity.TenantID).Scan(&count); err != nil || count != 1 {
			t.Fatal("created another attempt", count, err)
		}
	}
	checkBlocked(false)
	if _, err := other.pool.Exec(ctx, "update ouf_mcp.source_api_read_budget set exhausted=true where tenant_id=$1", req.Identity.TenantID); err != nil {
		t.Fatal(err)
	}
	checkBlocked(true)
	if _, err := other.pool.Exec(ctx, "update ouf_mcp.source_api_read_budget set exhausted=false,attempts=128,deadline=clock_timestamp()-interval '24 hours',not_before=clock_timestamp() where tenant_id=$1", req.Identity.TenantID); err != nil {
		t.Fatal(err)
	}
	resumed, err := other.Reserve(ctx, req)
	if err != nil || resumed.SourceAPIRead == nil || resumed.SourceAPIRead.Attempts < 128 {
		t.Fatal("late admission", err)
	}
}

func TestSourceAPIReadResumesAfterEvidenceRecovery(t *testing.T) {
	ctx, store, manifest := controlStore(t)
	req := controlRequest(manifest, uuid.NewString())
	req.BudgetProfile, req.CapabilityID = "", "ouf.source.api.bindings.read"
	req.SourceAPIReadKey, req.AttemptTimeout = hash64("catalogue"), 10*time.Second
	req.Maximum.DistinctObjects = 4
	admission, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	backendID := uuid.NewString()
	if err := store.Dispatch(ctx, admission.AttemptID, backendID, req.AttemptTimeout, admission.LockVersion); err != nil {
		t.Fatal(err)
	}
	other, err := Open(ctx, os.Getenv("MCP_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	worker := uuid.NewString()
	afterLease := time.Now().Add(time.Minute)
	claimed, err := other.MarkStaleAndClaim(ctx, afterLease, afterLease.Add(-time.Hour), worker, time.Minute, 100)
	if err != nil || !slices.ContainsFunc(claimed, func(c recovery.Candidate) bool { return c.AttemptID == admission.AttemptID }) {
		t.Fatalf("expired dispatch was not claimed: %v %v", claimed, err)
	}
	req.IdempotencyKey, req.AttemptID = uuid.NewString(), uuid.New()
	var wait *orchestration.SourceAPIReadBudget
	if _, err := other.Reserve(ctx, req); !errors.As(err, &wait) || wait.Exhausted || !wait.NotBefore.After(time.Now()) {
		t.Fatalf("admission while the original outcome was unknown: %v", err)
	}
	if err := other.ApplyOwnerEvidence(ctx, admission.AttemptID, worker, recovery.OwnerEvidence{BackendRequestID: backendID, Outcome: "UNKNOWN"}); err != nil {
		t.Fatal(err)
	}
	if _, err := other.pool.Exec(ctx, "update ouf_mcp.tool_attempt set unknown_since=transaction_timestamp()-interval '2 days' where attempt_id=$1", admission.AttemptID); err != nil {
		t.Fatal(err)
	}
	ingested, err := (evidence.Service{Store: other}).Ingest(ctx, evidence.TrustedIdentity{
		Authenticated: true, ServicePrincipalID: "fixture-owner", BackendOwner: req.Owner,
	}, evidence.Input{
		BackendRequestID: backendID, Kind: "OWNER_RESULT", TerminalState: "SUCCEEDED", OutcomeCode: "SUCCEEDED",
		ResultRef:             "result://gateway/source-api-read",
		ActualDistinctObjects: 1, ObjectHashes: []string{"v1:hmac-sha256:" + strings.Repeat("a", 64)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.ExpireUnknown(ctx, afterLease, afterLease.Add(-36*time.Hour), 100); err != nil {
		t.Fatal(err)
	}
	comp := evidence.CompensationService{Store: other}
	settled, err := comp.Apply(ctx, admission.AttemptID, ingested.EvidenceRef, 0)
	if err != nil || settled.Disposition != "COMPENSATED" || settled.AttemptState != "SUCCEEDED" {
		t.Fatalf("evidence recovery: %+v %v", settled, err)
	}
	resumed, err := other.Reserve(ctx, req)
	if err != nil || resumed.AttemptID != req.AttemptID || resumed.SourceAPIRead == nil || resumed.SourceAPIRead.Attempts != 1 {
		t.Fatalf("same logical read did not get a new budget after success: %+v %v", resumed, err)
	}
	if _, err := comp.Apply(ctx, admission.AttemptID, ingested.EvidenceRef, 0); err != nil {
		t.Fatal(err)
	}
	if err := other.Dispatch(ctx, resumed.AttemptID, uuid.NewString(), req.AttemptTimeout, resumed.LockVersion); err != nil {
		t.Fatalf("replayed evidence invalidated the new active attempt: %v", err)
	}
	if err := other.Reconcile(ctx, resumed.AttemptID, orchestration.Cost{ToolCalls: 1}, orchestration.AttemptOutcome{Success: true, Code: "SUCCEEDED"}); err != nil {
		t.Fatal(err)
	}
}

type apiFaultPort struct{ reply orchestration.GatewayResponse }

func (p apiFaultPort) Execute(context.Context, orchestration.GatewayRequest, time.Duration) (orchestration.GatewayResponse, error) {
	return p.reply, nil
}
func (apiFaultPort) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "test", BundleID: "test", BundleVersion: 1}, nil
}

// A brief fault of the road is never saved as a refusal of the owner.
func TestSourceAPIBriefFaultIsNotARefusal(t *testing.T) {
	if os.Getenv("MCP_TEST_DATABASE_URL") == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx, store, manifest := controlStore(t)
	for status, refused := range map[int]bool{408: false, 425: false, 429: false, 500: false, 503: false, 400: true, 409: true} {
		i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: uuid.NewString(), ActorType: "HUMAN", Delegation: "test"}
		key := uuid.NewString()
		port := apiFaultPort{orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: "OWNER_REQUEST_FAILED"}}}
		s := orchestration.Service{Auth: port, Admission: store, Gateway: port, FingerprintKey: make([]byte, 32)}
		var intent orchestration.SourceAPIIntent
		_, _ = s.Call(ctx, orchestration.Invocation{RowOperation: orchestration.RowPropose, SourceAPIIntent: &intent, Identity: i, CapabilityID: "ouf.source.api.prepare", Owner: "onboarding", OperationClass: "COMMAND",
			GatewayBindingRef: "capability://ouf.source.api.prepare", ManifestChecksum: manifest, Arguments: json.RawMessage(`{"commandKey":"` + key + `"}`), IdempotencyKey: key, CorrelationID: uuid.NewString(),
			Window: time.Minute, Timeout: 10 * time.Second, RetryThreshold: 3, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 65536}})
		got, err := store.SourceAPIIntent(ctx, i, key, nil)
		if err != nil || !got.HasAttempt || got.Refused != refused || got.Recoverable == refused {
			t.Error(status, "attempt", got.HasAttempt, "refused", got.Refused, "recoverable", got.Recoverable, err)
		}
	}
}

// MCP restarted in the middle of a command. When maintenance proves that it
// never left, the command may leave again.
func TestSourceAPICommandAfterRestart(t *testing.T) {
	if os.Getenv("MCP_TEST_DATABASE_URL") == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx, store, manifest := controlStore(t)
	evidence := recovery.OwnerEvidence{Outcome: "NOT_DISPATCHED", OutcomeCode: "OWNER_PROVES_NO_DISPATCH"}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: uuid.NewString(), ActorType: "HUMAN"}
	key := uuid.NewString()
	if _, err := store.SourceAPIIntent(ctx, i, key, json.RawMessage(`{"commandKey":"`+key+`"}`)); err != nil {
		t.Fatal(err)
	}
	req := controlRequest(manifest, i.TenantID)
	req.Identity, req.Maximum.DistinctObjects = i, 0
	req.BudgetProfile, req.CapabilityID, req.Owner, req.OperationClass, req.IdempotencyKey = "", "ouf.source.api.prepare", "onboarding", "COMMAND", key
	a, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	evidence.BackendRequestID = uuid.NewString()
	if err = store.Dispatch(ctx, a.AttemptID, evidence.BackendRequestID, time.Second, a.LockVersion); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Minute)
	if _, err = store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "restart", time.Minute, 500); err != nil {
		t.Fatal(err)
	}
	if got, err := store.SourceAPIIntent(ctx, i, key, nil); err != nil || got.Recoverable || got.Refused {
		t.Fatal("closed before the evidence", got, err)
	}
	if err = store.ApplyOwnerEvidence(ctx, a.AttemptID, "restart", evidence); err != nil {
		t.Fatal(err)
	}
	if got, err := store.SourceAPIIntent(ctx, i, key, nil); err != nil || !got.Recoverable || got.Refused {
		t.Error("refused", got.Refused, "recoverable", got.Recoverable, err)
	}
	if err = store.AdvanceSourceAPI(ctx, i, key, key, time.Now()); err != nil {
		t.Error(err)
	}
}

func TestUnresolvedSourceReadKeepsFloorAndFencesLateWorker(t *testing.T) {
	ctx, s, m := controlStore(t)
	req := controlRequest(m, uuid.NewString())
	req.BudgetProfile, req.CapabilityID, req.OperationClass = "", "ouf.source.api.bindings.read", "READ"
	req.SourceAPIReadKey, req.AttemptTimeout = hash64("restart"), 10*time.Second
	a, err := s.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	backend, worker := uuid.NewString(), uuid.NewString()
	if err = s.Dispatch(ctx, a.AttemptID, backend, req.AttemptTimeout, a.LockVersion); err != nil {
		t.Fatal(err)
	}
	req.IdempotencyKey, req.AttemptID = uuid.NewString(), uuid.New()
	var wait *orchestration.SourceAPIReadBudget
	if _, err = s.Reserve(ctx, req); !errors.As(err, &wait) || wait.Exhausted || !wait.NotBefore.After(time.Now()) {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Minute)
	if _, err = s.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), worker, time.Minute, 100); err != nil {
		t.Fatal(err)
	}
	floor := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Second)
	if _, err = s.pool.Exec(ctx, "update ouf_mcp.source_api_read_budget set not_before=$2 where active_attempt=$1", a.AttemptID, floor); err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyOwnerEvidence(ctx, a.AttemptID, worker, recovery.OwnerEvidence{BackendRequestID: backend, Outcome: "UNRESOLVED", OutcomeCode: recovery.ErrRouteUnavailable.Error()}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Reserve(ctx, req); !errors.As(err, &wait) || !wait.NotBefore.Equal(floor) || wait.Attempts != 1 {
		t.Fatal(err, wait)
	}
	if _, err = s.pool.Exec(ctx, "update ouf_mcp.source_api_read_budget set not_before=clock_timestamp() where recovered_attempt=$1 and active_attempt is null", a.AttemptID); err != nil {
		t.Fatal(err)
	}
	b, err := s.Reserve(ctx, req)
	if err != nil || b.SourceAPIRead.Attempts != 2 {
		t.Fatal(err, b)
	}
	if err = s.Reconcile(ctx, a.AttemptID, orchestration.Cost{}, orchestration.AttemptOutcome{Success: true}); !errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) {
		t.Fatal(err)
	}
	var active uuid.UUID
	if err = s.pool.QueryRow(ctx, "select active_attempt from ouf_mcp.source_api_read_budget where tenant_id=$1", req.Identity.TenantID).Scan(&active); err != nil || active != b.AttemptID {
		t.Fatal(err, active)
	}
}
