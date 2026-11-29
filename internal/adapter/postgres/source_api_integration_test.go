package postgres

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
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
	for _, change := range []string{
		"attempts=128,not_before=clock_timestamp()",
		"exhausted=false,attempts=2,deadline=clock_timestamp()+interval '1 second'",
		"exhausted=false,attempts=2,deadline=clock_timestamp()-interval '1 second'",
		"exhausted=true,deadline=clock_timestamp()+interval '2 hours'",
	} {
		if _, err := other.pool.Exec(ctx, "update ouf_mcp.source_api_read_budget set "+change+" where tenant_id=$1", req.Identity.TenantID); err != nil {
			t.Fatal(err)
		}
		checkBlocked(true)
	}
}
