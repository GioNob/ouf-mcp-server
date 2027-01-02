package postgres

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
)

func TestDebtAdmissionReadsActiveDebt(t *testing.T) {
	s, ctx, checksum := concurrencyFixture(t)
	tenant := "tenant-debt-" + uuid.NewString()
	seed := concurrencyRequest(checksum, tenant, "v1:hmac-sha256:"+fmt.Sprintf("%064x", 21))
	seed.RetryThreshold = 2
	reserved, err := s.Reserve(ctx, seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Dispatch(ctx, reserved.AttemptID, "backend-"+uuid.NewString(), -time.Second, reserved.LockVersion); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	claimed, err := s.MarkStaleAndClaim(ctx, now, now.Add(-time.Minute), "worker", time.Minute, 1000)
	// Other tests leave their own unanswered attempts in the same database.
	mine := slices.ContainsFunc(claimed, func(c recovery.Candidate) bool { return c.AttemptID == reserved.AttemptID })
	if err != nil || !mine {
		t.Fatalf("claim=%v err=%v", claimed, err)
	}
	var windowID uuid.UUID
	if err := s.Pool().QueryRow(ctx, `select budget_window_id from ouf_mcp.attempt_admission_context where attempt_id=$1`, reserved.AttemptID).Scan(&windowID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `update ouf_mcp.budget_window set current_unresolved_object_debt_total=0 where budget_window_id=$1`, windowID); err != nil {
		t.Fatal(err)
	}

	candidate := concurrencyRequest(checksum, tenant, "v1:hmac-sha256:"+fmt.Sprintf("%064x", 22))
	candidate.RetryThreshold = 1
	candidate.Maximum.DistinctObjects = 199 // With a debt of two it passes the 200 of the window.
	if _, err := s.Reserve(ctx, candidate); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("expected budget exhaustion from ACTIVE debt, got %v", err)
	}
}
