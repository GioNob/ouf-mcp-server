package postgres

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVControlTwoFilesSameMinute(t *testing.T) {
	ctx, s, manifest := controlStore(t)
	for _, full := range []bool{false, true} {
		tenant := uuid.NewString()
		ordinary := func() error {
			req := controlRequest(manifest, tenant)
			req.BudgetProfile = ""
			req.Owner, req.CapabilityID = "onboarding", "ouf.managed-source.onboarding.read"
			req.Maximum = orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 1 << 20}
			d, err := s.Reserve(ctx, req)
			if err != nil {
				return err
			}
			return settleControlAdmission(ctx, s, d)
		}
		for range 14 {
			if err := ordinary(); err != nil {
				t.Fatal(err)
			}
		}
		if full {
			if err := ordinary(); err != nil {
				t.Fatal(err)
			}
			if err := ordinary(); !errors.Is(err, ErrBudgetExhausted) {
				t.Fatal("ordinary not full", err)
			}
		}
		read := func(file string, op orchestration.RowOperation) error {
			req := controlRequest(manifest, tenant)
			req.BudgetProfile = orchestration.CSVControlBudgetProfile
			req.ServerCheck, req.StatusRead, req.RowOperation = true, true, op
			req.Owner, req.CapabilityID = "onboarding", "ouf.managed-source.onboarding.read"
			req.Maximum = orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 2 << 20}
			if op == orchestration.RowPin {
				req.CapabilityID = "ouf.onboarding.row-model.pin.read"
			}
			if op == 0 {
				req.Maximum.ResultBytes = 1 << 20
			}
			req.SemanticFingerprint = hash64(fmt.Sprintf("%s:%d", file, op))
			d, err := s.Reserve(ctx, req)
			if err != nil {
				return err
			}
			if err = s.Dispatch(ctx, d.AttemptID, uuid.NewString(), time.Second, d.LockVersion); err != nil {
				return err
			}
			return s.Reconcile(ctx, d.AttemptID, req.Maximum, orchestration.AttemptOutcome{Success: true, Code: "OK"})
		}
		const pin, practice = orchestration.RowPin, 0
		for _, file := range []string{"first", "second"} {
			for _, op := range []orchestration.RowOperation{
				pin, practice, // opening
				pin, pin, practice, // terms and READY
				pin, orchestration.RowReconcile, // delivery with an uncertain receipt
				practice, orchestration.RowRead, pin, practice, // verification and PASS
				practice, pin, practice, // review and refresh
			} {
				if err := read(file, op); err != nil {
					t.Fatal(file, op, err)
				}
			}
		}
		var e *orchestration.WindowBudgetExhaustedError
		if err := read("second", pin); !errors.As(err, &e) || e.Dimension != "TOOL_CALLS" {
			t.Fatal("CSV limit", err)
		}
		if !full {
			if err := ordinary(); err != nil {
				t.Fatal("CSV blocked ordinary", err)
			}
		}
		if err := ordinary(); !errors.Is(err, ErrBudgetExhausted) {
			t.Fatal("ordinary limit changed", err)
		}
		var got orchestration.Cost
		err := s.Pool().QueryRow(ctx, `select consumed_tool_calls,consumed_result_bytes,consumed_distinct_objects from ouf_mcp.budget_window where tenant_id=$1 and policy_ref=$2`, tenant, manifest+":"+orchestration.CSVControlBudgetProfile).Scan(&got.ToolCalls, &got.ResultBytes, &got.DistinctObjects)
		if err != nil || got != (orchestration.Cost{ToolCalls: 28, ResultBytes: 44 << 20, DistinctObjects: 28}) {
			t.Fatal(got, err)
		}
	}
}
