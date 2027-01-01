package postgres

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/evidence"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
)

func TestLostReplyMaintenance(t *testing.T) {
	for _, tc := range []struct {
		class, cap   string
		objects      int64
		missingRoute bool
	}{
		{"READ", "ouf.semantic.discovery.assess", 2, true},
		{"SEARCH", "urban.object.related_search", 0, false},
		{"COMMAND", "ouf.semantic.discovery.adopt", 2, true},
		{"COMMAND", "ouf.semantic.propose", 0, true},
	} {
		t.Run(tc.class, func(t *testing.T) {
			s, ctx, sum := concurrencyFixture(t)
			req := concurrencyRequest(sum, uuid.NewString(), "v1:hmac-sha256:"+hash64(uuid.NewString()))
			req.OperationClass, req.CapabilityID, req.Maximum.DistinctObjects = tc.class, tc.cap, tc.objects
			if tc.class != "SEARCH" {
				req.Owner = "semantic"
			}
			a, err := s.Reserve(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			id, backend := a.AttemptID, uuid.NewString()
			if err = s.Dispatch(ctx, id, backend, -time.Minute, a.LockVersion); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Microsecond)
			if c, e := s.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "first", time.Minute, 1); e != nil || len(c) != 1 {
				t.Fatal(c, e)
			}
			if tc.missingRoute {
				if err = s.ApplyOwnerEvidence(ctx, id, "first", recovery.OwnerEvidence{BackendRequestID: backend, Outcome: "UNRESOLVED", OutcomeCode: recovery.ErrRouteUnavailable.Error()}); err != nil {
					t.Fatal(err)
				}
			}
			status := func(want string, action bool) {
				t.Helper()
				raw, e := s.SystemStatus(ctx, req.Identity)
				var v selfStatus
				if e != nil || json.Unmarshal(raw, &v) != nil || v.Status != want || v.ActionRequired != action || (want != "HEALTHY" && v.RecoveryReason == "") || (want == "RECOVERING" && (v.AutoCloseAt == nil || !v.AutoCloseAt.Equal(now.Add(10*time.Minute)))) {
					t.Fatalf("%s %v", raw, e)
				}
			}
			write := tc.class == "COMMAND"
			if write {
				status("DEGRADED", true)
			} else {
				status("RECOVERING", false)
			}
			if n, e := s.CloseLostReads(ctx, now.Add(10*time.Minute-time.Microsecond), 1); n != 0 || e != nil {
				t.Fatal(n, e)
			}
			after := now.Add(10 * time.Minute)
			done := make(chan int, 2)
			for range 2 {
				go func() {
					n, e := s.CloseLostReads(ctx, after, 1)
					if e != nil {
						t.Error(e)
					}
					done <- n
				}()
			}
			total := <-done + <-done
			if n, e := s.CloseLostReads(ctx, after, 1); n != 0 || e != nil {
				t.Fatal(n, e)
			}
			if write {
				if total != 0 {
					t.Fatal(total)
				}
				status("DEGRADED", true)
				var held bool
				if err = s.pool.QueryRow(ctx, `select a.state='UNRESOLVED' and coalesce(d.debt_amount,0)=$2 and g.blocking_attempts=1
				 from ouf_mcp.tool_attempt a left join ouf_mcp.budget_object_debt d on d.attempt_id=a.attempt_id and d.debt_state='ACTIVE'
				 join ouf_mcp.attempt_admission_context x on x.attempt_id=a.attempt_id join ouf_mcp.retry_guard g using(equivalence_group_id)
				 where a.attempt_id=$1`, id, tc.objects).Scan(&held); err != nil || !held {
					t.Fatal("command fence", err)
				}
				receipt, e := (evidence.Service{Store: s}).Ingest(ctx, evidence.TrustedIdentity{Authenticated: true, ServicePrincipalID: "owner", BackendOwner: req.Owner}, evidence.Input{ClaimedOwner: req.Owner, BackendRequestID: backend, Kind: "OWNER_RESULT", TerminalState: "SUCCEEDED", OutcomeCode: "SUCCEEDED", ResultRef: "result://owner/command"})
				if e != nil {
					t.Fatal(e)
				}
				if r, e := s.LateCompensate(ctx, id, receipt.EvidenceRef, 0); e != nil || r.AttemptState != "SUCCEEDED" {
					t.Fatal(r, e)
				}
				status("HEALTHY", false)
				return
			}
			if total != 1 {
				t.Fatal(total)
			}
			status("HEALTHY", false)
			if err = s.ApplyOwnerEvidence(ctx, id, "first", recovery.OwnerEvidence{BackendRequestID: backend, Outcome: "SUCCEEDED"}); err != nil {
				t.Fatal(err)
			}
			if err = s.Reconcile(ctx, id, req.Maximum, orchestration.AttemptOutcome{Success: true}); err != nil {
				t.Fatal(err)
			}
			ingress := evidence.Service{Store: s}
			received, e := ingress.Ingest(ctx, evidence.TrustedIdentity{Authenticated: true, ServicePrincipalID: "owner", BackendOwner: req.Owner}, evidence.Input{ClaimedOwner: req.Owner, BackendRequestID: backend, Kind: "OWNER_RESULT", TerminalState: "SUCCEEDED", OutcomeCode: "SUCCEEDED", ResultRef: "result://owner/read", ObjectHashes: []string{}})
			if e != nil {
				t.Fatal(e)
			}
			if r, e := s.LateCompensate(ctx, id, received.EvidenceRef, 0); e != nil || r.Disposition != "IDEMPOTENT_REPLAY" {
				t.Fatal(r, e)
			}
			status("HEALTHY", false)
			var ok bool
			err = s.pool.QueryRow(ctx, `select a.state='FAILED' and a.outcome_code='READ_RESPONSE_LOST_NO_CHANGE'
 and r.state='RECONCILED' and c.state='COMPLETED' and g.blocking_attempts=0
 and w.reserved_tool_calls=0 and w.reserved_result_bytes=0 and w.reserved_distinct_objects=0
 and w.consumed_tool_calls=1 and w.consumed_result_bytes=1024 and w.consumed_distinct_objects=$2
 and w.current_unresolved_object_debt_total=0
 from ouf_mcp.tool_attempt a join ouf_mcp.budget_reservation r using(attempt_id)
 join ouf_mcp.idempotency_claim c using(attempt_id)
 join ouf_mcp.attempt_admission_context x on x.attempt_id=a.attempt_id
 join ouf_mcp.retry_guard g using(equivalence_group_id)
 join ouf_mcp.budget_window w on w.budget_window_id=x.budget_window_id where a.attempt_id=$1`, id, tc.objects).Scan(&ok)
			if err != nil || !ok {
				t.Fatal("window not settled once", err)
			}
			// Age this isolated fixture and use the real retention procedures.
			var window uuid.UUID
			if err = s.pool.QueryRow(ctx, `update ouf_mcp.budget_window set window_start=transaction_timestamp()-interval '2 days',
			 window_end=transaction_timestamp()-interval '1 day' where tenant_id=$1 returning budget_window_id`, req.Identity.TenantID).Scan(&window); err != nil {
				t.Fatal(err)
			}
			if _, err = s.pool.Exec(ctx, `update ouf_mcp.tool_attempt set completed_at=transaction_timestamp()-interval '1 second' where attempt_id=$1`, id); err != nil {
				t.Fatal(err)
			}
			for _, q := range []string{
				`select ouf_mcp.purge_audit_events(transaction_timestamp()-interval '1 microsecond',100)`,
				`select ouf_mcp.purge_terminal_attempt_graph(transaction_timestamp()-interval '1 microsecond',100)`,
			} {
				if _, err = s.pool.Exec(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			if err = s.pool.QueryRow(ctx, `select not exists(select from ouf_mcp.budget_window where budget_window_id=$1)`, window).Scan(&ok); err != nil || !ok {
				t.Fatal("retained window", err)
			}
		})
	}
}
