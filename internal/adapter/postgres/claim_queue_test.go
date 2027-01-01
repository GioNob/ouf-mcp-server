package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/recovery"
	"github.com/google/uuid"
)

func interruptedClaim(t *testing.T, ctx context.Context, store *Store, id string, now time.Time) {
	t.Helper()
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_failures=1,
		claim_started=$2,claim_after=$3,claim_reason=$4 where analysis_id=$1`, id, now.Add(-25*time.Hour), now.Add(-time.Hour), orchestration.StoreUnavailable); err != nil {
		t.Fatal(err)
	}
}

func requireClearedClaim(t *testing.T, ctx context.Context, store *Store, id string) {
	t.Helper()
	var cleared bool
	if err := store.pool.QueryRow(ctx, `select claim_failures=0 and claim_started is null and claim_after is null and claim_reason=''
		from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, id).Scan(&cleared); err != nil || !cleared {
		t.Fatal("claim not reset", err)
	}
}

func TestClaimAfterLongDowntime(t *testing.T) {
	for _, queue := range []string{"table", "review", "invalid"} {
		t.Run(queue, func(t *testing.T) {
			ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
			now := time.Now().UTC().Add(time.Second)
			interruptedClaim(t, ctx, store, id, now)
			if queue == "table" {
				// Even a partial checkpoint with only the old clock and count
				// must be cleared on success.
				if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_reason='',claim_after=null where analysis_id=$1`, id); err != nil {
					t.Fatal(err)
				}
			}
			if queue == "review" {
				if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='SUBMITTED',review_actor_service=$2,
				  semantic_work='{"stage":"SUBMIT"}',semantic_due=clock_timestamp() where analysis_id=$1`, id, scope.Service); err != nil {
					t.Fatal(err)
				}
				if job, err := store.ClaimTableReviewEffect(ctx, scope, id, sum, now); err != nil || job.Fence == "" {
					t.Fatal("lost review", err)
				}
			} else {
				if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',due_at=clock_timestamp(),
				  row_work=case when $2 then '{"attempts":"bad"}'::jsonb else row_work end where analysis_id=$1`, id, queue == "invalid"); err != nil {
					t.Fatal(err)
				}
				if job, err := store.ClaimTableWork(ctx, sum, now, 1); err != nil || (job.Fence != "") != (queue == "table") {
					t.Fatal("table claim", err)
				}
				if queue == "invalid" {
					var reason string
					if err := store.pool.QueryRow(ctx, `select reason_code from ouf_mcp.analysis_table_draft where analysis_id=$1 and phase='BLOCKED'`, id).Scan(&reason); err != nil || reason != analysis.TableErrorCode(analysis.ErrProfile) {
						t.Fatal("wrong hold", reason, err)
					}
				}
			}
			requireClearedClaim(t, ctx, store, id)
		})
	}
}

func TestReviewClaimSkipsUnreadableEffect(t *testing.T) {
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='SUBMITTED',review_actor_service=$2,
		semantic_work='{"stage":"COLLECT"}',semantic_due=clock_timestamp(),semantic_required=2 where analysis_id=$1`, id, scope.Service); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set effect_due=statement_timestamp(),
		effect=case when ordinal=0 then '{"attempts":"bad"}'::jsonb else '{"stage":"ADOPT"}'::jsonb end
		where analysis_id=$1 and ordinal in (0,1)`, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	if job, err := store.ClaimTableReviewEffect(ctx, scope, id, sum, now); err != nil || job.Fence != "" {
		t.Fatal("broken effect claimed", err)
	}
	job, err := store.ClaimTableReviewEffect(ctx, scope, id, sum, now)
	if err != nil || job.Fence == "" || job.Ordinal != 1 {
		t.Fatal("lost sibling", err)
	}
	job.Effect.Stage, job.Effect.BatchID = "DONE", uuid.NewString()
	if err = store.FinishTableReviewEffect(ctx, job, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint}), now); err != nil {
		t.Fatal(err)
	}
	var held bool
	if err = store.pool.QueryRow(ctx, `select semantic_due is null and reason_code='ANALYSIS_CHECKPOINT_INVALID'
		and semantic_work->>'stage'='COLLECT' and effect->>'attempts'='bad'
		from ouf_mcp.analysis_table_draft join ouf_mcp.analysis_table_item using(analysis_id)
		where analysis_id=$1 and ordinal=0`, id).Scan(&held); err != nil || !held {
		t.Fatal("partial review submitted or evidence lost", err)
	}
}

func TestReviewClaimRepairsEmptyClock(t *testing.T) {
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='SUBMITTED',review_actor_service=$2,
		semantic_work='{"stage":"COLLECT"}',semantic_due=clock_timestamp()-interval '1 minute' where analysis_id=$1`, id, scope.Service); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set effect_due=$2 where analysis_id=$1 and ordinal=1`, id, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	for _, future := range []bool{true, false} {
		if !future {
			if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set effect_due=null where analysis_id=$1`, id); err != nil {
				t.Fatal(err)
			}
			now = now.Add(2 * time.Hour)
		}
		if job, err := store.ClaimTableReviewEffect(ctx, scope, id, sum, now); err != nil || job.Fence != "" {
			t.Fatal("empty review claim", err)
		}
		var due *time.Time
		var reason string
		if err := store.pool.QueryRow(ctx, `select semantic_due,reason_code from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&due, &reason); err != nil ||
			future && (due == nil || !due.After(now) || reason != "") || !future && (due != nil || reason == "") {
			t.Fatal("stale review", due, reason, err)
		}
	}
}

func TestTableLostLeaseYieldsToReadyDraft(t *testing.T) {
	ctx, store, scope, sum, id, _, _, start := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',due_at=clock_timestamp()-interval '1 hour' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	old, err := store.ClaimTableWork(ctx, sum, now, 1)
	if err != nil || old.Start.ID != id {
		t.Fatal("initial lease", err)
	}
	profile := start.Profile
	profile.AssetID, profile.ProfileID = uuid.NewString(), uuid.NewString()
	other, _ := seedActiveTableDraft(t, ctx, store, scope, profile, sum)
	job, err := store.ClaimTableWork(ctx, sum, old.Lease.Add(time.Second), 1)
	if err != nil || job.Start.ID != other.ID {
		t.Fatal("abandoned lease starved ready draft", err)
	}
}

func TestTableBrokenColumnKeepsSiblingReady(t *testing.T) {
	ctx, store, _, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set
		work=case when ordinal=0 then '{"attempts":"bad"}'::jsonb else '{"stage":"PUBLISHED"}'::jsonb end,
		due_at=case when ordinal<2 then clock_timestamp()-interval '1 hour' end where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DISCOVERY',pending=2,due_at=clock_timestamp()-interval '1 hour' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	if job, err := store.ClaimTableWork(ctx, sum, now, 2); err != nil || job.Fence != "" {
		t.Fatal("isolate", err)
	}
	job, err := store.ClaimTableWork(ctx, sum, now, 2)
	if err != nil || len(job.Columns) != 1 || job.Columns[0].Ordinal != 1 {
		t.Fatal("sibling lost", err)
	}
	if err = store.FinishTableWork(ctx, job, []analysis.TableWorkResult{{Ordinal: 1, Disposition: analysis.TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}}}, now); err != nil {
		t.Fatal(err)
	}
	var safe bool
	if err = store.pool.QueryRow(ctx, `select d.phase='BLOCKED' and d.due_at is null and d.reason_code='ANALYSIS_CHECKPOINT_INVALID'
		and i.work->>'attempts'='bad' from ouf_mcp.analysis_table_draft d join ouf_mcp.analysis_table_item i using(analysis_id)
		where d.analysis_id=$1 and ordinal=0`, id).Scan(&safe); err != nil || !safe {
		t.Fatal("lost evidence or false completion", err)
	}
}

func TestTableClaimTransientBackoffAndResume(t *testing.T) {
	ctx, store, _, sum, id, _, _, _ := csvDraftFixture(t, true, true)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='ROW_CLASSES',due_at=clock_timestamp() where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	// Fail the claim after reading the draft. The failing statement aborts
	// its subtransaction, so the retry checkpoint needs the outer lock.
	if _, err := store.pool.Exec(ctx, `create function ouf_mcp.fail_lease() returns trigger language plpgsql as $$
	begin raise exception 'unavailable' using errcode='55P03'; end; $$;
	create trigger fail_lease before update of lease_until on ouf_mcp.analysis_table_draft
	for each row when (new.lease_until is not null) execute function ouf_mcp.fail_lease()`); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second).Truncate(time.Microsecond)
	for n, delay := range []time.Duration{5 * time.Second, 15 * time.Second} {
		if job, err := store.ClaimTableWork(ctx, sum, now, 1); err != nil || job.Fence != "" {
			t.Fatal("failed claim", err)
		}
		var due time.Time
		var reason string
		if err := store.pool.QueryRow(ctx, `select claim_after,claim_reason from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, id).Scan(&due, &reason); err != nil || reason == "" || due.Sub(now) < delay || due.Sub(now) > delay*6/5 {
			t.Fatal(n, due.Sub(now), reason, err)
		}
		now = due
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_failures=128,claim_started=$2 where analysis_id=$1`, id, now.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	window := now.Add(-48 * time.Hour)
	for range 2 {
		if job, err := store.ClaimTableWork(ctx, sum, now, 1); err != nil || job.Fence != "" {
			t.Fatal("saturated claim", err)
		}
		var due time.Time
		if err := store.pool.QueryRow(ctx, `select claim_after from ouf_mcp.analysis_batch_mandate where analysis_id=$1 and claim_reason=$2 and claim_started=$3 and claim_failures=128`, id, orchestration.StoreUnavailable, window).Scan(&due); err != nil || due.Sub(now) != 15*time.Minute {
			t.Fatal("lost backoff", err)
		}
		now = due
	}
	if _, err := store.pool.Exec(ctx, `drop trigger fail_lease on ouf_mcp.analysis_table_draft`); err != nil {
		t.Fatal(err)
	}
	if job, err := store.ClaimTableWork(ctx, sum, now.Add(-time.Millisecond), 1); err != nil || job.Fence != "" {
		t.Fatal("early retry", err)
	}
	if job, err := store.ClaimTableWork(ctx, sum, now, 1); err != nil || job.Start.ID != id || job.Fence == "" {
		t.Fatal("lost draft", err)
	}
}

func TestBatchUnreadableColumnIsIsolated(t *testing.T) {
	ctx, admin, scope, profile, snap := analysisFixture(t, 3)
	sum, _ := snap.Checksum()
	store, _ := isolatedTableDraftStore(t, ctx, admin, snap, sum)
	start := analysis.BatchStart{Profile: profile, ID: analysis.BatchAnalysisID(scope, profile, "")}
	saveBatchFixturePreview(t, ctx, store, scope, sum, start)
	if _, err := store.SaveBatchStart(ctx, scope, sum, uuid.NewString(), analysis.Digest(profile), start); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_column set metadata=metadata||'{"frameRestarts":"bad"}' where analysis_id=$1 and ordinal=0`, start.ID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	job, err := store.ClaimBatchWork(ctx, scope, start.ID, sum, "", now, 3)
	if err != nil || len(job.Columns) != 3 {
		t.Fatal("broken metadata blocked the batch", err)
	}
	if !job.Columns[0].InvalidCheckpoint || job.Columns[1].InvalidCheckpoint || job.Columns[2].InvalidCheckpoint {
		t.Fatal("wrong isolation")
	}
}

func TestMandatedBatchSkipsBrokenHead(t *testing.T) {
	ctx, admin, scope, profile, snapshot := analysisFixture(t, 3)
	sum, _ := snapshot.Checksum()
	store, _ := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
	seed := func() string {
		profile.ProfileID, profile.AssetID = uuid.NewString(), uuid.NewString()
		start := analysis.BatchStart{Profile: profile, Epoch: strings.Repeat("a", 64)}
		start.ID = start.StartID(scope)
		saveBatchFixturePreview(t, ctx, store, scope, sum, start)
		m := analysis.BatchMandate{StartRef: uuid.NewString(), CommandKey: uuid.NewString(), Generation: 1, StartBinding: "fixture"}
		if _, err := store.SaveBatchMandateStart(ctx, scope, sum, m.CommandKey, analysis.Digest(profile), start, m); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set state='REVOKED',reason_code='MANDATE_REVOKED',control_due=null,control_fence=null where analysis_id=$1`, start.ID); err != nil {
			t.Fatal(err)
		}
		return start.ID
	}
	bad, good := seed(), seed()
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=profile-'profileId' where analysis_id=$1`, bad); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_column set due_at=clock_timestamp()-interval '1 hour' where analysis_id=$1`, bad); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	for _, want := range []string{bad, good} {
		interruptedClaim(t, ctx, store, want, now)
		if want == good {
			if status, err := store.ReadBatch(ctx, scope, good, sum, nil); err != nil || status.Phase != "RUNNING" || status.Reason != orchestration.StoreUnavailable || status.NotBefore.IsZero() {
				t.Fatal("invisible pause", status.Reason, err)
			}
		}
		got, id, err := store.NextMandatedBatch(ctx, now)
		if err != nil || got != scope || id != want {
			t.Fatal("wrong head", id, err)
		}
		work, err := store.ClaimMandatedBatch(ctx, scope, id, sum, now, 1)
		if err != nil || (len(work.Columns) == 1) != (want == good) {
			t.Fatal("claim", err)
		}
	}
	requireClearedClaim(t, ctx, store, good)
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set claim_reason='ANALYSIS_CHECKPOINT_INVALID',claim_after=null where analysis_id=$1`, good); err != nil {
		t.Fatal(err)
	}
	if status, err := store.ReadBatch(ctx, scope, good, sum, nil); err != nil || status.Phase != "BLOCKED" || status.Reason != "ANALYSIS_CHECKPOINT_INVALID" || status.Mandate.Reason != "MANDATE_REVOKED" {
		t.Fatal("invisible hold", status.Reason, err)
	}
	var held bool
	if err := store.pool.QueryRow(ctx, `select claim_reason<>'' and claim_after is null and state='REVOKED' and reason_code='MANDATE_REVOKED' from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, bad).Scan(&held); err != nil || !held {
		t.Fatal("missing hold", err)
	}
}

type resumedOwner struct {
	before  func()
	calls   int
	outcome string
}

func (o *resumedOwner) QueryOutcome(_ context.Context, q recovery.OwnerQuery) (recovery.OwnerEvidence, error) {
	if o.before != nil {
		o.before()
	}
	o.calls++
	if o.outcome == "unavailable" {
		return recovery.OwnerEvidence{}, context.DeadlineExceeded
	}
	return recovery.OwnerEvidence{BackendRequestID: q.BackendRequestID, Outcome: o.outcome, OutcomeCode: o.outcome, ActualToolCalls: 1}, nil
}

func TestRecoveryReadsAfterDowntime(t *testing.T) {
	for _, tc := range []struct {
		name           string
		hold           time.Duration
		outcome, state string
	}{
		{"success", 24 * time.Hour, "SUCCEEDED", "SUCCEEDED"},
		{"read-before-deadline", 24 * time.Hour, "SUCCEEDED", "SUCCEEDED"},
		{"longer", 48 * time.Hour, "UNKNOWN", "UNKNOWN"},
		{"shorter", time.Hour, "UNKNOWN", "UNKNOWN"},
		{"offline", time.Hour, "unavailable", "UNKNOWN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, admin, _, _, snap := analysisFixture(t, 3)
			sum, _ := snap.Checksum()
			store, _ := isolatedTableDraftStore(t, ctx, admin, snap, sum)
			req := concurrencyRequest(sum, uuid.NewString(), "v1:hmac-sha256:"+hash64(uuid.NewString()))
			age := 48 * time.Hour
			if tc.name == "read-before-deadline" {
				age = 5 * time.Minute
			} else {
				req.OperationClass, req.CapabilityID = "COMMAND", "urban.merge.confirm"
			}
			req.Maximum.DistinctObjects = 0
			a, err := store.Reserve(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			backend := uuid.NewString()
			if err = store.Dispatch(ctx, a.AttemptID, backend, -time.Second, a.LockVersion); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Microsecond)
			if _, err = store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "lost", time.Minute, 1); err != nil {
				t.Fatal(err)
			}
			if _, err = store.pool.Exec(ctx, `update ouf_mcp.tool_attempt set unknown_since=$2,recovery_attempts=0,
				recovery_after=null,recovery_reason='',recovery_owner=null,recovery_lease_until=null where attempt_id=$1`, a.AttemptID, now.Add(-age)); err != nil {
				t.Fatal(err)
			}
			if n, err := store.ExpireUnknown(ctx, now, now.Add(-tc.hold), 1); err != nil || n != 0 {
				t.Errorf("expired before any lookup: %d %v", n, err)
			}
			owner := &resumedOwner{outcome: tc.outcome}
			svc := recovery.Service{Store: store, Owner: owner, WorkerID: "resume", Lease: time.Minute, AdmissionGrace: time.Minute, MaxUnknownHold: tc.hold, Batch: 1}
			result, err := svc.RunOnce(ctx, now)
			if err != nil || owner.calls != 1 || (result.Reconciled == 1) != (tc.state == "SUCCEEDED") || (result.Unresolved == 1) != (tc.state == "UNRESOLVED") {
				t.Fatal("resume", result, owner.calls, err)
			}
			var state string
			if err = store.pool.QueryRow(ctx, `select state from ouf_mcp.tool_attempt where attempt_id=$1 and backend_request_id=$2 and recovery_attempts=1`, a.AttemptID, backend).Scan(&state); err != nil || state != tc.state {
				t.Fatal(state, err)
			}
			if _, err = svc.RunOnce(ctx, now.Add(time.Second)); err != nil || owner.calls != 1 {
				t.Fatal("repeated lookup", err)
			}
		})
	}
}

func TestRecoveryChargesOnlyStartedLookups(t *testing.T) {
	ctx, admin, _, _, snap := analysisFixture(t, 3)
	sum, _ := snap.Checksum()
	store, _ := isolatedTableDraftStore(t, ctx, admin, snap, sum)
	var ids []uuid.UUID
	for range 2 {
		req := concurrencyRequest(sum, uuid.NewString(), "v1:hmac-sha256:"+hash64(uuid.NewString()))
		req.OperationClass, req.CapabilityID, req.Maximum.DistinctObjects = "COMMAND", "urban.merge.confirm", 0
		a, err := store.Reserve(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.Dispatch(ctx, a.AttemptID, uuid.NewString(), -time.Second, a.LockVersion); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, a.AttemptID)
	}
	owner := &resumedOwner{outcome: "UNKNOWN"}
	owner.before = func() {
		var charged int
		if err := store.pool.QueryRow(ctx, `select sum(recovery_attempts) from ouf_mcp.tool_attempt where attempt_id=any($1::uuid[])`, ids).Scan(&charged); err != nil || charged != owner.calls+1 {
			t.Fatal(charged, owner.calls, err)
		}
	}
	svc := recovery.Service{Store: store, Owner: owner, WorkerID: "resume", Lease: time.Minute, AdmissionGrace: time.Minute, MaxUnknownHold: time.Hour, Batch: 2}
	if got, err := svc.RunOnce(ctx, time.Now()); err != nil || got.StillUnknown != 2 {
		t.Fatal(got, err)
	}
}

func TestRecoveryQueueBackoff(t *testing.T) {
	ctx, admin, _, _, snapshot := analysisFixture(t, 3)
	sum, _ := snapshot.Checksum()
	store, _ := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
	seed := func() uuid.UUID {
		req := concurrencyRequest(sum, uuid.NewString(), "v1:hmac-sha256:"+hash64(uuid.NewString()))
		a, err := store.Reserve(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.Dispatch(ctx, a.AttemptID, uuid.NewString(), -time.Second, a.LockVersion); err != nil {
			t.Fatal(err)
		}
		return a.AttemptID
	}
	broken := seed()
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.tool_attempt set backend_request_id=null where attempt_id=$1`, broken); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second).Truncate(time.Microsecond)
	if jobs, err := store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "worker", time.Minute, 1); err != nil || len(jobs) != 0 {
		t.Fatal("missing recovery identity", err)
	}
	var held bool
	if err := store.pool.QueryRow(ctx, `select state='UNKNOWN' and recovery_reason='INVALID_RECOVERY_IDENTITY' and recovery_after is null from ouf_mcp.tool_attempt where attempt_id=$1`, broken).Scan(&held); err != nil || !held {
		t.Fatal("missing identity hold", err)
	}
	old := seed()
	now = time.Now().UTC().Add(time.Second).Truncate(time.Microsecond)
	for n, delay := range []time.Duration{5 * time.Second, 15 * time.Second, time.Minute} {
		claimed, err := store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "worker", time.Minute, 1)
		if err != nil || len(claimed) != 1 || claimed[0].AttemptID != old {
			t.Fatal("not resumed", n, err)
		}
		if err = store.ApplyOwnerEvidence(ctx, old, "worker", recovery.OwnerEvidence{BackendRequestID: claimed[0].BackendRequestID, Outcome: "UNKNOWN"}); err != nil {
			t.Fatal(err)
		}
		var due time.Time
		var reason string
		if err = store.pool.QueryRow(ctx, `select recovery_after,recovery_reason from ouf_mcp.tool_attempt where attempt_id=$1`, old).Scan(&due, &reason); err != nil || reason == "" || due.Sub(now) < delay || due.Sub(now) > delay*6/5 {
			t.Fatal(n, due.Sub(now), reason, err)
		}
		if n == 0 {
			other := seed()
			ready, err := store.MarkStaleAndClaim(ctx, now.Add(time.Second), now.Add(-time.Hour), "other", time.Hour, 1)
			if err != nil || len(ready) != 1 || ready[0].AttemptID != other {
				t.Fatal("starved", err)
			}
		}
		now = due
	}
	stale, err := store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "new-worker", time.Minute, 1)
	if err != nil || len(stale) != 1 || stale[0].AttemptID != old {
		t.Fatal("missing lease", err)
	}
	if store.HoldRecovery(ctx, old, "worker") == nil {
		t.Fatal("stale worker parked a live claim")
	}
	if err = store.HoldRecovery(ctx, old, "new-worker"); err != nil {
		t.Fatal(err)
	}
	if jobs, err := store.MarkStaleAndClaim(ctx, now.Add(10*time.Minute), now.Add(-time.Hour), "worker", time.Minute, 1); err != nil || len(jobs) != 0 {
		t.Fatal("retried invalid evidence", err)
	}
}

func TestRecoveryLegacyUnknownClock(t *testing.T) {
	ctx, admin, _, _, snapshot := analysisFixture(t, 3)
	sum, _ := snapshot.Checksum()
	store, _ := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
	req := concurrencyRequest(sum, uuid.NewString(), "v1:hmac-sha256:"+hash64(uuid.NewString()))
	req.Maximum.DistinctObjects = 0
	a, err := store.Reserve(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	backend := uuid.NewString()
	if err = store.Dispatch(ctx, a.AttemptID, backend, -time.Second, a.LockVersion); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err = store.MarkStaleAndClaim(ctx, now, now.Add(-time.Hour), "lost", time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.tool_attempt set unknown_since=null,recovery_attempts=128,
		recovery_reason='RETRY_BUDGET_EXHAUSTED',recovery_after=null where attempt_id=$1`, a.AttemptID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	claim := func(at time.Time, want int) {
		t.Helper()
		got, err := store.MarkStaleAndClaim(ctx, at, at.Add(-time.Hour), "resume", time.Minute, 1)
		if err != nil || len(got) != want || want == 1 && got[0].AttemptID != a.AttemptID {
			t.Fatal("legacy recovery", got, err)
		}
	}
	claim(now, 1)
	var since, due time.Time
	if err = store.pool.QueryRow(ctx, `select unknown_since,recovery_after from ouf_mcp.tool_attempt
		where attempt_id=$1 and recovery_attempts=128`, a.AttemptID).Scan(&since, &due); err != nil || !since.Equal(now) || !due.Equal(now.Add(15*time.Minute)) {
		t.Fatal("lost slow clock", since, due, err)
	}
	checkIncident := func(want int) {
		t.Helper()
		raw, err := store.SystemStatus(ctx, req.Identity)
		var status selfStatus
		if err != nil || json.Unmarshal(raw, &status) != nil || len(status.Incidents) != want ||
			want == 1 && (status.Incidents[0].DetailCode != "MCP_RECEIPT_WAIT" || !status.Incidents[0].CreatedAt.Equal(now)) {
			t.Fatal("recovery incident", status.Incidents, err)
		}
	}
	checkIncident(1)
	floor := now.Add(time.Hour)
	if err = store.ApplyOwnerEvidence(ctx, a.AttemptID, "resume", recovery.OwnerEvidence{BackendRequestID: backend, Outcome: "UNKNOWN", NotBefore: floor}); err != nil {
		t.Fatal(err)
	}
	claim(floor.Add(-time.Microsecond), 0)
	claim(floor, 1)
	checkIncident(1)
	if err = store.ApplyOwnerEvidence(ctx, a.AttemptID, "resume", recovery.OwnerEvidence{BackendRequestID: backend, Outcome: "NOT_DISPATCHED", OutcomeCode: "OWNER_PROVES_NO_DISPATCH"}); err != nil {
		t.Fatal(err)
	}
	checkIncident(0)
}

func TestRetryTimestampNeverRoundsDown(t *testing.T) {
	for _, ns := range []int64{0, 1, 499, 999} {
		tm := time.Unix(100, ns)
		got := retryTimestamp(tm)
		if got.Before(tm) || got.Sub(tm) >= time.Microsecond || got.Nanosecond()%1000 != 0 {
			t.Fatal(tm, got)
		}
	}
}
