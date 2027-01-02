package postgres

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestTableDraftPostgresCASReplayAndCrash(t *testing.T) {
	ctx, admin, scope, profile, snapshot := analysisFixture(t, 32)
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	store, config := isolatedTableDraftStore(t, ctx, admin, snapshot, checksum)
	priorProfile := profile
	priorProfile.AssetID, priorProfile.ProfileID = uuid.NewString(), uuid.NewString()
	prior, revoked := seedActiveTableDraft(t, ctx, store, scope, priorProfile, checksum)
	priorStart, err := store.ReadBatchStart(ctx, scope, prior.ID, checksum)
	if err != nil {
		t.Fatal(err)
	}
	revoked.State = "REVOKED"
	revoked.Version++
	if err = store.CommitBatchMandate(ctx, prior.ID, priorStart.Mandate, revoked, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Recreate a submitted draft left by an earlier binary with a stray discovery deadline.
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft
 set phase='SUBMITTED',due_at=clock_timestamp()-interval '1 minute' where analysis_id=$1`, prior.ID); err != nil {
		t.Fatal(err)
	}
	start, m := seedActiveTableDraft(t, ctx, store, scope, profile, checksum)
	t0 := time.Now().UTC().Add(time.Second).Truncate(time.Microsecond)
	claimed, err := store.ClaimTableWork(ctx, checksum, t0, 8)
	if err != nil || claimed.Start.ID != start.ID || claimed.Fence == "" || len(claimed.Columns) != 1 {
		t.Fatalf("initial claim: analysis=%q phase=%q fenced=%t items=%d err=%v",
			claimed.Start.ID, claimed.Phase, claimed.Fence != "", len(claimed.Columns), err)
	}
	claimed.Columns[0].State.Attempts = 1
	claimed.Columns[0].State.Started = t0
	if err = store.BeginTableDispatch(ctx, claimed, strings.Repeat("c", 64), t0); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	reopened := &Store{pool: pool}
	defer reopened.Close()
	recoveredAt := claimed.Lease.Add(time.Second)
	recovered, err := reopened.ClaimTableWork(ctx, checksum, recoveredAt, 8)
	if err != nil || recovered.Start.ID != start.ID || recovered.Fence == "" || recovered.Fence == claimed.Fence || len(recovered.Columns) != 1 {
		t.Fatalf("recovered claim: analysis=%q phase=%q newFence=%t items=%d err=%v",
			recovered.Start.ID, recovered.Phase, recovered.Fence != "" && recovered.Fence != claimed.Fence, len(recovered.Columns), err)
	}
	if state := recovered.Columns[0].State; state.Attempts != 1 || !state.Started.Equal(t0) {
		t.Fatalf("recovered dispatch: attempts=%d started=%s, want 1 and %s", state.Attempts, state.Started, t0)
	}
	result := []analysis.TableWorkResult{{Ordinal: -1, RowClass: &analysis.TableRowClass{
		Candidates: []analysis.TableClassCandidate{{ClassRef: "urn:school", Definition: json.RawMessage(`"Scuola"`)}},
	}, CatalogHash: start.TableCatalogHash, State: recovered.Columns[0].State}}
	if err = store.FinishTableWork(ctx, claimed, result, recoveredAt); !errors.Is(err, analysis.ErrFenced) {
		t.Fatal("stale worker", err)
	}
	if err = reopened.FinishTableWork(ctx, recovered, result, recoveredAt); err != nil {
		t.Fatal(err)
	}
	draft, err := reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, -1, 0, 0)
	if err != nil || draft.Phase != "CLASS_CHOICE" {
		t.Fatal(draft, err)
	}
	choice := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "decide", Choice: &analysis.TableClassChoice{Action: "ABSTAIN"}}
	receipt, err := reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now())
	if err != nil || receipt.Phase != "DRAFT" {
		t.Fatal(receipt, err)
	}
	var total int
	for after := -1; after < 31; {
		page, err := reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, after, 8, receipt.Revision)
		if err != nil || len(page.Items) != 8 || page.Counts.Total != 32 {
			t.Fatal(len(page.Items), err)
		}
		for _, item := range page.Items {
			if item.Ordinal != total || item.Disposition.Kind != "OPEN" {
				t.Fatal(item)
			}
			total++
		}
		after = page.Items[len(page.Items)-1].Ordinal
	}
	if total != 32 {
		t.Fatal(total)
	}
	responses := make(chan error, 2)
	var wg sync.WaitGroup
	commands := make([]analysis.TableCommand, 2)
	for n := range commands {
		ordinal := n
		commands[n] = analysis.TableCommand{Key: uuid.NewString(), Revision: receipt.Revision, Action: "patch",
			Changes: []analysis.TableChange{{Action: "EXCLUDE", Ordinal: &ordinal, Reason: "Colonna fuori perimetro"}}}
		wg.Go(func() {
			_, err := reopened.ApplyTableCommand(ctx, scope, "", draft.ReviewID, checksum, commands[n], time.Now())
			responses <- err
		})
	}
	wg.Wait()
	close(responses)
	var won, lost int
	for err := range responses {
		switch {
		case err == nil:
			won++
		case errors.Is(err, analysis.ErrConflict):
			lost++
		default:
			t.Fatal(err)
		}
	}
	if won != 1 || lost != 1 {
		t.Fatal(won, lost)
	}
	replay, err := reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now())
	if err != nil || replay.Revision != receipt.Revision {
		t.Fatal(replay, err)
	}
	changed := choice
	changed.Choice = &analysis.TableClassChoice{Action: "ABSTAIN", Reason: "Contenuto diverso"}
	if _, err = reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, changed, time.Now()); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal(err)
	}
	if _, err = reopened.ReadTableDraft(ctx, scope, start.ID, "", checksum, 7, 8, receipt.Revision); !errors.Is(err, analysis.ErrExpired) {
		t.Fatal("stale cursor", err)
	}
	t.Setenv(analysis.TableCatalogSetting, start.TableCatalogHash)
	testTableDirectAdoptionFence(t, ctx, reopened, scope, start.ID, draft.ReviewID, checksum)
	testTableReviewExpiredAssessment(t, ctx, reopened, scope, start.ID, draft.ReviewID, checksum, recoveredAt)
	testTableReviewResubmit(t, ctx, reopened, scope, start.ID, draft.ReviewID, checksum, recoveredAt)
	revocation := m
	revocation.State = "REVOKED"
	revocation.Version++
	if err = reopened.CommitBatchMandate(ctx, start.ID, recovered.Start.Mandate, revocation, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.ApplyTableCommand(ctx, scope, start.ID, "", checksum, choice, time.Now()); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("revoked replay", err)
	}
}

func isolatedTableDraftStore(t *testing.T, ctx context.Context, admin *Store, snapshot *manifest.Snapshot, checksum string) (*Store, *pgxpool.Config) {
	t.Helper()
	// ClaimTableWork uses a database-wide queue and lease. Isolate it from other test runs and workers.
	config := admin.pool.Config()
	config.ConnConfig.Database = "mcp_table_draft_" + uuid.NewString()
	database := pgx.Identifier{config.ConnConfig.Database}.Sanitize()
	if _, err := admin.pool.Exec(ctx, "create database "+database); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.pool.Exec(cleanup, "drop database "+database); err != nil {
			t.Errorf("drop isolated table draft database: %v", err)
		}
	})
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err = Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	payload, err := snapshot.CanonicalPayload()
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{pool: pool}
	if err = store.EnsureManifest(ctx, checksum, snapshot.Version, "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	return store, config
}

func seedActiveTableDraft(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, profile analysis.Profile, checksum string) (analysis.BatchStart, analysis.BatchMandateView) {
	t.Helper()
	return seedTableDraftWithContracts(t, ctx, store, scope, profile, checksum, analysis.RowContracts{})
}

func seedPendingTableDraft(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, profile analysis.Profile, checksum string, contracts analysis.RowContracts) analysis.BatchStart {
	t.Helper()
	profile.UnitRef = "table:0"
	start := analysis.BatchStart{Profile: profile, Epoch: strings.Repeat("a", 64), TableDiscoveryVersion: 1, TableReviewOrigin: "https://ths.example.test", TableCatalogHash: strings.Repeat("b", 64)}
	start.FileContracts = contracts
	start.ID = analysis.BatchIDForVersion(scope, profile, start.Epoch, 1)
	saveBatchFixturePreview(t, ctx, store, scope, checksum, start)
	key, startRef := uuid.NewString(), uuid.NewString()
	pending := analysis.BatchMandate{StartRef: startRef, StartBinding: "fixture", CommandKey: key, Generation: 1}
	saved, err := store.SaveBatchMandateStart(ctx, scope, checksum, key, analysis.Digest("dt7"), start, pending)
	if err != nil {
		t.Fatal(err)
	}
	saved.TableCatalogHash = start.TableCatalogHash
	return saved
}

func TestPostgresInitialMandateControl(t *testing.T) {
	// The worker takes the earliest due mandate across all subjects. Give
	// each case its own queue, including when a previous run left work due.
	fixture := func(t *testing.T) (context.Context, *Store, analysis.BatchStart) {
		t.Helper()
		ctx, admin, scope, profile, snapshot := analysisFixture(t, 32)
		sum, err := snapshot.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		store, _ := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
		return ctx, store, seedPendingTableDraft(t, ctx, store, scope, profile, sum, analysis.RowContracts{})
	}
	csvFixture := func(t *testing.T) (context.Context, *Store, analysis.BatchStart) {
		t.Helper()
		t.Setenv(manifest.RowModelSetting, "true")
		t.Setenv(manifest.RowModelV2Setting, "true")
		t.Setenv(analysis.FileUnitBatchSetting, "true")
		ctx, store, start := fixture(t)
		// Only the profile marker is needed by the queue, not a full CSV preview.
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis
			set profile=profile || '{"csv":{}}'::jsonb where analysis_id=$1`, start.ID); err != nil {
			t.Fatal(err)
		}
		return ctx, store, start
	}
	t.Run("bad start expiry does not starve another mandate", func(t *testing.T) {
		ctx, store, start := csvFixture(t)
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{startExpiresAtMs}','"bad"') where analysis_id=$1`, start.ID); err != nil {
			t.Fatal(err)
		}
		var scope analysis.Scope
		if err := store.pool.QueryRow(ctx, `select service_principal_id,principal_id,tenant_id from ouf_mcp.profile_analysis where analysis_id=$1`, start.ID).Scan(&scope.Service, &scope.Principal, &scope.Tenant); err != nil {
			t.Fatal(err)
		}
		profile := start.Profile
		profile.ProfileID, profile.AssetID = uuid.NewString(), uuid.NewString()
		snap, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, _ := snap.Checksum()
		other := seedPendingTableDraft(t, ctx, store, scope, profile, sum, analysis.RowContracts{})
		now := other.Mandate.ControlDue.Add(time.Second)
		if job, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString()); err != nil || job.AnalysisID != "" {
			t.Fatal("bad mandate", err)
		}
		if job, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString()); err != nil || job.AnalysisID != other.ID {
			t.Fatal("second mandate", err)
		}
	})
	t.Run("CSV receipt reserves and refunds once under the current fence", func(t *testing.T) {
		ctx, store, start := csvFixture(t)
		now := start.Mandate.ControlDue.Add(time.Second)
		job, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString())
		if err != nil || job.AnalysisID != start.ID || job.Attempts != 2 || !job.ReceiptOnly {
			t.Fatal("missing reservation", job.Attempts, err)
		}
		next, err := store.ClaimBatchMandateControl(ctx, now.Add(analysis.BatchLease), uuid.NewString())
		if err != nil || next.AnalysisID != start.ID || next.Attempts != 3 || !job.Started.Equal(next.Started) {
			t.Fatal("orphaned receipt refunded", next.Attempts, err)
		}
		now = now.Add(analysis.BatchLease)
		missing := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateReceipt,
			Clock: func() time.Time { return now }, Result: orchestration.Result{Observation: orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}}})
		if err = store.FinishBatchMandateControl(ctx, job, missing); !errors.Is(err, analysis.ErrFenced) {
			t.Fatal("stale receipt", err)
		}
		if err = store.FinishBatchMandateControl(ctx, next, missing); err != nil {
			t.Fatal(err)
		}
		if err = store.FinishBatchMandateControl(ctx, next, missing); !errors.Is(err, analysis.ErrFenced) {
			t.Fatal("double refund", err)
		}
		if another, err := store.ClaimBatchMandateControl(ctx, now.Add(time.Hour), uuid.NewString()); err != nil || another.AnalysisID != "" {
			t.Fatal("worker reclaimed absent receipt", err)
		}
		start.Mandate.ControlDue = missing.Due()
		human, err := store.ClaimPendingMandate(ctx, start, now, uuid.NewString())
		if err != nil || human.AnalysisID != start.ID || human.Attempts != 3 || !job.Started.Equal(human.Started) {
			t.Fatal("fresh proof could not resume", human.Attempts, err)
		}
	})
	t.Run("CSV inline reservation and absence after expiry", func(t *testing.T) {
		ctx, store, start := csvFixture(t)
		initial := analysis.BatchMandateControl{AnalysisID: start.ID, Fence: start.Mandate.ControlFence, Attempts: 1}
		if err := store.ReserveBatchMandateReceipt(ctx, initial); err != nil {
			t.Fatal(err)
		}
		if err := store.ReserveBatchMandateReceipt(ctx, initial); !errors.Is(err, analysis.ErrFenced) {
			t.Fatal("duplicate reservation", err)
		}
		now := start.Mandate.ControlDue.Add(time.Second)
		job, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString())
		if err != nil || job.Attempts != 3 {
			t.Fatal("interrupted probe refunded", job.Attempts, err)
		}
		missing := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateReceipt,
			Clock: func() time.Time { return now }, IssueDeadline: now,
			Result: orchestration.Result{Observation: orchestration.OwnerObservation{Status: 403, Code: "HUMAN_PROOF_REQUIRED"}}})
		if err := store.FinishBatchMandateControl(ctx, job, missing); err != nil {
			t.Fatal(err)
		}
		var held bool
		err = store.pool.QueryRow(ctx, `select control_attempts=2 and state='HELD' and control_fence is null and control_due is null
			from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, start.ID).Scan(&held)
		if err != nil || !held {
			t.Fatal("expired absence must refund only the confirmed lookup and stop", err)
		}
	})
	t.Run("CSV loss of the last lookup cannot renew its reservation", func(t *testing.T) {
		ctx, store, start := csvFixture(t)
		now := start.Mandate.ControlDue.Add(time.Second)
		if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set control_attempts=127 where analysis_id=$1`, start.ID); err != nil {
			t.Fatal(err)
		}
		first, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString())
		if err != nil || first.Attempts != 128 || !first.ReceiptOnly {
			t.Fatal("last slot", first.Attempts, err)
		}
		for i := 1; i <= 3; i++ {
			var charged int
			if err := store.pool.QueryRow(ctx, `select control_attempts from ouf_mcp.analysis_batch_mandate where analysis_id=$1`, start.ID).Scan(&charged); err != nil || charged != 128 {
				t.Fatal("durable count", charged, err)
			}
			next, err := store.ClaimBatchMandateControl(ctx, now.Add(time.Duration(i)*analysis.BatchLease), uuid.NewString())
			if err != nil || next.Attempts <= 128 || !next.Started.Equal(first.Started) {
				t.Fatal("lease expiry renewed exhausted budget", next.Attempts, err)
			}
		}
	})
	t.Run("exclusive interactive claim", func(t *testing.T) {
		ctx, store, start := fixture(t)
		start.Mandate.ControlFence = ""
		now := start.Mandate.ControlDue.Add(time.Second)
		claim := func() analysis.BatchMandateControl {
			got, err := store.ClaimPendingMandate(ctx, start, now, uuid.NewString())
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		first := claim()
		if first.AnalysisID != start.ID || first.Attempts != 2 || first.Started.IsZero() || first.Fence == "" {
			t.Fatal("missing claim or reset budget")
		}
		if other := claim(); other.AnalysisID != "" || other.Mandate.ControlFence != "" {
			t.Fatal("second interactive lease")
		}
		if worker, err := store.ClaimBatchMandateControl(ctx, now, uuid.NewString()); err != nil || worker.AnalysisID != "" {
			t.Fatal("worker stole live control", err)
		}
		worker, err := store.ClaimBatchMandateControl(ctx, now.Add(analysis.BatchLease), uuid.NewString())
		if err != nil || worker.AnalysisID != start.ID || worker.Attempts != 3 || !worker.Started.Equal(first.Started) {
			t.Fatalf("orphaned control: got %q attempts=%d started=%v, want %q attempts=3 started=%v, err=%v", worker.AnalysisID, worker.Attempts, worker.Started, start.ID, first.Started, err)
		}
		wait := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})
		if err := store.FinishBatchMandateControl(ctx, first, wait); !errors.Is(err, analysis.ErrFenced) {
			t.Fatal("stale interactive checkpoint", err)
		}
		stop := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Err: orchestration.ErrTransportPermanent})
		if err := store.FinishBatchMandateControl(ctx, worker, stop); err != nil {
			t.Fatal(err)
		}
	})
	for _, tc := range []struct {
		status int
		code   string
		retry  bool
	}{
		{502, "ANALYSIS_AUTHORIZATION_TLS_UNVERIFIED", false},
		{503, "OWNER_REQUEST_FAILED", true},
	} {
		t.Run(tc.code, func(t *testing.T) {
			ctx, store, start := fixture(t)
			m := start.Mandate
			job := analysis.BatchMandateControl{AnalysisID: start.ID, Mandate: m, Fence: m.ControlFence}
			now := time.Now().UTC()
			obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Status: tc.status, Problem: &orchestration.Problem{Status: tc.status, Code: tc.code}, RetryAfter: "120"}, nil, now)
			d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.MandateIssue, Result: orchestration.Result{Observation: obs}})
			if err := store.FinishBatchMandateControl(ctx, job, d); err != nil {
				t.Fatal(err)
			}
			if err := store.FinishBatchMandateControl(ctx, job, d); !errors.Is(err, analysis.ErrFenced) {
				t.Fatal("stale writer", err)
			}
			for _, after := range []time.Duration{66 * time.Second, 121 * time.Second} {
				got, err := store.ClaimBatchMandateControl(ctx, now.Add(after), uuid.NewString())
				want := ""
				if tc.retry && after > 120*time.Second {
					want = start.ID
				}
				if err != nil || got.AnalysisID != want {
					t.Fatalf("after %v got %q, want %q, err=%v", after, got.AnalysisID, want, err)
				}
			}
		})
	}
}

func seedTableDraftWithContracts(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, profile analysis.Profile, checksum string, contracts analysis.RowContracts) (analysis.BatchStart, analysis.BatchMandateView) {
	t.Helper()
	start := seedPendingTableDraft(t, ctx, store, scope, profile, checksum, contracts)
	pending := start.Mandate
	mandateRef, startRef := uuid.NewString(), pending.StartRef
	now := time.Now().UTC()
	m := analysis.BatchMandateView{Ref: mandateRef, Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: start.ID, ExpiresAtMs: now.Add(24 * time.Hour).UnixMilli()}
	raw, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{m, startRef})
	m.MandateBinding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if err := store.CommitBatchMandate(ctx, start.ID, pending, m, now); err != nil {
		t.Fatal(err)
	}
	return start, m
}

func TestTableDraftPostgresActiveMandateForPredecessorReturn(t *testing.T) {
	if os.Getenv("MCP_TEST_TABLE_PREDECESSOR_RETURN") != "1" {
		t.Skip("requires the isolated predecessor-return database")
	}
	ctx, store, scope, profile, snapshot := analysisFixture(t, 32)
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	start, _ := seedActiveTableDraft(t, ctx, store, scope, profile, checksum)
	retained, err := store.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || !retained.Seeded || retained.Mandate.State != "ACTIVE" {
		t.Fatal(retained, err)
	}
}

func testTableDirectAdoptionFence(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, id, review, checksum string) {
	t.Helper()
	candidate := analysis.TableCandidate{TableAssessment: analysis.TableAssessment{AssessRef: "urn:fixture:prior-class"}}
	_, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set work=$2 where analysis_id=$1 and ordinal=13`,
		id, analysis.TableWorkState{Assessments: []analysis.TableCandidate{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	draft, ordinal, retained, err := store.ReadTableAdoptionCandidate(ctx, scope, checksum, id, candidate.AssessRef)
	if err != nil || ordinal != 13 || retained.AssessRef != candidate.AssessRef {
		t.Fatal(ordinal, retained, err)
	}
	patch := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "patch",
		Changes: []analysis.TableChange{{Action: "SELECT_ROW_CLASS", ClassRef: "urn:school"}}}
	commandBinding := analysis.Digest(uuid.NewString())
	fence, reconcile, err := store.BeginTableAdoption(ctx, draft, commandBinding, time.Now().Add(analysis.BatchLease))
	if err != nil || fence == "" || reconcile {
		t.Fatal(fence, reconcile, err)
	}
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, patch, time.Now()); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("patch during adoption lease", err)
	}
	// Simulate a restart after an inconclusive receipt read and an expired lease.
	if _, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set lease_until=clock_timestamp()-interval '1 second' where analysis_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, patch, time.Now()); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("patch during unresolved adoption after lease expiry", err)
	}
	if _, _, err := store.BeginTableAdoption(ctx, draft, analysis.Digest(uuid.NewString()), time.Now().Add(analysis.BatchLease)); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("another command took over the unresolved adoption", err)
	}
	resumed, reconcile, err := store.BeginTableAdoption(ctx, draft, commandBinding, time.Now().Add(analysis.BatchLease))
	if err != nil || resumed == "" || resumed == fence || !reconcile {
		t.Fatal(resumed, reconcile, err)
	}
	if err := store.FinishTableAdoption(ctx, id, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, patch, time.Now()); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale worker released the reconciliation fence", err)
	}
	if err := store.FinishTableAdoption(ctx, id, resumed); err != nil {
		t.Fatal(err)
	}
	receipt, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, patch, time.Now())
	if err != nil || receipt.Revision != draft.Revision+1 {
		t.Fatal(receipt, err)
	}
	if _, _, err := store.BeginTableAdoption(ctx, draft, commandBinding, time.Now().Add(analysis.BatchLease)); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("adoption acquired a fence after the class change", err)
	}
}

func testTableReviewExpiredAssessment(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, id, review, checksum string, now time.Time) {
	t.Helper()
	const ordinal = 13
	candidate := analysis.TableCandidate{TermRef: "urn:fixture:property", SubjectRef: "urn:school", Path: []string{"urn:fixture:property"},
		Transform:       analysis.TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)},
		Origin:          analysis.TableCandidateRef{TermRef: "urn:fixture:property"},
		TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: "urn:fixture:expiring", ExpiresAt: now.Add(time.Second)}}
	// This fixture bypasses discovery, so retain its Semantic count as well as the dispositions.
	_, err := store.pool.Exec(ctx, `with prepared as (
 update ouf_mcp.analysis_table_item set disposition=case when ordinal=$2 then $3::jsonb else '{"kind":"EXCLUDE"}' end,
 work=case when ordinal=$2 then $4::jsonb else '{}' end, due_at=null where analysis_id=$1 returning disposition
 ) update ouf_mcp.analysis_table_draft set phase='DRAFT',due_at=null,pending=0,
 semantic_required=(select count(*) from prepared where disposition->>'kind' in ('CANDIDATE','PROPOSE'))
 where analysis_id=$1 and exists(select from prepared)`, id, ordinal, analysis.TableDisposition{Kind: "CANDIDATE", Preferred: &candidate},
		analysis.TableWorkState{Sources: []analysis.TableWorkOption{{TermRef: candidate.TermRef}}})
	if err != nil {
		t.Fatal(err)
	}
	draft, err := store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || draft.Phase != "DRAFT" || draft.SemanticCount != 1 {
		t.Fatalf("expiry fixture: phase=%q semanticCount=%d err=%v", draft.Phase, draft.SemanticCount, err)
	}
	submit := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "submit"}
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, submit, now); err != nil {
		t.Fatal(err)
	}
	head, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, now)
	if err != nil || head.Fence == "" || head.Effect.Stage != "CONTEXT" {
		t.Fatalf("first claim after submit: claimed=%t stage=%q err=%v", head.Fence != "", head.Effect.Stage, err)
	}
	head.Effect.Stage = "COLLECT"
	if err := store.FinishTableReviewEffect(ctx, head, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: now}), now); err != nil {
		t.Fatal(err)
	}
	expiredAt := candidate.ExpiresAt.Add(time.Second)
	job, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, expiredAt)
	if err != nil || job.Ordinal != ordinal || job.Effect.Stage != "ADOPT" {
		t.Fatal(job, err)
	}
	if err := store.FinishTableReviewEffect(ctx, job, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: time.Time{}, Err: errors.New(analysis.TableAssessBindingStale)}), expiredAt); err != nil {
		t.Fatal(err)
	}
	draft, err = store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || draft.Phase != "SUBMITTED" || draft.StaleAssessment == nil ||
		draft.StaleAssessment.Target.Ordinal != ordinal || draft.StaleAssessment.ExpectedRevision != draft.Revision ||
		draft.StaleAssessment.Candidate != candidate.Origin {
		t.Fatal(draft, err)
	}
	input := draft.StaleAssessment.RecoveryInput()
	wrong := input
	wrong.Target.Ordinal++
	if _, _, _, err := store.ReadTableAssessmentTarget(ctx, scope, checksum, &wrong); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("compact target accepted a different ordinal", err)
	}
	_, item, origin, err := store.ReadTableAssessmentTarget(ctx, scope, checksum, &input)
	if err != nil || item.Ordinal != ordinal || origin.TermRef != candidate.TermRef ||
		input.Candidate != candidate.Origin || input.Target.TargetRef != "" || !slices.Equal(input.Target.Path, candidate.Path) {
		t.Fatal(item, origin, err)
	}
	fresh := candidate
	fresh.AssessRef = "urn:fixture:refreshed"
	fresh.ExpiresAt = expiredAt.Add(time.Hour)
	refreshed, err := store.RecordTableAssessment(ctx, scope, checksum, input, fresh, expiredAt)
	if err != nil || refreshed.StaleAssessment != nil || len(refreshed.AllowedActions) != 1 || refreshed.AllowedActions[0] != "submit" {
		t.Fatal(refreshed, err)
	}
	resume := analysis.TableCommand{Key: uuid.NewString(), Revision: refreshed.Revision, Action: "submit", ResumeVerified: true}
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, resume, expiredAt); err != nil {
		t.Fatal(err)
	}
}

func testTableReviewResubmit(t *testing.T, ctx context.Context, store *Store, scope analysis.Scope, id, review, checksum string, now time.Time) {
	t.Helper()
	first, successor := uuid.NewString(), uuid.NewString()
	effect := analysis.TableReviewEffect{Stage: "DONE", BatchID: first, Attempts: 5, Started: now.Add(-time.Hour)}
	// Retain a prior review deadline to check that resubmission keeps it out of discovery.
	_, err := store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='SUBMITTED', semantic_required=1,
 semantic_work=$2, review_actor_service=$3,semantic_due=$4 where analysis_id=$1`, id, effect, scope.Service, now.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	draft, err := store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || draft.SemanticBatchID != first || !draft.SemanticPrepared {
		t.Fatal(draft, err)
	}
	command := analysis.TableCommand{Key: uuid.NewString(), Revision: draft.Revision, Action: "submit", ResubmitBatchID: first}
	receipt, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, now)
	if err != nil || receipt.PreviousSemanticBatchID != first || receipt.Revision != draft.Revision+1 {
		t.Fatal(receipt, err)
	}
	var discoveryDue, reviewDue *time.Time
	err = store.pool.QueryRow(ctx, `select due_at,semantic_due from ouf_mcp.analysis_table_draft where analysis_id=$1`, id).Scan(&discoveryDue, &reviewDue)
	if err != nil || discoveryDue != nil || reviewDue == nil || !reviewDue.Equal(now.Truncate(time.Microsecond)) {
		t.Fatalf("resubmission schedule: discovery=%v review=%v, want no discovery and review at %s, err=%v",
			discoveryDue, reviewDue, now, err)
	}
	competitor := command
	competitor.Key = uuid.NewString()
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, competitor, now); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("concurrent resubmission", err)
	}
	job, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, now)
	if err != nil || job.Fence == "" || job.Effect.Stage != "RESUBMIT" || job.Effect.PreviousBatchID != first ||
		job.Effect.Attempts != effect.Attempts || !job.Effect.Started.Equal(effect.Started) {
		t.Fatal(job, err)
	}
	job.Effect.Sent = true
	job.Effect.Attempts++
	if err := store.BeginTableReviewEffect(ctx, job, now); err != nil {
		t.Fatal(err)
	}
	recoveredAt := job.Until.Add(time.Second)
	recovered, err := store.ClaimTableReviewEffect(ctx, scope, id, checksum, recoveredAt)
	if err != nil || recovered.Fence == "" || recovered.Fence == job.Fence || !recovered.Effect.Sent ||
		recovered.Effect.CommandKey != job.Effect.CommandKey || recovered.Effect.Attempts != job.Effect.Attempts {
		t.Fatal(recovered, err)
	}
	if err := store.FinishTableReviewEffect(ctx, job, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: time.Time{}}), recoveredAt); !errors.Is(err, analysis.ErrFenced) {
		t.Fatal("resubmission stale fence", err)
	}
	recovered.Effect.Sent, recovered.Effect.BatchID, recovered.Effect.Stage = false, successor, "DONE"
	if err := store.FinishTableReviewEffect(ctx, recovered, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ReviewCheckpoint, SavedDue: time.Time{}}), recoveredAt); err != nil {
		t.Fatal(err)
	}
	draft, err = store.ReadTableDraft(ctx, scope, "", review, checksum, -1, 0, 0)
	if err != nil || !draft.SemanticPrepared || draft.SemanticBatchID != successor ||
		len(draft.PriorSemanticBatchIDs) != 1 || draft.PriorSemanticBatchIDs[0] != first {
		t.Fatal(draft, err)
	}
	replayed, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, recoveredAt)
	if err != nil || replayed.Revision != receipt.Revision || replayed.PreviousSemanticBatchID != first {
		t.Fatal(replayed, err)
	}
	command.Revision = draft.Revision
	if _, err := store.ApplyTableCommand(ctx, scope, "", review, checksum, command, recoveredAt); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal("resubmission key reuse", err)
	}
}

func TestTableDraftOrdinalQueryUsesPrimaryKey(t *testing.T) {
	ctx, store, _, _, _ := analysisFixture(t, 32)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, `set local enable_seqscan=off; set local enable_bitmapscan=off`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `explain (costs off) select ordinal,name,metadata,disposition
  from ouf_mcp.analysis_table_item where analysis_id=$1 and ordinal>$2 order by ordinal limit 9`, strings.Repeat("b", 64), 7)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	result := strings.Join(plan, "\n")
	if !strings.Contains(result, "analysis_table_item_pkey") || strings.Contains(result, "Sort") || !strings.Contains(result, "Limit") {
		t.Fatal(result)
	}
}
