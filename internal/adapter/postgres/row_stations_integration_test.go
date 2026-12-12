package postgres

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRowModelPostgresFileBinding(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	ctx, admin, scope, profile, snapshot := analysisFixture(t, 3)
	sum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	store, config := isolatedTableDraftStore(t, ctx, admin, snapshot, sum)
	contracts := analysis.RowContracts{Model: "ouf.row-model.v2", Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}
	seed, _ := seedTableDraftWithContracts(t, ctx, store, scope, profile, sum, contracts)
	start, err := store.ReadBatchStart(ctx, scope, seed.ID, sum)
	if err != nil || start.FileContracts != contracts || start.Row != nil {
		t.Fatal(start, err)
	}
	version := uuid.NewString()
	type result struct {
		id  string
		err error
	}
	done := make(chan result, 2)
	for range 2 {
		go func() {
			id, err := store.PinFileRowModel(ctx, scope, sum, start, version)
			done <- result{id, err}
		}()
	}
	a, b := <-done, <-done
	if a.err != nil || b.err != nil || a.id != b.id || !analysis.ValidBatchAttempt(a.id) {
		t.Fatal("concurrent pins", a, b)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	other := &Store{pool: pool}
	again, err := other.ReadBatchStart(ctx, scope, start.ID, sum)
	if err != nil || again.Revision != start.Revision || again.FileContracts != contracts {
		t.Fatal(err)
	}
	if id, err := other.PinFileRowModel(ctx, scope, sum, again, version); err != nil || id != a.id {
		t.Fatal("replay", id, err)
	}
	if id, err := other.PinFileRowModel(ctx, scope, sum, again, uuid.NewString()); err != nil || id == a.id {
		t.Fatal("distinct draft", id, err)
	}
	if _, err := pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set state='REVOKED',reason_code='MANDATE_REVOKED',control_due=null where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := other.PinFileRowModel(ctx, scope, sum, again, version); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("revoked replay", err)
	}
}

// Uses the same isolated database fixture as the D-129 table tests.
func TestRowModelPostgresRestartAndFence(t *testing.T) {
	qualifyRowRestart(t, false)
}

// Invoked only by the offline image harness after the predecessor has
// populated this disposable database and the candidate has migrated it.
func TestRowModelD080(t *testing.T) {
	if os.Getenv("MCP_TEST_ROW_D080") != "1" {
		t.Skip("requires predecessor-return harness")
	}
	if os.Getenv("MCP_TEST_DATABASE_URL") == "" {
		t.Fatal("missing disposable database")
	}
	qualifyRowRestart(t, true)
}

func qualifyRowRestart(t *testing.T, shared bool) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	ctx, admin, scope, profile, snapshot := analysisFixture(t, 4)
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	store, config := admin, admin.pool.Config()
	if !shared {
		store, config = isolatedTableDraftStore(t, ctx, admin, snapshot, checksum)
	} else {
		var old int
		if err := store.pool.QueryRow(ctx, `select count(*) from ouf_mcp.profile_analysis where profile->>'mode' is distinct from 'API_SCHEMA_V1'`).Scan(&old); err != nil || old < 2 {
			t.Fatal("missing historic and candidate writes", err)
		}
	}
	profile.AssetID, profile.UnitRef, profile.ColumnCount = "", "collection:0", 0
	epoch := analysis.Digest("policy")
	initial := analysis.RowReceipt{Station: "PROPOSE", Revision: 1, BasisHash: "sha256:" + analysis.Digest("basis")}
	start := analysis.BatchStart{Profile: profile, Epoch: epoch, ID: analysis.SchemaBatchID(scope, profile, epoch),
		Row: &analysis.RowProgress{ModelID: uuid.NewString(), Contracts: analysis.RowContracts{Model: "ouf.row-model.v2", Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}}}
	key := uuid.NewString()
	pending := analysis.BatchMandate{StartRef: uuid.NewString(), CommandKey: key, Generation: 1, StartBinding: "fixture"}
	if _, err = store.SaveBatchMandateStart(ctx, scope, checksum, key, analysis.Digest("start"), start, pending); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	view := analysis.BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: start.ID, ExpiresAtMs: now.Add(time.Hour).UnixMilli()}
	raw, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{view, pending.StartRef})
	view.MandateBinding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	if err = store.CommitBatchMandate(ctx, start.ID, pending, view, now); err != nil {
		t.Fatal(err)
	}
	saved, err := store.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || saved.Row == nil || !saved.Seeded {
		t.Fatal(err)
	}
	if saved.Row.Contracts != start.Row.Contracts {
		t.Fatal("lost contracts")
	}
	next := *saved.Row
	if err = next.PinMutation(saved, analysis.RowAction{}); err != nil {
		t.Fatal(err)
	}
	// Abort after inserting the intent but before committing the checkpoint.
	// The failed revision must not leave an orphan command.
	bad := next
	bad.Reason = string(rune(0)) // PostgreSQL jsonb rejects U+0000.
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, bad, analysis.RowCommand{}); err == nil {
		t.Fatal("expected transaction rollback")
	}
	checkIntent := func(want int) {
		t.Helper()
		var n int
		if err := store.pool.QueryRow(ctx, `select count(*) from ouf_mcp.source_api_intent where command_key=$1 and arguments->>'batchId'=$2 and generation=1`, next.ModelID, start.ID).Scan(&n); err != nil || n != want {
			t.Fatal("intent count", n, err)
		}
	}
	checkIntent(0)
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, next, analysis.RowCommand{}); err != nil {
		t.Fatal(err)
	}
	checkIntent(1)
	saved, err = store.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || saved.Row.Mutation == nil || *saved.Row.Mutation != *next.Mutation {
		t.Fatal("lost mutation", err)
	}
	next.Mutation = nil
	next.PracticeRef, next.OwnerVersion = uuid.NewString(), 7
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, next, analysis.RowCommand{}); err != nil {
		t.Fatal(err)
	}
	saved, err = store.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || saved.Row.PracticeRef != next.PracticeRef || saved.Row.ModelID != start.Row.ModelID || saved.Profile.ColumnCount != 0 {
		t.Fatal("project", err)
	}
	next.Initial, next.Current, next.ColumnCount = initial, initial, 4
	action := analysis.RowAction{RowAction: "PROPOSE", CommandKey: uuid.NewString(), ExpectedRevision: initial.Revision, BasisHash: initial.BasisHash, ReadingHash: "sha256:" + analysis.Digest("choice"), Reason: "synthetic"}
	cmd := analysis.RowCommand{Key: action.CommandKey, Intent: analysis.Digest([]any{analysis.SchemaMode, start.ID, action})}
	next.Proposal, next.ProposalVersion = cmd, next.OwnerVersion
	if err = next.PinMutation(saved, action); err != nil {
		t.Fatal(err)
	}
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, next, analysis.RowCommand{}); err != nil {
		t.Fatal(err)
	}
	saved, err = store.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || saved.Row == nil || saved.Row.Mutation == nil || *saved.Row.Mutation != *next.Mutation {
		t.Fatal("proposal checkpoint", err)
	}
	args, err := saved.Row.MutationArguments(saved)
	if err != nil {
		t.Fatal(err)
	}
	var matches int
	if err = store.pool.QueryRow(ctx, `select count(*) from ouf_mcp.source_api_intent where command_key=$1 and arguments=$2::jsonb and generation=1`, cmd.Key, args).Scan(&matches); err != nil || matches != 1 {
		t.Fatal("proposal intent", err)
	}
	next.Proposal, next.ProposalVersion, next.Mutation = analysis.RowCommand{}, 0, nil
	next.Current.Station, next.Current.ReadingHash, next.OwnerVersion = "VERIFY", action.ReadingHash, 8
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, next, cmd); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	other := &Store{pool: pool}
	current, err := other.ReadBatchStart(ctx, scope, start.ID, checksum)
	if err != nil || current.Row == nil || current.Profile.ColumnCount != 4 || current.Row.PracticeRef != next.PracticeRef || current.Row.OwnerVersion != next.OwnerVersion || current.Row.Current != next.Current || current.Revision != saved.Revision+1 {
		t.Fatal("lost checkpoint", err)
	}
	receipt, err := other.SaveRowProgress(ctx, scope, checksum, saved, next, cmd)
	if err != nil || receipt != next.Current {
		t.Fatal("lost receipt", err)
	}
	original := cmd
	cmd.Intent = analysis.Digest("changed")
	if _, err = other.SaveRowProgress(ctx, scope, checksum, saved, next, cmd); !errors.Is(err, analysis.ErrKeyReuse) {
		t.Fatal("key reuse", err)
	}
	cmd.Key = uuid.NewString()
	if _, err = other.SaveRowProgress(ctx, scope, checksum, saved, next, cmd); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("late writer", err)
	}
	var columns int
	if err = pool.QueryRow(ctx, `select count(*) from ouf_mcp.analysis_batch_column where analysis_id=$1`, start.ID).Scan(&columns); err != nil || columns != 0 {
		t.Fatal("unexpected work", err)
	}
	// Fence the scope before returning to an image unaware of API_SCHEMA.
	if _, err = pool.Exec(ctx, `update ouf_mcp.analysis_batch_mandate set state='REVOKED',reason_code='MANDATE_REVOKED',control_due=null where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = other.SaveRowProgress(ctx, scope, checksum, current, next, original); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("revoked replay", err)
	}
	if _, err = other.SaveRowProgress(ctx, scope, checksum, current, next, analysis.RowCommand{}); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("revoked write", err)
	}
	checkIntent(1)
	t.Setenv(manifest.RowModelV2Setting, "false")
	if _, err = other.ReadBatchStart(ctx, scope, start.ID, checksum); !errors.Is(err, analysis.ErrScope) {
		t.Fatal("v2 downgrade after shutdown", err)
	}
}
