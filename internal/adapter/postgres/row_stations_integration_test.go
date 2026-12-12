package postgres

import (
	"encoding/base64"
	"encoding/json"
	"errors"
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
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	ctx, admin, scope, profile, snapshot := analysisFixture(t, 4)
	checksum, err := snapshot.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	store, config := isolatedTableDraftStore(t, ctx, admin, snapshot, checksum)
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
	if _, err = store.SaveRowProgress(ctx, scope, checksum, saved, next, analysis.RowCommand{}); err != nil {
		t.Fatal(err)
	}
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
	next.Current.Station = "VERIFY"
	cmd := analysis.RowCommand{Key: uuid.NewString(), Intent: analysis.Digest("choice")}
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
	if err != nil || current.Row == nil || current.Profile.ColumnCount != 4 || current.Row.PracticeRef != next.PracticeRef || current.Row.OwnerVersion != 7 || current.Row.Current != next.Current || current.Revision != saved.Revision+1 {
		t.Fatal("lost checkpoint", err)
	}
	receipt, err := other.SaveRowProgress(ctx, scope, checksum, saved, next, cmd)
	if err != nil || receipt != next.Current {
		t.Fatal("lost receipt", err)
	}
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
}
