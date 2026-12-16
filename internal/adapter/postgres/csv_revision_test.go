package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type csvStateTx struct {
	pgx.Tx
	err error
}

func (tx csvStateTx) QueryRow(context.Context, string, ...any) pgx.Row { return tx }
func (tx csvStateTx) Scan(...any) error                                { return tx.err }
func TestCSVEmptyDraft(t *testing.T) {
	if state, e := csvState(t.Context(), csvStateTx{err: pgx.ErrNoRows}, "batch"); state != "" || e != nil {
		t.Fatal(state, e)
	}
	if _, e := csvState(t.Context(), csvStateTx{err: errors.New("read error")}, "batch"); e == nil {
		t.Fatal("read failure ignored")
	}
}

func TestCSV_N02_ConcurrentCheckpoint(t *testing.T) {
	// Model the locked draft. Both workers read the same snapshot before either
	// acquires the lock. Only the matching checkpoint can advance.
	var mu sync.Mutex
	var head *analysis.CSVRevision
	for _, stage := range []string{analysis.CSVPrepared, analysis.CSVUncertain, "VERIFYING"} {
		prev := head
		result := make(chan bool, 2)
		for range 2 {
			go func() {
				next := analysis.CSVRevision{State: stage, Delivery: analysis.DeliveryPrepared, Revision: 1, CommandKey: "same"}
				if prev != nil {
					next = *prev
					next.State = stage
					next.Serial++
					next.Delivery = analysis.CSVReceived
					if stage == analysis.CSVUncertain {
						next.Delivery = analysis.DeliveryUncertain
						next.Dispatches++
						next.Attempts++
					}
				}
				mu.Lock()
				defer mu.Unlock()
				ok := csvCanSave(head, prev, next)
				if ok {
					head = &next
				}
				result <- ok
			}()
		}
		first, second := <-result, <-result
		if first == second {
			t.Fatal("expected exactly one write", stage)
		}
	}
}

func csvDraftFixture(t *testing.T, isolated bool) (context.Context, *Store, analysis.Scope, string, string) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	ctx, store, scope, profile, snap := analysisFixture(t, 3)
	sum, err := snap.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	if isolated {
		store, _ = isolatedTableDraftStore(t, ctx, store, snap, sum)
	}
	// Use the canonical source and a fresh isolated subject, including the
	// immutable unit hashes. Read it back through PostgreSQL jsonb on every step.
	raw, err := os.ReadFile("../../../contracts/ouf.row-model.v2/esempi/liste.json")
	var model analysis.RowModel
	var doc struct{ Source json.RawMessage }
	if err != nil || json.Unmarshal(raw, &model) != nil || json.Unmarshal(raw, &doc) != nil {
		t.Fatal("fixture", err)
	}
	var source struct{ Observed struct{ FileHash string } }
	if json.Unmarshal(doc.Source, &source) != nil {
		t.Fatal("source")
	}
	u := model.Source.UnitProfileRef
	profile.ProfileID, profile.Version, profile.SchemaHash = u.ProfileID, u.Version, u.SchemaHash
	binding := analysis.CSVBinding{ModelID: uuid.NewString(), PracticeVersion: 1, Source: doc.Source, Pin: analysis.CSVPin{Tenant: scope.Tenant, SourceID: model.Source.SourceID, PracticeRef: uuid.NewString(), AssetID: profile.AssetID, Unit: u, ProfileHash: model.Result.Binding.ProfileHash, FileHash: source.Observed.FileHash, Contracts: []string{model.Contract, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}, Catalog: model.Catalog, Generation: "fixture", Version: 1, State: "ACTIVE", EligibleFrom: time.Now().UTC().Add(-time.Hour), Classifications: []json.RawMessage{}, SharedLists: []json.RawMessage{}, Points: []json.RawMessage{}}}
	start, _ := seedTableDraftWithContracts(t, ctx, store, scope, profile, sum, analysis.RowContracts{Model: model.Contract, Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"})
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csv}',$2::jsonb) where analysis_id=$1`, start.ID, binding); err != nil {
		t.Fatal(err)
	}
	if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_draft set phase='DRAFT',pending=0,due_at=null where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	return ctx, store, scope, sum, start.ID
}

func TestCSVPostgresProposalRestartAndCorrection(t *testing.T) {
	ctx, store, scope, sum, id := csvDraftFixture(t, false)
	var err error
	read := func() (analysis.TableDraft, *analysis.CSVRevision) {
		d, _, r, e := store.CSVSnapshot(ctx, scope, id, sum)
		if e != nil {
			t.Fatal(e)
		}
		return d, r
	}
	d, prev := read()
	initial := analysis.CSVRevision{State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, Revision: 1, OwnerVersion: 1, Started: time.Now().UTC(), CommandKey: uuid.NewString(), Basis: json.RawMessage(`{"x":1}`)}
	save := func(next analysis.CSVRevision) {
		if e := store.SaveCSV(ctx, scope, sum, d, prev, next); e != nil {
			t.Fatal(e)
		}
		d, prev = read()
		if prev == nil || prev.Serial != next.Serial || prev.CommandKey != next.CommandKey || prev.State != next.State {
			t.Fatal("lost progress")
		}
	}
	save(initial)
	stale := prev
	next := *prev
	next.Serial++
	next.Verified = []string{"identity"}
	save(next)
	if err = store.SaveCSV(ctx, scope, sum, d, stale, next); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("late write", err)
	}
	next = *prev
	next.Serial++
	next.Dispatches++
	next.Delivery, next.State = analysis.DeliveryUncertain, analysis.CSVUncertain
	save(next)
	next = *prev
	next.Serial++
	next.Delivery, next.State = analysis.DeliveryRefused, analysis.CSVRefused
	save(next)
	corrected := initial
	corrected.CommandKey = uuid.NewString()
	save(corrected)
	var count int
	if err = store.pool.QueryRow(ctx, `select count(*) from ouf_mcp.csv_row_revision where analysis_id=$1`, id).Scan(&count); err != nil || count != 2 || prev.Revision != 1 {
		t.Fatal("lost refusal", count, err)
	}
}
