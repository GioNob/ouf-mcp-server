package postgres

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestCSVVersionPostgresSelectionFence(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting} {
		t.Setenv(key, "true")
	}
	ctx, store, scope, profile, snap := analysisFixture(t, 3)
	sum, err := snap.Checksum()
	if err != nil {
		t.Fatal(err)
	}
	profile.UnitRef = "table:0"
	epoch, key, intent := analysis.Digest("epoch"), uuid.NewString(), analysis.Digest("start")
	start := analysis.BatchStart{ID: analysis.BatchIDForVersion(scope, profile, epoch, 1), Profile: profile, Epoch: epoch, Authority: "authority", TableDiscoveryVersion: 1,
		FileContracts: analysis.RowContracts{Model: "ouf.row-model.v2", Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}, ReaderOpening: true, CompactSummary: true, Selection: &analysis.CSVSelection{State: "LOOKUP"}}
	pending := analysis.BatchMandate{StartRef: uuid.NewString(), StartBinding: "binding", CommandKey: key, Generation: 1, StartExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
	first, err := store.SaveBatchMandateStart(ctx, scope, sum, key, intent, start, pending)
	if err != nil {
		t.Fatal(err)
	}
	active := analysis.BatchMandateView{State: "ACTIVE", Generation: 1, Version: 1, AnalysisID: start.ID, Ref: uuid.NewString(), ExpiresAtMs: pending.StartExpiresAtMs, TableDiscoveryVersion: 1}
	payload, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{active, pending.StartRef})
	active.MandateBinding = base64.RawURLEncoding.EncodeToString(payload) + "." + strings.Repeat("A", 43)
	if err = store.CommitBatchMandate(ctx, start.ID, first.Mandate, active, time.Now()); err != nil {
		t.Fatal(err)
	}
	read := func() analysis.BatchStart {
		s, found, e := store.LookupBatchStartCommand(ctx, scope, sum, key, intent)
		if e != nil || !found || s.Selection == nil {
			t.Fatal("reload", e)
		}
		return s
	}
	b := read()
	// An unreadable destination list survives a restart as an unanswered
	// question. A stale worker cannot silently create a new list.
	pendingChoice := analysis.CSVSelection{Revision: 1, State: "DESTINATION_REQUIRED", Code: "CSV_VERSION_RESPONSE_INVALID"}
	if err = store.SaveCSVSelection(ctx, scope, b, pendingChoice); err != nil {
		t.Fatal(err)
	}
	if fresh := read().Selection; fresh.Selected != nil || fresh.Code != pendingChoice.Code || fresh.State != pendingChoice.State {
		t.Fatal("lost question")
	}
	stale := analysis.CSVSelection{Revision: 1, State: "DESTINATION_SELECTED", Selected: &analysis.CSVDestination{Mode: "NEW"}}
	if err = store.SaveCSVSelection(ctx, scope, b, stale); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("stale NEW", err)
	}
	b = read()
	d := analysis.CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle"}
	question := analysis.CSVSelection{Revision: 2, State: "DESTINATION_REQUIRED", Lists: []analysis.CSVList{{Name: "Primo", Destination: d}}}
	if err = store.SaveCSVSelection(ctx, scope, b, question); err != nil {
		t.Fatal(err)
	}
	b = read()
	selected := analysis.CSVSelection{Revision: 3, State: "DESTINATION_SELECTED", Selected: &d}
	if err = store.SaveCSVSelection(ctx, scope, b, selected); err != nil {
		t.Fatal(err)
	}
	selected.Selected = &analysis.CSVDestination{Mode: "NEW"}
	if err = store.SaveCSVSelection(ctx, scope, b, selected); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("late worker", err)
	}
	if got := read().Selection; got.Selected == nil || *got.Selected != d {
		t.Fatal("changed selection")
	}

	earlier := func(sc analysis.Scope, p analysis.Profile) bool {
		out, e := store.EarlierCSVAsked(ctx, sc, p)
		if e != nil {
			t.Fatal(e)
		}
		return out
	}
	stranger, elsewhere := scope, profile
	stranger.Principal, elsewhere.AssetID = "another", uuid.NewString()
	if !earlier(scope, profile) || earlier(stranger, profile) || earlier(scope, elsewhere) {
		t.Fatal("earlier choices")
	}
	original, err := json.Marshal(read().Selection)
	if err != nil {
		t.Fatal(err)
	}
	for _, sel := range []analysis.CSVSelection{
		{}, {Asked: true}, {Changed: true}, {Hint: &d}, question, {Answer: uuid.NewString()},
		{Selected: &d}, selected, {Lists: []analysis.CSVList{}},
	} {
		raw, err := json.Marshal(sel)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = store.Pool().Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csvSelection}',$2::jsonb) where analysis_id=$1`, start.ID, raw); err != nil {
			t.Fatal(err)
		}
		if got := earlier(scope, profile); got != sel.WasAsked() {
			t.Errorf("SQL asked=%t for %s", got, raw)
		}
	}
	if _, err = store.Pool().Exec(ctx, `update ouf_mcp.profile_analysis set profile=jsonb_set(profile,'{csvSelection}',$2::jsonb) where analysis_id=$1`, start.ID, original); err != nil {
		t.Fatal(err)
	}

	// The same file opened again keeps its own name, proof and pages. The
	// opening before it stays as it was.
	again := start
	again.Reopened, again.ID = 1, analysis.ReopenedBatchID(start.ID, 1)
	again.Selection = &analysis.CSVSelection{State: "LOOKUP"}
	key2 := uuid.NewString()
	pending2 := pending
	pending2.StartRef, pending2.CommandKey = uuid.NewString(), key2
	columns := []analysis.BatchPreviewColumn{{Name: "a"}}
	if err = store.SaveBatchPreviewPage(ctx, scope, again.ID, sum, epoch, profile, 0, columns); !errors.Is(err, analysis.ErrProfile) {
		t.Fatal("pages without a start", err)
	}
	wrong := again
	wrong.Reopened = 2
	if _, err = store.SaveBatchMandateStart(ctx, scope, sum, key2, intent, wrong, pending2); !errors.Is(err, analysis.ErrInvalid) {
		t.Fatal("name of another opening", err)
	}
	for range 2 { // The second is the lost answer.
		saved, e := store.SaveBatchMandateStart(ctx, scope, sum, key2, intent, again, pending2)
		if e != nil || saved.ID != again.ID || saved.Reopened != 1 || saved.Mandate.StartRef != pending2.StartRef {
			t.Fatal("reopening", saved.ID, saved.Reopened, e)
		}
	}
	other := pending2
	other.StartRef, other.CommandKey = uuid.NewString(), uuid.NewString()
	if _, err = store.SaveBatchMandateStart(ctx, scope, sum, other.CommandKey, intent, again, other); !errors.Is(err, analysis.ErrConflict) {
		t.Fatal("two mandates for one opening", err)
	}
	if err = store.SaveBatchPreviewPage(ctx, scope, again.ID, sum, epoch, profile, 0, columns); err != nil {
		t.Fatal("pages of the reopened file", err)
	}
	if _, n, e := store.BatchPreviewProgress(ctx, scope, again.ID, sum, epoch); e != nil || n != 1 {
		t.Fatal("progress of the reopened file", n, e)
	}
	if err = store.SaveBatchPreviewPage(ctx, scope, again.ID, sum, analysis.Digest("other"), profile, 0, columns); !errors.Is(err, analysis.ErrProfile) {
		t.Fatal("another version", err)
	}
	if !earlier(scope, profile) {
		t.Fatal("lost earlier choice")
	}
	// A finished opening keeps only its destination.
	if _, err = store.Pool().Exec(ctx, `update ouf_mcp.profile_analysis set profile=(profile-'csvSelection')||jsonb_build_object('csv',jsonb_build_object('destination',$2::jsonb)) where analysis_id=$1`, again.ID, `{"mode":"REPLACE","sourceId":"`+d.SourceID+`"}`); err != nil {
		t.Fatal(err)
	}
	if old := read(); old.ID != start.ID || old.Reopened != 0 || old.Selection.Selected == nil {
		t.Fatal("the first opening has changed")
	}

	// Isolate the finished opening so the older selection cannot mask it.
	if _, err = store.Pool().Exec(ctx, `update ouf_mcp.profile_analysis set profile=profile-'csvSelection' where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	if !earlier(scope, profile) {
		t.Fatal("finished opening")
	}
}
