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
	d := analysis.CSVDestination{Mode: "REPLACE", SourceID: "csv-" + uuid.NewString(), BasePracticeRef: uuid.NewString(), BasePublicationRef: "bundle"}
	question := analysis.CSVSelection{Revision: 1, State: "DESTINATION_REQUIRED", Lists: []analysis.CSVList{{Name: "Primo", Destination: d}}}
	if err = store.SaveCSVSelection(ctx, scope, b, question); err != nil {
		t.Fatal(err)
	}
	b = read()
	selected := analysis.CSVSelection{Revision: 2, State: "DESTINATION_SELECTED", Selected: &d}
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
}
