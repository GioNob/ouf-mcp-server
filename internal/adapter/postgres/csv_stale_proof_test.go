package postgres

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// The owner found the proof out of date and the pin did not move. The refusal
// and the journal that repeats the check are one checkpoint, and nothing else
// may open a journal without a new pin.
func TestCSVPostgresStaleProof(t *testing.T) {
	for _, state := range []string{"STALE", analysis.CSVRefused} {
		t.Run(state, func(t *testing.T) {
			t.Setenv(manifest.CSVMissingTermsSetting, "true")
			ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, false, true)
			var d analysis.TableDraft
			var prev *analysis.CSVRevision
			read := func() {
				t.Helper()
				var err error
				if d, _, prev, err = store.CSVSnapshot(ctx, scope, id, sum); err != nil {
					t.Fatal(err)
				}
			}
			save := func(next analysis.CSVRevision) {
				t.Helper()
				if err := store.SaveCSV(ctx, scope, sum, d, prev, next); err != nil {
					t.Fatal(next.State, err)
				}
				read()
			}
			read()
			save(analysis.CSVRevision{State: analysis.CSVPrepared, Delivery: analysis.DeliveryPrepared, Revision: 1, OwnerVersion: 1, Started: time.Now().UTC(), CommandKey: uuid.NewString(), Basis: json.RawMessage(`{"x":1}`), BasisHash: "sha256:" + analysis.Digest("x"), Reading: &analysis.CSVReading{Grain: "Riga"}})
			next := *prev
			next.Serial++
			next.Dispatches++
			next.Delivery, next.State = analysis.DeliveryUncertain, analysis.CSVUncertain
			save(next)
			next = *prev
			next.Serial++
			if state == "STALE" {
				next.Delivery, next.State, next.OwnerVersion = analysis.CSVReceived, "VERIFYING", 2
				save(next)
				next = *prev
				next.Serial++
				next.State, next.OwnerVersion = "STALE", 3
			} else {
				next.Delivery, next.State = analysis.DeliveryRefused, analysis.CSVRefused
			}
			next.Reasons = []string{analysis.TableAssessBindingStale}
			if !next.RecheckProofs(d, time.Now()) {
				t.Fatal("no recheck")
			}
			for name, change := range map[string]func(*analysis.CSVRevision){
				"no reason":     func(r *analysis.CSVRevision) { r.Reasons = nil },
				"other reason":  func(r *analysis.CSVRevision) { r.Reasons = []string{"KEY_INCOMPLETE"} },
				"other command": func(r *analysis.CSVRevision) { j := *r.Terms; j.Command.CommandKey = uuid.NewString(); r.Terms = &j },
			} {
				other := next
				change(&other)
				if err := store.SaveCSV(ctx, scope, sum, d, prev, other); !errors.Is(err, analysis.ErrConflict) {
					t.Fatal(name, err)
				}
			}
			before := d.Revision
			save(next)
			if j := d.Terms; prev.State != state || j == nil || j.Stage != "PIN" || !j.RenewAll || j.StaleProofs != 1 || !j.Active() || d.CSVState != "TERMS" || d.Revision != before {
				t.Fatal("checkpoint", prev.State, d.Terms)
			}
			// The first step of the journal continues from the saved serial.
			j := *d.Terms
			j.Serial++
			if err := store.SaveCSVTerms(ctx, scope, sum, d, j); err != nil {
				t.Fatal(err)
			}
			again := *prev
			again.Serial++
			again.RecheckProofs(d, time.Now())
			if err := store.SaveCSV(ctx, scope, sum, d, prev, again); !errors.Is(err, analysis.ErrConflict) {
				t.Fatal("second journal", err)
			}
		})
	}
}
