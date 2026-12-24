package postgres

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

// The version of a pending opening is durable from the save that precedes the
// owner's OPEN: a replay with another choice finds the first one.
func TestCSVPostgresReaderOpeningVersion(t *testing.T) {
	const v2, v3 = "ouf.csv-reader-proofs.v2", "ouf.csv-reader-proofs.v3"
	for _, x := range []struct{ codelist, saved, later string }{
		{manifest.CodelistSetting, v2, ""}, {manifest.CodelistSetting, "", v2}, {manifest.CodelistV3Setting, v2, ""}, {manifest.CodelistV3Setting, "", v2},
		{manifest.CodelistV3Setting, v3, ""}, {manifest.CodelistV3Setting, v3, v2}, {manifest.CodelistV3Setting, v2, v3}, {manifest.CodelistV3Setting, "", v3},
	} {
		t.Run(x.codelist+" "+x.saved, func(t *testing.T) {
			for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistSetting, x.codelist, "OUF_MCP_CSV_READER_PROOFS_V1_ENABLED"} {
				t.Setenv(k, "true")
			}
			ctx, store, scope, profile, snap := analysisFixture(t, 3)
			sum, err := snap.Checksum()
			if err != nil {
				t.Fatal(err)
			}
			profile.UnitRef = "table:0"
			epoch, key := analysis.Digest("epoch"), uuid.NewString()
			start := analysis.BatchStart{ID: analysis.BatchIDForVersion(scope, profile, epoch, 1), Profile: profile, Epoch: epoch, Authority: "authority", TableDiscoveryVersion: 1,
				FileContracts: analysis.RowContracts{Model: "ouf.row-model.v2", Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}, ReaderOpening: true, ReaderContract: x.saved, CompactSummary: true}
			pending := analysis.BatchMandate{StartRef: uuid.NewString(), StartBinding: "binding", CommandKey: key, Generation: 1, StartExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
			intent := analysis.Digest("opening")
			first, err := store.SaveBatchMandateStart(ctx, scope, sum, key, intent, start, pending)
			if err != nil || !first.ReaderOpening || first.ReaderContract != x.saved {
				t.Fatal("save", err, first.ReaderContract)
			}
			var raw []byte
			if err = store.pool.QueryRow(ctx, `select profile from ouf_mcp.profile_analysis where analysis_id=$1`, start.ID).Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var stored map[string]json.RawMessage
			if json.Unmarshal(raw, &stored) != nil || bytes.Contains(raw, []byte("readerProofsContract")) != (x.saved != "") {
				t.Fatal("stored choice", string(stored["readerProofsContract"]))
			}
			start.ReaderContract = x.later
			again, err := store.SaveBatchMandateStart(ctx, scope, sum, key, intent, start, pending)
			if err != nil || again.ReaderContract != x.saved {
				t.Fatal("replay", err, again.ReaderContract)
			}
			restarted, found, err := store.LookupBatchStartCommand(ctx, scope, sum, key, intent)
			if err != nil || !found || !restarted.ReaderOpening || restarted.ReaderContract != x.saved || restarted.Seeded {
				t.Fatal("restart", err, found, restarted.ReaderContract)
			}
			pending.StartRef = uuid.NewString()
			if _, err = store.SaveBatchMandateStart(ctx, scope, sum, key, intent, start, pending); !errors.Is(err, analysis.ErrConflict) {
				t.Fatal("second opening", err)
			}
		})
	}
}
