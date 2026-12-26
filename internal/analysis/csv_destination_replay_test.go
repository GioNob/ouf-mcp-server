package analysis

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestCSVVersionLostReply(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		synctest.Test(t, func(t *testing.T) {
			o, store, run := versionFixture(t, profile)
			d := CSVDestination{"REPLACE", "csv-" + uuid.NewString(), uuid.NewString(), "bundle"}
			normal := o.execute
			var sent string
			reads, opens := 0, 0
			o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.RowOperation == orchestration.RowDestinations {
					reads++
					return orchestration.GatewayResponse{Status: 200, Body: wire255([]CSVList{{Name: "Primo", Destination: d}})}, nil
				}
				if r.CapabilityID == csvOpen {
					opens++
					if sent == "" {
						sent = string(r.Arguments)
						return orchestration.GatewayResponse{}, orchestration.ErrIdempotencyOutcomeUnknown
					}
					if sent != string(r.Arguments) {
						t.Fatal("intent changed")
					}
					return liveResponse(csvObject{"state": "CURRENT", "sourceId": d.SourceID, "practiceRef": d.BasePracticeRef, "publicationRef": d.BasePublicationRef, "sequenceNo": 1}), nil
				}
				return normal(r)
			}
			_ = run("") // The fixture stops after issuing the mandate.
			var q *CSVQuestion
			if err := run(""); !errors.As(err, &q) {
				t.Fatal(err)
			}
			var wait *CSVOpeningWait
			err := run(q.Options[0].Token)
			if !errors.As(err, &wait) || opens != 1 {
				t.Fatal(err, opens)
			}
			time.Sleep(time.Until(wait.Due()) + time.Minute)
			// Maintenance expires the running lease before the ledger may reconcile.
			attempt := uuid.MustParse(o.calls[len(o.calls)-1].AttemptID)
			o.Attempt(attempt).AttemptState = "UNKNOWN"
			if err = run(""); !errors.Is(err, ErrCSVCurrent) || opens != 2 || reads != 1 || store.saved.Selection.State != "CURRENT" {
				t.Fatal("lost response", err, opens, reads)
			}
			if err = run(""); !errors.Is(err, ErrCSVCurrent) || opens != 2 {
				t.Fatal("duplicate response", err)
			}
		})
	})
}
