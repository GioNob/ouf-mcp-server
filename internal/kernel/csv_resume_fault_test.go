package kernel

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// missingTable is a defect of our database, not a passing fault.
type missingTable struct{}

func (missingTable) Error() string    { return "relation does not exist" }
func (missingTable) SQLState() string { return "42P01" }

// faultyFiles fails once at one of the reads that look for a load.
type faultyFiles struct {
	journeyStore
	at  *string
	err error
}

func (s faultyFiles) fail(at string) error {
	if *s.at != at {
		return nil
	}
	*s.at = ""
	return s.err
}
func (s faultyFiles) CSVForAssets(ctx context.Context, scope analysis.Scope, assets []string) (map[string]string, error) {
	if err := s.fail("files"); err != nil {
		return nil, err
	}
	return s.journeyStore.CSVForAssets(ctx, scope, assets)
}
func (s faultyFiles) ReadBatchStart(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.BatchStart, error) {
	if err := s.fail("start"); err != nil {
		return analysis.BatchStart{}, err
	}
	return s.journeyStore.ReadBatchStart(ctx, scope, id, sum)
}
func (s faultyFiles) CSVHead(ctx context.Context, scope analysis.Scope, id string) (*analysis.CSVRevision, error) {
	if err := s.fail("revision"); err != nil {
		return nil, err
	}
	return s.journeyStore.CSVHead(ctx, scope, id)
}

// A person looks for a load from a new chat and our database fails once. The
// load is never called missing: the chat waits by itself and then finds it. A
// defect of the database is told, and is not a missing load either.
func TestDatabaseFaultDoesNotHideALoad(t *testing.T) {
	epochSettings(t)
	for _, at := range []string{"files", "start", "revision"} {
		for _, fault := range []error{stoppedDatabase{}, missingTable{}} {
			t.Run(at+"/"+fault.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					table := newJourney(t, "tutti", 1)
					table.store.head = &analysis.CSVRevision{State: "RUNNING", Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: "sha256:" + analysis.Digest("basis"), Started: time.Now(), Reading: &analysis.CSVReading{}, Basis: []byte(`{"plan":{}}`)}
					left := at
					table.svc.Admission = faultyFiles{table.store, &left, fault}
					pin := table.store.start.CSV.Pin
					table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						if r.CapabilityID != "ouf.managed-source.preview" {
							t.Error("not the list", r.CapabilityID)
							return orchestration.GatewayResponse{}, analysis.ErrScope
						}
						return batchDecisionOwnerReply(nextstep.Object{"hasMore": false, "items": []nextstep.Object{{"assetId": pin.AssetID, "status": "PROFILED", "profileId": pin.Unit.ProfileID, "sourceId": pin.SourceID}}})
					})
					// The revision is looked for only once the mandate is over.
					time.Sleep(72 * time.Hour)
					session := table.connect(t)
					defer session.Close()
					next := nextstep.Object{"tool": "source.file.preview", "arguments": nextstep.Object{"view": "ASSETS"}}
					call := func() {
						t.Helper()
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: next["tool"].(string), Arguments: next["arguments"]})
						if err != nil {
							t.Fatal(err)
						}
						synctest.Wait()
						next = checkStep(t, res)
					}
					call()
					if left != "" {
						t.Fatal("the fault was not met")
					}
					if !errors.Is(fault, stoppedDatabase{}) {
						if next["action"] != "BLOCKED" || next["reasonCode"] != nextstep.BatchUnavailable {
							t.Fatal("a defect hides the load", epochSay(next))
						}
						return
					}
					if next["action"] != "POLL" || next["tool"] != "ouf.wait" {
						t.Fatal("not a wait", epochSay(next))
					}
					for range 3 {
						if call(); next["tool"] != "ouf.wait" {
							break
						}
					}
					args, _ := next["arguments"].(nextstep.Object)
					if next["tool"] != "source.analysis.read" || args["analysisId"] != table.id {
						t.Fatal("the load is not found", epochSay(next))
					}
				})
			})
		}
	}
}
