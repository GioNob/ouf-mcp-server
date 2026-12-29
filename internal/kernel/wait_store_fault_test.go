package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// stoppedDatabase is a database that is restarting.
type stoppedDatabase struct{}

func (stoppedDatabase) Error() string    { return "terminating connection" }
func (stoppedDatabase) SQLState() string { return "57P01" }

// faultStore fails once at one of the reads that a wait makes on our database.
type faultStore struct {
	batchSDKStore
	analysis.BatchUsageStore
	at  string
	err error
}

func (s *faultStore) fail(at string) error {
	if s.at != at {
		return nil
	}
	s.at = ""
	return s.err
}
func (s *faultStore) ReadBatchStart(context.Context, analysis.Scope, string, string) (analysis.BatchStart, error) {
	return s.start, s.fail("start")
}
func (s *faultStore) RecordBatchChatCall(context.Context, analysis.Scope, string, string, int) error {
	return s.fail("usage")
}
func (s *faultStore) ReadOwnerObservation(context.Context, orchestration.Identity, string) (orchestration.OwnerObservation, error) {
	return orchestration.OwnerObservation{}, s.fail("clock")
}

// One missed answer of our database while the chat waits for a load: the wait
// goes on by itself and the next one observes the practice. A defect stops.
func TestDatabaseFaultDoesNotEndTheWait(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	const read = "source.analysis.read"
	id := strings.Repeat("a", 64)
	for _, at := range []string{"charge", "start", "usage", "clock", "claim", "issue"} {
		for _, fault := range []error{stoppedDatabase{}, errors.New("a defect")} {
			t.Run(at+"/"+fault.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{PrincipalID: "reader", TenantID: "tenant", Delegation: "fixture-proof"}})
					s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
					if err != nil {
						t.Fatal(err)
					}
					store := &faultStore{err: fault}
					if at == "issue" {
						store.at = "clock" // Already the step that opens the wait needs it.
					}
					store.start = analysis.BatchStart{ID: id, Profile: analysis.Profile{UnitRef: "table:0"}}
					s.analysisService = &orchestration.Service{Admission: store, FingerprintKey: make([]byte, 32)}
					for _, c := range snapshot.ToolEligible() {
						if c.ToolName == read {
							registerAnalysisTool(s, c, snapshot, nil)
						}
					}
					reads := 0
					tool := s.tools[read]
					tool.run = func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
						reads++
						return localBatchResult(nextstep.Object{"analysisId": id, "mode": analysis.BatchMode, "station": "THS", "revision": 1, "revisionScope": "ROW_MODEL", "basisHash": "sha256:" + id,
							"data": nextstep.Object{"status": "IN_REVIEW"}}, s.engine(ctx).BatchPageNext(nextstep.Object{"analysisId": id, "view": "ROW_MODEL"}, false)), nil
					}
					s.tools[read] = tool
					s.waits.charge = func(context.Context, orchestration.Identity) error { return store.fail("charge") }
					s.waits.claimRead = func(context.Context, orchestration.Identity, string, time.Duration, time.Time) (time.Duration, error) {
						return 0, store.fail("claim")
					}
					end := time.Now().Add(time.Hour)
					if at == "claim" {
						// Leave only three seconds after the first scheduled read.
						end = time.Now().Add(s.waits.interval + 3*time.Second)
					}
					next := s.engine(ctx).CSVSentWait(id, time.Now(), end)
					if at == "issue" && fault != error(stoppedDatabase{}) {
						if next["action"] != "BLOCKED" {
							t.Fatal("a defect became a wait", next)
						}
						return
					}
					if at != "issue" {
						store.at = at
					}
					ask := func() (*mcp.CallToolResult, nextstep.Object) {
						t.Helper()
						args, _ := next["arguments"].(nextstep.Object)
						token, _ := args["waitRef"].(string)
						if token == "" {
							t.Fatal("no wait", next)
						}
						req := &mcp.CallToolRequest{}
						if err := json.Unmarshal([]byte(`{"params":{"name":"ouf.wait","arguments":{}}}`), req); err != nil {
							t.Fatal(err)
						}
						r := s.wait(ctx, req, token)
						step, _ := ownerObject(r)["next"].(nextstep.Object)
						return r, step
					}
					r, step := ask()
					if fault != error(stoppedDatabase{}) {
						if !r.IsError || step["action"] != "BLOCKED" || reads != 0 {
							t.Fatal("a defect became a wait", step)
						}
						return
					}
					if at != "issue" {
						if r.IsError || step["action"] != "POLL" || step["tool"] != "ouf.wait" || reads != 0 {
							t.Fatal("the wait ended", step)
						}
						next = step
						r, step = ask()
					}
					if r.IsError || ownerObject(r)["changed"] != true || step["tool"] != read || reads != 1 {
						t.Fatal("no resumption", reads, step)
					}
				})
			})
		}
	}
}
