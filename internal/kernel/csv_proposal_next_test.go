package kernel

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type practiceStore struct {
	*csvStore
	id  string
	err error
}

func (s practiceStore) CSVAnalysis(context.Context, analysis.Scope, string, string) (string, error) {
	return s.id, s.err
}

// The person asked for a change. The owner blocks the draft until the agent
// sends a new proposal, and the step must lead to the analysis that holds it.
func TestCSVRequestedChangeReopensAnalysis(t *testing.T) {
	enableCodelist255(t)
	read := chatbotJSON(t, "csv-read")
	id := analysis.Digest("change")[7:]
	signer, err := nextstep.NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		store        practiceStore
		action, tool string
	}{
		"found":       {practiceStore{id: id}, "CALL_TOOL", "source.analysis.read"},
		"not found":   {practiceStore{err: errors.New("no rows")}, "BLOCKED", ""},
		"store waits": {practiceStore{err: &net.OpError{Op: "dial", Err: errors.New("refused")}}, "POLL", "ouf.wait"},
	} {
		t.Run(name, func(t *testing.T) {
			tc.store.csvStore = &csvStore{}
			s := &workflowServer{analysisService: &orchestration.Service{Admission: tc.store}}
			engine := nextstep.Engine{Signer: signer, Binding: []byte("person"), WaitMaxSeconds: 3600,
				Valid: func(string, nextstep.Object) bool { return true }}
			next, public, _ := declaredCSV(engine, nextstep.Object{}, read)
			if next["action"] != "BLOCKED" || next["reasonCode"] != "CSV_PROPOSAL_REQUIRED" {
				t.Fatal("different example", next)
			}
			next = s.csvProposalNext(context.Background(), engine, public, next)
			tool, _ := next["tool"].(string)
			if next["action"] != tc.action || tool != tc.tool {
				t.Fatalf("%v", next)
			}
			if tc.action == "CALL_TOOL" {
				if args := next["arguments"].(nextstep.Object); args["analysisId"] != id || args["view"] != "ROW_MODEL" {
					t.Fatal(args)
				}
			}
			if tc.action == "POLL" && next["reasonCode"] != "TRANSIENT_OWNER_WAIT" {
				t.Fatal("not a wait", next)
			}
		})
	}
	other := nextstep.Object{"action": "BLOCKED", "reasonCode": "CSV_FILE_CHANGED"}
	if got := (&workflowServer{}).csvProposalNext(context.Background(), nextstep.Engine{}, nextstep.Object{}, other); analysis.Digest(got) != analysis.Digest(other) {
		t.Fatal(got)
	}
}
