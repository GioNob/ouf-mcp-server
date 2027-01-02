package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Some clients show the model only the text of a failed call.
func TestBatchErrorTextIsActionable(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, _, _, store := csvSearchFixture(t)
	id := store.draft.AnalysisID
	const secret = "CELLA » PRIVATA"
	plan := nextstep.Object{"grain": "unit", "reason": secret, "groups": []any{nextstep.Object{"id": "one", "action": "INCLUDE", "key": []any{secret}, "scope": "LOT", "classIri": "urn:x", "reason": "key", "when": []any{nextstep.Object{"field": secret, "in": []any{secret}}}}}}
	option := func(args nextstep.Object) nextstep.Object {
		args["analysisId"], args["expectedRevision"], args["commandKey"] = id, 33, "712728fc-c3a1-4aa3-b1aa-86233a324f76"
		return nextstep.Object{"action": "CALL_TOOL", "tool": "source.analysis.decide", "reasonCode": "TEST_CODE", "userMessage": "Correggi “" + secret + "”.", "arguments": args}
	}
	build := func(failed bool) *mcp.CallToolResult {
		next := nextstep.Block("TEST_CODE", "", "Mancano proprietà per «"+secret+"», «altro». Scegli come procedere.")
		next["alternatives"] = []nextstep.Object{
			option(nextstep.Object{"rowAction": "PROPOSE", "csvPlan": plan}),
			option(nextstep.Object{"batchId": store.draft.ReviewID, "rowClassChoice": nextstep.Object{"action": "ABSTAIN", "reason": secret}}),
		}
		return &mcp.CallToolResult{IsError: failed, StructuredContent: nextstep.Object{"analysisId": id, "code": "TEST_CODE", "column": secret, "allowedForms": []string{"(analysisId, rowAction=PROPOSE)"}, "next": next}}
	}
	text := func(r *mcp.CallToolResult) string { return r.Content[0].(*mcp.TextContent).Text }
	if got := text(s.finalizeBatch("source.analysis.decide", build(false))); got != batchResultText {
		t.Fatal("changed a successful result", got)
	}
	for _, limit := range []int{8192, 4096} {
		s.summaryLimits.BatchMaxResultBytes = limit
		r := s.finalizeBatch("source.analysis.decide", build(true))
		wire, _ := json.Marshal(r)
		var got struct {
			Code, UserMessage string
			AllowedForms      []string
			Next              struct {
				Action       string
				Alternatives []struct {
					Tool, UserMessage string
					Arguments         nextstep.Object
					ArgumentsOmitted  []string
				}
			}
		}
		if err := json.Unmarshal([]byte(text(r)), &got); err != nil {
			t.Fatal(limit, err, text(r))
		}
		if got.Code != "TEST_CODE" || !strings.Contains(got.UserMessage, "Scegli come procedere") || got.Next.Action != "BLOCKED" || len(got.Next.Alternatives) != 2 || got.Next.Alternatives[0].Tool != "source.analysis.decide" || len(wire) > limit {
			t.Fatal(limit, len(wire), text(r))
		}
		if strings.Contains(text(r), "CELLA") || strings.Contains(text(r), "PRIVATA") || strings.Contains(text(r), "altro") {
			t.Fatal("file data in the error text", text(r))
		}
		if limit == 8192 {
			a := got.Next.Alternatives
			if len(got.AllowedForms) != 1 || a[0].Arguments["csvPlan"] != nil || len(a[0].ArgumentsOmitted) != 1 || a[0].ArgumentsOmitted[0] != "csvPlan" || a[1].Arguments["rowClassChoice"].(nextstep.Object)["action"] != "ABSTAIN" || a[1].Arguments["commandKey"] == nil {
				t.Fatal(text(r))
			}
		}
	}
	if got := text(batchLimitResult("source.analysis.read", build(true))); !strings.Contains(got, nextstep.BatchResultLimit) || !strings.Contains(got, "userMessage") {
		t.Fatal(got)
	}
}
