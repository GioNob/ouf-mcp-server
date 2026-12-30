package kernel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestE6CSVCount(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_REFERENCES_ENABLED", "true")
	t.Run("count", TestCSVLinks)
}

func TestE6PrivateReview(t *testing.T) {
	raw := []byte(`{"state":"PENDING","missingSections":[],"items":[{"ruleId":"abc","ordinal":1,"question":"PRIVATE"}],"nested":{"contract":"ReferenceDoubtsV1","items":[{"original":["PRIVATE"],"candidates":[{"label":"PRIVATE"}]}]},"binding":{"contract":"ReferenceBindingV1","tenant":"PRIVATE"},"examples":[{"row":0,"values":["PRIVATE"]}],"snapshotHash":"PRIVATE","previewHash":"PRIVATE"}`)
	t.Setenv("OUF_ANALYSIS_REFERENCES_ENABLED", "false")
	if !bytes.Equal(projectCSVOnboarding(raw), raw) {
		t.Fatal("disabled bytes")
	}
	t.Setenv("OUF_ANALYSIS_REFERENCES_ENABLED", "true")
	wire := projectCSVOnboarding(raw)
	if bytes.Contains(wire, []byte("PRIVATE")) || !bytes.Contains(wire, []byte("PENDING")) {
		t.Fatal("unfiltered private review")
	}
}

func TestE6ClosedQuery(t *testing.T) {
	raw, err := os.ReadFile("testdata/e-related-search.json")
	if err != nil {
		t.Fatal(err)
	}
	valid := func(b []byte) bool {
		var q relatedSearchInput
		return json.Unmarshal(b, &q) == nil && validReferenceQuery(b, q)
	}
	if !valid(raw) {
		t.Fatal("fixture")
	}
	for _, extra := range []string{`"limit":20,`, `"preview":"PRIVATE",`, `"continuation":null,`, `"applicationSessionRef":null,`, `"practiceRef":"PRIVATE",`} {
		if valid([]byte("{" + extra + string(raw[1:]))) {
			t.Fatal("unexpected member")
		}
	}
	var doc nextstep.Object
	for k, v := range (nextstep.Object{"limit": 0, "targetTypeCodes": []string{"T", "T"}, "anchorObjectId": "INVALID", "direction": "BOTH", "relationIri": "relative", "continuation": strings.Repeat("x", 257), "anchorTypeCode": "T *", "applicationSessionRef": strings.Repeat("s", 129)}) {
		if json.Unmarshal(raw, &doc) != nil {
			t.Fatal("fixture")
		}
		doc[k] = v
		b, _ := json.Marshal(doc)
		if valid(b) {
			t.Fatal(k)
		}
		delete(doc, k)
		if k != "continuation" && k != "applicationSessionRef" {
			b, _ = json.Marshal(doc)
			if valid(b) {
				t.Fatal("missing", k)
			}
		}
	}
	for _, limit := range []string{"201", "1.0", "null"} {
		if valid([]byte(strings.Replace(string(raw), `"limit": 20`, `"limit": `+limit, 1))) {
			t.Fatal("limit")
		}
	}
}

func TestE6Related(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_REFERENCES_ENABLED", "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() {
		slog.SetDefault(old)
		if strings.Contains(logs.String(), "PRIVATE") {
			t.Error("private logging")
		}
	})
	const tool = "urban.object.related_search"
	raw, err := os.ReadFile("testdata/e-related-search.json")
	var args nextstep.Object
	if err != nil || json.Unmarshal(raw, &args) != nil {
		t.Fatal("fixture")
	}
	status, calls := 200, 0
	var body []byte
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		var got nextstep.Object
		if r.CapabilityID != tool || r.Identity.Delegation == "" || json.Unmarshal(r.Arguments, &got) != nil || analysis.Digest(got) != analysis.Digest(args) {
			t.Error("selector changed")
		}
		if status == 409 {
			return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: "REFERENCE_CURSOR_STALE"}}, nil
		}
		if status != 200 {
			return orchestration.GatewayResponse{Status: status, Body: []byte(`{"detail":"PRIVATE"}`), Problem: &orchestration.Problem{Status: status, Code: "PRIVATE", RetryAfter: "20"}}, nil
		}
		return orchestration.GatewayResponse{Status: 200, Body: body}, nil
	})
	svc := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, tool)
	defer session.Close()
	contract := nextContract(t)
	run := func(success bool) nextstep.Object {
		t.Helper()
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || res.IsError == success {
			t.Fatalf("unexpected result status %d, calls %d", status, calls)
		}
		n := checkNext(t, contract, res)
		wire, _ := json.Marshal(res)
		if strings.Contains(string(wire), "PRIVATE") {
			t.Fatal("private owner data")
		}
		var plain nextstep.Object
		if success && (json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &plain) != nil || analysis.Digest(plain) != analysis.Digest(res.StructuredContent)) {
			t.Fatal("missing next in text")
		}
		return n
	}
	a, b := args["anchorObjectId"], "00000000-0000-4000-8000-000000000011"
	for _, dir := range []string{"OUTBOUND", "INBOUND"} {
		args["direction"] = dir
		if dir == "INBOUND" {
			args["anchorObjectId"], b = b, a.(string)
			args["anchorTypeCode"] = "T2"
			args["targetTypeCodes"] = []string{"T1"}
		}
		plan := nextstep.Object{"anchorObjectId": args["anchorObjectId"], "anchorType": args["anchorTypeCode"], "direction": dir, "relationIri": args["relationIri"], "targetTypes": args["targetTypeCodes"], "maxResults": 20, "physicalStrategy": "FIXED_RELATIONSHIP_JOIN"}
		page := nextstep.Object{"plan": plan, "hits": []any{}, "partial": true, "truncated": false, "nextCursor": "first"}
		body, _ = json.Marshal(page)
		n := run(true)
		if n["tool"] != tool || n["arguments"].(nextstep.Object)["continuation"] != "first" {
			t.Fatal("partial page lost")
		}
		args["continuation"] = "first"
		page["partial"], page["truncated"], page["nextCursor"] = false, true, "second"
		var hits []nextstep.Object
		for k := range 20 {
			hits = append(hits, nextstep.Object{"urbanObjectId": b, "relationshipId": fmt.Sprintf("00000000-0000-4000-8000-%012d", 47+k), "canonicalType": map[string]string{"OUTBOUND": "T2", "INBOUND": "T1"}[dir]})
		}
		page["hits"] = hits[:1]
		body, _ = json.Marshal(page)
		run(false)
		page["hits"] = hits
		body, _ = json.Marshal(page)
		n = run(true)
		if n["tool"] != tool || n["arguments"].(nextstep.Object)["continuation"] != "second" {
			t.Fatal("truncated page lost")
		}
		args["continuation"] = "second"
		status = 403
		run(false)
		status = 409
		if run(false)["reasonCode"] != "REFERENCE_CURSOR_STALE" {
			t.Fatal("stale cursor")
		}
		for _, status = range []int{408, 425, 429, 500, 502, 503, 599} {
			n := run(false)
			if n["action"] != "POLL" || n["tool"] != "ouf.wait" {
				t.Fatal("not waiting", status, n["action"], n["reasonCode"])
			}
		}
		status = 200
		run(false)
		delete(page, "nextCursor")
		runInvalid := func() { body, _ = json.Marshal(page); run(false) }
		runInvalid()
		page["truncated"] = false
		body, _ = json.Marshal(page)
		n = run(true)
		if n["action"] != "DONE" || !strings.Contains(n["userMessage"].(string), "https://review.invalid/trusted-human/reference-doubts/") {
			t.Fatal("missing protected review")
		}
		hits[0]["preview"] = "PRIVATE"
		runInvalid()
		delete(hits[0], "preview")
		plan["direction"] = "PRIVATE"
		runInvalid()
		delete(args, "continuation")
	}
	before := calls
	args["anchorTypeCode"] = "T *"
	run(false)
	if calls != before {
		t.Fatal("wildcard dispatched")
	}
}
