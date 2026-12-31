package kernel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestReferenceCSVContinuation(t *testing.T) {
	enableCodelist255(t)
	t.Setenv(manifest.ReferencesSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	pending := chatbotJSON(t, "csv-quarantine-partial")
	after := chatbotJSON(t, "csv-visible-reviewed")
	end := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	step := pending["next"].(nextstep.Object)
	pending["expiresAt"], step["deadline"], step["human"].(nextstep.Object)["expiresAt"] = end, end, end
	current := pending
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.managed-source.onboarding.read" {
			t.Error("unexpected dispatch")
		}
		return batchDecisionOwnerReply(current)
	})
	svc := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, "ouf.managed-source.onboarding.read ouf.wait")
	defer session.Close()
	read := func(action string) string {
		t.Helper()
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: nextstep.Object{"sourceId": current["sourceId"], "onboardingVersionId": current["practiceRef"]}})
		if err != nil || res.IsError {
			t.Fatal("failed practice read")
		}
		n := checkStep(t, res)
		if n["action"] != action {
			t.Fatal("lost practice state", n["reasonCode"])
		}
		msg, _ := n["userMessage"].(string)
		return msg
	}
	pending["referenceReviewPending"] = true
	if msg := read("WAIT_FOR_HUMAN"); strings.Count(msg, pending["reviewUrl"].(string)) != 1 || !strings.Contains(msg, "collegamenti") || strings.Contains(msg, "/references/") {
		t.Error("use the current challenge once")
	}
	current = after
	if strings.Contains(read("CALL_TOOL"), "/references/") {
		t.Error("no review required")
	}
	after["referenceReviewPending"] = true
	if msg := read("CALL_TOOL"); !strings.Contains(msg, "https://ouf.example/trusted-human/onboarding/references/?practice="+after["practiceRef"].(string)) || strings.Contains(msg, "hai finito") {
		t.Error("missing post-publication review")
	}
}

func TestReferencePublishedPractice(t *testing.T) {
	csvOutcomeSettings(t)
	t.Setenv(manifest.ReferencesSetting, "true")
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		pin := table.store.start.CSV.Pin
		body := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 1)
		body["workflowState"], body["reasonCode"], body["allowedActions"] = "ACTIVE", "PUBLICATION_ACTIVE", []string{"NONE"}
		body["publishedDataUrl"] = "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		const path = "/trusted-human/onboarding/references/?practice="
		want := "https://review.invalid" + path + pin.PracticeRef
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.CapabilityID != "ouf.managed-source.onboarding.read" {
				t.Fatal("unexpected work")
			}
			return batchDecisionOwnerReply(body)
		})
		session := table.connect(t)
		defer session.Close()
		read := func(pending bool) {
			t.Helper()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}})
			if err != nil || res.IsError {
				t.Fatal("read failed")
			}
			n := checkStep(t, res)
			msg, _ := n["userMessage"].(string)
			if n["action"] != "DONE" || n["reasonCode"] != "CSV_VISIBLE" || strings.Contains(msg, want) != pending || utf8.RuneCountInString(msg) > 400 {
				t.Errorf("unexpected review action %v reason %v, want invitation %v", n["action"], n["reasonCode"], pending)
			}
			wire, _ := json.Marshal(res)
			for _, private := range []string{"PRIVATE", "optionId", "ruleId", "ReferenceQuestionsV1", "nextCursor", "previewHash", "referenceReviewPending"} {
				if bytes.Contains(wire, []byte(private)) {
					t.Error("private data in practice response", private)
				}
			}
		}
		read(false)
		body["referenceReviewPending"] = true
		read(true)
		body["referenceReviewPending"] = false
		read(false)
		body["referenceReviewPending"] = nextstep.Object{"options": []any{"PRIVATE"}}
		body["referenceQuestions"] = nextstep.Object{"items": []any{nextstep.Object{"options": []any{"PRIVATE"}}}, "nextCursor": "PRIVATE"}
		body["referenceReviewUrl"] = "https://review.invalid/PRIVATE"
		body["fileName"] = "PRIVATE.csv"
		read(false)
	})
}

func TestReferencePrivateDocuments(t *testing.T) {
	t.Setenv(manifest.ReferencesSetting, "true")
	for _, name := range []string{"ReferenceQuestionsV1", "ReferenceLocalPreviewResultV1", "ReferenceKeysPageV1", "ReferenceCandidatesPageV1", "ReferencePreparationV1"} {
		raw, err := os.ReadFile("../analysis/testdata/reference-discovery/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if got := projectCSVOnboarding(raw); string(got) != "{}" {
			t.Errorf("private response %s", name)
		}
		wrapped, _ := json.Marshal(nextstep.Object{"state": "PASS", "extra": []any{json.RawMessage(raw)}})
		if got := projectCSVOnboarding(wrapped); string(got) != `{"extra":[{}],"state":"PASS"}` {
			t.Errorf("private document in practice %s", name)
		}
	}
}

func TestReferenceSemanticGet(t *testing.T) {
	t.Setenv(manifest.ReferencesSetting, "true")
	raw, err := os.ReadFile("../analysis/testdata/reference-discovery/definition.json")
	var def nextstep.Object
	if err != nil || json.Unmarshal(raw, &def) != nil {
		t.Fatal("definition")
	}
	in := nextstep.Object{"semanticId": "https://v.invalid/definitions/cameraCabinet", "revisionId": def["revisionId"], "publicationSetId": "00000000-0000-4000-8000-000000000035"}
	owner := nextstep.Object{"artifact_type": "RELATIONSHIP", "status": "ACTIVE", "semantic_id": in["semanticId"], "revision_id": def["revisionId"], "publication_set_id": in["publicationSetId"], "definition": def}
	owner["referenceQuestions"] = nextstep.Object{"contract": "ReferenceQuestionsV1", "items": []any{nextstep.Object{"question": "PRIVATE"}}}
	owner["referencePreview"] = nextstep.Object{"fileName": "PRIVATE", "examples": []any{"PRIVATE"}}
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.CapabilityID != "ouf.semantic.consultation.read" {
			t.Error("unexpected dispatch")
		}
		return batchDecisionOwnerReply(owner)
	})
	svc := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, "ouf.semantic.read ouf.semantic.consultation.read urban.object.related_search")
	defer session.Close()
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "semantic.get", Arguments: in})
	if err != nil || res.IsError {
		t.Fatal("failed semantic read")
	}
	n := checkStep(t, res)
	if wire, _ := json.Marshal(res); bytes.Contains(wire, []byte("PRIVATE")) {
		t.Error("private review in semantic read")
	}
	options, _ := n["alternatives"].([]any)
	if len(options) != 2 {
		t.Fatal("directions lost", n["action"], n["reasonCode"])
	}
	for i, dir := range []string{"OUTBOUND", "INBOUND"} {
		option := options[i].(nextstep.Object)
		args := option["arguments"].(nextstep.Object)
		if option["tool"] != "urban.object.related_search" || len(args) != 2 || args["relationIri"] != def["iri"] || args["direction"] != dir {
			t.Fatal("incorrect direction")
		}
	}
}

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
	for k, v := range (nextstep.Object{"limit": 0, "targetTypeCodes": []string{"T", "T"}, "anchorObjectId": "00000000-0000-0000-0000-000000000000", "direction": "BOTH", "relationIri": "relative", "continuation": strings.Repeat("x", 257), "anchorTypeCode": "T *", "applicationSessionRef": strings.Repeat("s", 129)}) {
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

func TestReferenceTypeGrammar(t *testing.T) {
	for _, code := range []string{"T2", "urn:t:a?b", "https://example.org/a%20b?q=%3F#c", "urn:" + strings.Repeat("è", 252)} {
		if !referenceType(code) {
			t.Errorf("rejected %q", code)
		}
	}
	for _, code := range []string{"", "urn:" + strings.Repeat("a", 253), "T*", "T\u00a0A", "A\x7f", "T%20", "urn:a%", "urn:a%xx", "urn:a%20<", "1a:b%20"} {
		if referenceType(code) {
			t.Errorf("accepted %q", code)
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
	var plain nextstep.Object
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
		plain = nil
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
			args["anchorTypeCode"] = "urn:" + strings.Repeat("a", 252)
			args["targetTypeCodes"] = []any{"https://example.org/t?" + strings.Repeat("b", 150) + "%20"}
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
			hits = append(hits, nextstep.Object{"urbanObjectId": b, "relationshipId": fmt.Sprintf("00000000-0000-4000-8000-%012d", 47+k), "canonicalType": args["targetTypeCodes"].([]any)[0]})
		}
		page["hits"] = hits[:1]
		body, _ = json.Marshal(page)
		run(false)
		page["hits"] = hits
		body, _ = json.Marshal(page)
		n = run(true)
		if n["tool"] != tool || n["arguments"].(nextstep.Object)["continuation"] != "second" || !strings.Contains(n["userMessage"].(string), "incompleto") {
			t.Fatal("truncated page lost")
		}
		args["continuation"] = "second"
		for _, status = range []int{403, 400, 404} {
			before := calls
			if n = run(false); n["action"] != "BLOCKED" || n["arguments"] != nil || calls != before+1 {
				t.Fatal("denied or invalid continuation", status)
			}
		}
		status = 409
		before := calls
		if n = run(false); n["reasonCode"] != "REFERENCE_CURSOR_STALE" || n["action"] != "BLOCKED" || n["arguments"] != nil || calls != before+1 {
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
		for _, cursor := range []any{nil, "", "bad cursor"} {
			page["nextCursor"] = cursor
			runInvalid()
		}
		delete(page, "nextCursor")
		page["partial"] = true
		runInvalid()
		page["partial"] = false
		body, _ = json.Marshal(page)
		n = run(true)
		if n["action"] != "DONE" || n["reasonCode"] != "RELATED_OBJECTS_READ" || n["arguments"] != nil ||
			!strings.Contains(n["userMessage"].(string), "incompleto") || analysis.Digest(plain["hits"]) != analysis.Digest(hits) {
			t.Fatal("missing hits or truncation notice", n)
		}
		page["truncated"] = false
		body, _ = json.Marshal(page)
		n = run(true)
		if n["action"] != "DONE" || strings.Contains(n["userMessage"].(string), "/trusted-human/") {
			t.Fatal("related search does not attest a pending review")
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
