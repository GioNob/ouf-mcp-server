package kernel

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestCSVHeaderWait(t *testing.T) {
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	for _, scenario := range []string{"contract", "consecutive", "isolated", "owner floor"} {
		t.Run(scenario, func(t *testing.T) { testCSVHeaderWait(t, scenario) })
	}
}

func testCSVHeaderWait(t *testing.T, scenario string) {
	synctest.Test(t, func(t *testing.T) {
		const preview = "source.file.preview"
		const base = "https://ouf.example/trusted-human/managed-files/"
		const reason = "CSV_HEADER_CONFIRMATION_REQUIRED"
		ready := chatbotJSON(t, "csv-profile")
		args := nextstep.Object{"assetId": ready["assetId"], "profileId": ready["profileId"]}
		link := base + "?assetId=" + args["assetId"].(string) + "&profileId=" + args["profileId"].(string)
		end := time.Now().Add(15 * time.Minute)
		deadline := end.Format(time.RFC3339Nano)
		pending := nextstep.Object{
			"actor": "HUMAN_THS", "allowedActions": []string{"WAIT_HUMAN_REVIEW", "READ_AGAIN"},
			"assetId": args["assetId"], "profileId": args["profileId"], "profileVersion": 1,
			"workflowState": "PROFILE_AVAILABLE", "format": "CSV", "headerConfirmationRequired": true,
			"reasonCode": "HUMAN_DECISION_PENDING", "reviewUrl": link, "waitUntil": deadline,
			"next": nextstep.Object{"contract": "ouf.next-step.v1", "action": "WAIT_FOR_HUMAN", "actor": "HUMAN_THS",
				"reasonCode": reason, "tool": "ouf.wait", "arguments": args, "deadline": deadline,
				"human": nextstep.Object{"decisionKind": "CHOOSE_FILE", "reviewUrl": link}},
			// A mistaken owner must not be able to publish a first row as the schema.
			"columns":     []any{nextstep.Object{"name": "Mario", "dataType": "STRING"}, nextstep.Object{"name": "Rossi", "dataType": "STRING"}},
			"userMessage": sentinel, "unitSummary": ready["unitSummary"],
		}
		current := pending
		var status, reads int
		retryAfter := "20"
		confirmed := end.Add(-8 * time.Minute)
		gateway := worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			reads++
			var q nextstep.Object
			if json.Unmarshal(req.Arguments, &q) != nil {
				t.Error("invalid selector")
			}
			if req.CapabilityID == "ouf.managed-source.file.profile" && q["assetId"] == args["assetId"] {
				return batchDecisionOwnerReply(current)
			}
			if req.CapabilityID != "ouf.managed-source.preview" {
				t.Errorf("unexpected read %s", req.CapabilityID)
			}
			if q["view"] == "UNIT" && current["headerConfirmationRequired"] == true {
				return batchDecisionOwnerReply(current)
			}
			if q["view"] == "UNIT" {
				return batchDecisionOwnerReply(chatbotJSON(t, "csv-unit-0"))
			}
			if analysis.Digest(q) != analysis.Digest(args) {
				t.Errorf("wrong selector %v", q)
			}
			if status == -1 {
				return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
			}
			if status == 503 {
				return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: "SOURCE_UNAVAILABLE", RetryAfter: retryAfter}}, nil
			}
			if status != 0 {
				return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: "ONB_FILE_PROFILE_NOT_FOUND"}}, nil
			}
			if scenario == "consecutive" && !time.Now().Before(confirmed) {
				return batchDecisionOwnerReply(ready)
			}
			return batchDecisionOwnerReply(current)
		})
		connect := func(principal, tenant string) *mcp.ClientSession {
			t.Helper()
			service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			handler, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), service, base)
			if err != nil {
				t.Fatal(err)
			}
			identity := analysis.Scope{Service: "ouf-chatgpt", Principal: principal, Tenant: tenant}
			return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{governedTestHandler(handler, identity, "ouf.managed-source.preview ouf.managed-source.file.profile")}})
		}
		session := connect("user-a", "tenant-a")
		call := func(client *mcp.ClientSession, tool string, input any) nextstep.Object {
			t.Helper()
			result, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: input})
			if err != nil {
				t.Fatal(err)
			}
			checkFileWire(t, result)
			raw, _ := json.Marshal(result)
			if strings.Contains(string(raw), "Mario") || strings.Contains(string(raw), "Rossi") {
				t.Fatal("first row disclosed")
			}
			return ownerObject(result)
		}
		waitArgs := func(body nextstep.Object) nextstep.Object {
			t.Helper()
			n, _ := body["next"].(nextstep.Object)
			h, _ := n["human"].(nextstep.Object)
			a, _ := n["arguments"].(nextstep.Object)
			m, _ := n["userMessage"].(string)
			if n["action"] != "WAIT_FOR_HUMAN" || n["actor"] != "HUMAN_THS" || n["reasonCode"] != reason ||
				n["tool"] != "ouf.wait" || len(a) != 1 || a["waitRef"] == nil || n["deadline"] != deadline ||
				h["reviewUrl"] != link || h["decisionKind"] != "CHOOSE_FILE" || !strings.Contains(m, link) ||
				!strings.Contains(m, "prima riga") || strings.Contains(m, "fatto") {
				t.Fatalf("expected signed header wait, got %v %v %v %v %v vs %v %v %q (args %d)", n["action"], n["actor"], n["reasonCode"], n["tool"], n["deadline"], deadline, h, m, len(a))
			}
			return a
		}
		first := waitArgs(call(session, preview, args))
		// A backoff can span multiple transport windows. Count owner reads,
		// not calls to ouf.wait.
		observe := func(client *mcp.ClientSession, a nextstep.Object) nextstep.Object {
			t.Helper()
			before := reads
			for range 100 {
				got := call(client, "ouf.wait", a)
				if reads > before || got["next"].(nextstep.Object)["action"] != "WAIT_FOR_HUMAN" {
					return got
				}
				a = waitArgs(got)
			}
			t.Fatal("no owner observation")
			return nil
		}
		if scenario != "contract" {
			a := first
			retryAfter = ""
			status = 503
			switch scenario {
			case "isolated":
				for range 4 {
					a = waitArgs(observe(session, a))
					status = 0
					a = waitArgs(observe(session, a))
					status = 503
				}
				a = waitArgs(observe(session, a))
				status, current = 0, ready
				since := time.Now()
				got := observe(session, a)
				if delay := time.Since(since); delay < 5*time.Second || delay > 6*time.Second || got["changed"] != true {
					t.Fatalf("first retry after recovery should take 5s plus jitter, got %v", delay)
				}
			case "consecutive":
				for range 5 {
					a = waitArgs(observe(session, a))
				}
				status = 0
				got := observe(session, a)
				if got["changed"] != true || got["next"].(nextstep.Object)["reasonCode"] != "SOURCE_UNIT_READY" || !time.Now().Before(end) {
					t.Fatalf("confirmation at minute 7 lost: %v, remaining %v", got["next"], time.Until(end))
				}
			case "owner floor":
				retryAfter = "960"
				a = waitArgs(observe(session, a))
				status, current = 0, ready
				if got := observe(session, a); reads != 2 || got["next"].(nextstep.Object)["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
					t.Fatalf("read before Retry-After: %d reads, %v", reads, got["next"])
				}
			}
			return
		}
		if !strings.Contains(session.InitializeResult().Instructions, reason) {
			t.Fatal("missing automatic continuation instructions")
		}
		pending["workflowState"] = "SUCCEEDED"
		pending["status"] = "SUCCEEDED"
		pending["resultRef"] = args["profileId"]
		pending["jobId"] = unitProfile
		waitArgs(call(session, "source.file.profile", nextstep.Object{"assetId": args["assetId"]}))
		delete(pending, "status")
		delete(pending, "jobId")
		delete(pending, "resultRef")
		pending["workflowState"] = "PROFILE_COLUMNS"
		waitArgs(call(session, preview, nextstep.Object{"profileId": args["profileId"], "view": "UNIT", "unitRef": "table:0"}))
		pending["workflowState"] = "PROFILE_AVAILABLE"
		before := reads
		for _, other := range []*mcp.ClientSession{connect("user-b", "tenant-a"), connect("user-a", "tenant-b")} {
			if got := call(other, "ouf.wait", first); got["code"] != "WAIT_REFERENCE_INVALID" || reads != before {
				t.Fatal("foreign wait", got)
			}
		}
		restarted := connect("user-a", "tenant-a")
		current = ready
		resumed := call(restarted, "ouf.wait", first)
		direct := call(restarted, preview, args)["next"].(nextstep.Object)
		if resumed["changed"] != true || direct["reasonCode"] != "SOURCE_UNIT_READY" || analysis.Digest(resumed["next"]) != analysis.Digest(direct) {
			t.Fatal("confirmation before first wait", resumed, direct)
		}
		unit := call(restarted, preview, direct["arguments"])
		if n := unit["next"].(nextstep.Object); n["tool"] != "source.analysis.plan" || n["reasonCode"] != "PLAN_COLUMN_DISCOVERY" {
			t.Fatal(n)
		}
		for key, value := range (nextstep.Object{"assetId": unitAsset, "profileId": unitProfile, "profileVersion": 2}) {
			original := ready[key]
			ready[key] = value
			got := call(restarted, "ouf.wait", first)
			if got["next"].(nextstep.Object)["reasonCode"] != "WAIT_RESOURCE_CHANGED" || got["observation"] != nil {
				t.Fatal("drift", key, got)
			}
			ready[key] = original
		}
		for _, code := range []int{404, 410} {
			status = code
			got := call(restarted, "ouf.wait", first)
			if got["next"].(nextstep.Object)["action"] != "BLOCKED" || got["observation"] != nil {
				t.Fatal("missing file", got)
			}
		}
		status = 0
		current = pending
		again := waitArgs(call(restarted, "ouf.wait", first))
		status = 503
		delayed := waitArgs(observe(restarted, again))
		status = -1
		since := time.Now()
		delayed = waitArgs(observe(connect("user-a", "tenant-a"), delayed))
		if time.Since(since) < 20*time.Second {
			t.Fatal("Retry-After lost on restart")
		}
		status = 0
		current = ready
		since = time.Now()
		if got := observe(restarted, delayed); time.Since(since) < 15*time.Second || analysis.Digest(got["next"]) != analysis.Digest(direct) {
			t.Fatal("lost retry or selector", time.Since(since), got["changed"])
		}
		current = pending
		pending["waitUntil"] = end.Add(time.Minute).Format(time.RFC3339)
		if got := call(session, "ouf.wait", first); got["next"].(nextstep.Object)["reasonCode"] != "WAIT_DEADLINE_CHANGED" {
			t.Fatal("owner extended the deadline")
		}
		pending["waitUntil"] = deadline
		pending["reviewUrl"] = link + "&extra=unsafe"
		if got := call(session, preview, args); got["next"].(nextstep.Object)["action"] != "BLOCKED" || got["reviewUrl"] != nil {
			t.Fatal("unsafe link", got)
		}
		pending["reviewUrl"] = link
		time.Sleep(time.Until(end))
		before = reads
		if got := call(restarted, "ouf.wait", first); got["next"].(nextstep.Object)["reasonCode"] != "WAIT_DEADLINE_EXPIRED" || reads != before {
			t.Fatal("expired", got)
		}
		if got := call(session, preview, args); got["next"].(nextstep.Object)["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
			t.Fatal("restarted deadline", got)
		}
		pending["reasonCode"] = "WAIT_DEADLINE_EXPIRED"
		pending["allowedActions"] = []string{"READ_AGAIN"}
		pending["next"] = nextstep.Object{"action": "BLOCKED", "reasonCode": "WAIT_DEADLINE_EXPIRED"}
		if n := call(session, preview, args)["next"].(nextstep.Object); n["action"] != "BLOCKED" || n["reasonCode"] != "WAIT_DEADLINE_EXPIRED" || n["tool"] != nil {
			t.Fatal("expired owner receipt", n)
		}
	})
}
