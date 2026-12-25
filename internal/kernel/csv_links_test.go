package kernel

import (
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestCSVLinksContinuation(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting, manifest.CSVPublicLinksSetting} {
		t.Setenv(k, "true")
	}
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		store, pin := table.store, table.store.start.CSV.Pin
		pub := uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)
		store.head = &analysis.CSVRevision{State: "VISIBLE", Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, Started: time.Now(), Reading: &analysis.CSVReading{}, PublicationRef: pub, CanonicalType: "MOD", Basis: json.RawMessage(`{"plan":{"nodes":[{}]}}`)}
		version := 2
		const rows = "urban.object.search"
		const links = "urban.object.related_search"
		var first time.Time
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			switch r.CapabilityID {
			case rows:
				return batchDecisionOwnerReply(nextstep.Object{"publicationRef": pub, "lotId": uuid.NewString(), "sequenceNo": 1, "visibleHash": "sha256:" + strings.Repeat("f", 64), "count": 1, "state": "VISIBLE"})
			case links:
				if first.IsZero() {
					first = time.Now()
					return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE", RetryAfter: "8"}}, nil
				}
				if time.Since(first) < 8*time.Second {
					t.Error("early retry")
				}
				return batchDecisionOwnerReply(nextstep.Object{"unit": "LINKS", "count": 1})
			case "ouf.managed-source.onboarding.read":
				return batchDecisionOwnerReply(nextstep.Object{"analysisId": store.start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": version, "next": nextstep.Object{"action": "DONE", "contract": "ouf.next-step.v1"}})
			}
			t.Fatal("unexpected read")
			return orchestration.GatewayResponse{}, nil
		})
		table.scopes = append(table.scopes, rows, links, "ouf.wait")
		session := table.connect(t)
		defer session.Close()
		contract := nextContract(t)
		call := func(name string, args any) nextstep.Object {
			t.Helper()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
			if err != nil {
				t.Fatal("call failed")
			}
			return checkNext(t, contract, res)
		}
		args := nextstep.Object{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "publicationRef": pub, "canonicalType": "MOD", "limit": 1}
		next := call(rows, args)
		if next["tool"] != links || len(next["arguments"].(nextstep.Object)) != 4 {
			t.Fatal("missing count", next["action"], next["reasonCode"])
		}
		next = call(links, next["arguments"])
		if next["tool"] != "ouf.wait" {
			t.Fatal("missing pause")
		}
		time.Sleep(9 * time.Second)
		next = call("ouf.wait", next["arguments"])
		if next["action"] != "DONE" || !strings.Contains(next["userMessage"].(string), "un collegamento pubblico") {
			t.Fatal("resume", next["action"], next["reasonCode"])
		}
		version++
		if call(rows, args)["tool"] == links {
			t.Fatal("stale revision")
		}
	})
}

func TestCSVLinks(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVPublicLinksSetting} {
		t.Setenv(k, "true")
	}
	const tool = "urban.object.related_search"
	args := nextstep.Object{"sourceId": "s-1", "canonicalType": "MOD", "practiceRef": uuid.NewString(), "publicationRef": uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)}
	status, calls := 200, 0
	body := `{"unit":"LINKS","count":2}`
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		calls++
		var got nextstep.Object
		if r.CapabilityID != tool || r.Identity.Delegation == "" || json.Unmarshal(r.Arguments, &got) != nil || analysis.Digest(got) != analysis.Digest(args) {
			t.Fatal("selector changed")
		}
		if status != 200 {
			return orchestration.GatewayResponse{Status: status, Body: []byte(`{"detail":"PRIVATE"}`), Problem: &orchestration.Problem{Status: status, Code: "PRIVATE", RetryAfter: "90"}}, nil
		}
		return orchestration.GatewayResponse{Status: 200, Body: []byte(body)}, nil
	})
	svc := &orchestration.Service{RequireDelegation: true, Auth: csvSearchAuth{t}, Admission: &statusAdmission{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, tool)
	contract := nextContract(t)
	run := func(success bool) nextstep.Object {
		t.Helper()
		before := calls
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || res.IsError == success {
			t.Fatal("unexpected result", status, calls)
		}
		n := checkNext(t, contract, res)
		if len(args) == 4 && calls != before+1 {
			t.Fatal("missing fresh read")
		}
		if !success && (ownerObject(res)["count"] != nil || n["action"] == "DONE") {
			t.Fatal("stale count")
		}
		wire, _ := json.Marshal(res)
		if strings.Contains(string(wire), "PRIVATE") {
			t.Fatal("owner details")
		}
		if success {
			var plain nextstep.Object
			if n["action"] != "DONE" || len(ownerObject(res)) != 3 || json.Unmarshal([]byte(res.Content[0].(*mcp.TextContent).Text), &plain) != nil || analysis.Digest(plain) != analysis.Digest(res.StructuredContent) || !strings.Contains(n["userMessage"].(string), "I tuoi dati pubblicati") {
				t.Fatal("projection")
			}
		}
		return n
	}
	run(true)
	for _, status = range []int{403, 409, 404, 400, 500, 503} {
		n := run(false)
		delay, _ := n["pollAfterSeconds"].(float64)
		if (status >= 500 || status == 409 || status == 404) && (n["action"] != "POLL" || n["tool"] != "ouf.wait" || delay < 89) {
			t.Fatal("missing recovery", n["action"], n["tool"], n["reasonCode"], n["pollAfterSeconds"])
		}
		if status < 500 && status != 409 && status != 404 && n["action"] == "POLL" {
			t.Fatal("permanent failure retried", status)
		}
	}
	status = 200
	body = `{"count":0,"unit":"LINKS"}`
	if !strings.Contains(run(true)["userMessage"].(string), "riservati") {
		t.Fatal("reserved")
	}
	for _, body = range []string{`{"unit":"LINKS","count":null}`, `{"unit":"LINKS","count":-1}`, `{"unit":"LINKS","count":1.0}`, `{"unit":"LINKS","count":"1"}`, `{"unit":"LINKS","count":1,"count":2}`, `{"unit":"LINKS","count":1,"next":"PRIVATE"}`, `{"unit":"ROWS","count":1}`, `{"hits":[]}`} {
		run(false)
	}
	before := calls
	for _, k := range []string{"limit", "openLinksV1", "anchorObjectId"} {
		args[k] = true
		run(false)
		delete(args, k)
	}
	if calls != before {
		t.Fatal("unexpected admission")
	}
}
