package kernel

import (
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A published practice ends with the read that counts its rows.
func ending(o nextstep.Object) any {
	next := o["next"].(nextstep.Object)
	if next["action"] == "DONE" && o["state"] == "VISIBLE" {
		return "CALL_TOOL"
	}
	return next["action"]
}

func TestCSVContinuationRestart(t *testing.T) {
	enableCodelist255(t)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	for _, scenario := range []string{"rejected", "withdrawing", "withdrawn", "withdrawal drift", "total", "partial", "recheck", "rename", "csv-open", "csv-propose", "csv-reconcile", "anomalies", "replaced", "new revision", "other basis", "wrong receipt", "wrong selector", "wrong link"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pending := chatbotJSON(t, "csv-visible-anomalies")
				after := chatbotJSON(t, "csv-visible-reviewed")
				switch scenario {
				case "withdrawing", "withdrawn", "withdrawal drift":
					for _, k := range []string{"publicationRef", "canonicalType", "outcomeReceiptRef", "anomalyReviewPending", "loadOutcome"} {
						delete(after, k)
					}
					after["state"], after["workflowState"], after["reasonCode"] = "HELD", "WITHDRAWN", "PUBLICATION_WITHDRAWN"
					after["next"] = nextstep.Object{"contract": nextstep.Contract, "action": "BLOCKED", "actor": "HUMAN_THS", "reasonCode": "CSV_WITHDRAWN"}
					if scenario == "withdrawing" {
						after["terminal"], after["resume"], after["workflowState"], after["reasonCode"] = false, pending["resume"], "APPROVED", "READINESS_BACKOFF"
						after["next"] = nextstep.Object{"contract": nextstep.Contract, "action": "POLL", "tool": "source.onboarding.read", "arguments": pending["resume"].(nextstep.Object)["arguments"], "reasonCode": "CSV_SERVICE_WAIT", "pollAfterSeconds": 15, "terminalStates": []string{"BLOCKED"}}
					}
					if scenario == "withdrawal drift" {
						after["receiptRef"] = unitAsset
					}
				case "total":
					pending = chatbotJSON(t, "csv-quarantine-total")
					after = chatbotJSON(t, "csv-read")
					// The draft example belongs to a different file.
					after["profileHash"] = pending["profileHash"]
				case "rename":
					pending = chatbotJSON(t, "csv-read")
					pending["state"], pending["revision"], pending["version"], pending["lockVersion"] = "VERIFIED", 1, 3, 3
					pending["basisHash"], pending["receiptRef"], pending["profileHash"] = after["basisHash"], after["receiptRef"], after["profileHash"]
					pending["reviewUrl"] = "https://ouf.example/trusted-human/onboarding/?view=rename&practice=" + pending["practiceRef"].(string) + "&revision=1"
					pending["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "HUMAN", "alternatives": []any{}, "reasonCode": "CSV_RENAME", "userMessage": sentinel}
					link := pending["reviewUrl"].(string)
					for _, bad := range []string{link + "0", link + "#x", strings.Replace(link, "ouf.example", "other.example", 1), strings.Replace(link, pending["practiceRef"].(string), unitAsset, 1)} {
						pending["reviewUrl"] = bad
						raw, _ := json.Marshal(pending)
						if _, ok := orchestration.ReadCSVContinuation(raw); ok {
							t.Fatal("accepted wrong rename page")
						}
					}
					pending["reviewUrl"] = link
					after = chatbotJSON(t, "csv-read")
					after["profileHash"], after["basisHash"] = pending["profileHash"], chatbotJSON(t, "csv-quarantine-partial")["basisHash"]
					after["state"], after["revision"], after["version"], after["lockVersion"] = "VERIFYING", 2, 4, 4
					after["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "POLL", "reasonCode": "CSV_VERIFYING", "tool": "source.onboarding.read", "arguments": after["resume"].(nextstep.Object)["arguments"], "terminalStates": []string{"VERIFIED", "IN_REVIEW", "BLOCKED", "STALE", "HELD"}, "pollAfterSeconds": 5, "userMessage": sentinel}
				case "rejected", "partial", "recheck", "csv-open", "csv-propose", "csv-reconcile", "new revision", "other basis":
					pending = chatbotJSON(t, "csv-quarantine-partial")
					// Onboarding ChatbotContractTest:698,753-757. Follow the
					// returned read selector through a real MCP session, with
					// the review and publication rebound to the typed file.
					if strings.HasPrefix(scenario, "csv-") {
						receipt := chatbotJSON(t, scenario)
						raw, _ := json.Marshal(receipt)
						c, ok := orchestration.ReadCSVContinuation(raw)
						if !ok || c == nil || !c.IsPracticeRead(c.Next) {
							t.Fatal("missing continuation")
						}
						pending["profileHash"] = c.ProfileHash
						pending["basisHash"] = chatbotJSON(t, "csv-reconcile")["basisHash"]
						if c.ReceiptRef != "" && c.ReceiptRef != pending["receiptRef"] {
							t.Fatal("different receipt")
						}
					}
					deadline := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
					n := pending["next"].(nextstep.Object)
					pending["expiresAt"], n["deadline"], n["human"].(nextstep.Object)["expiresAt"] = deadline, deadline, deadline
					// The sample publication is for another proposal. Keep this revision.
					after["profileHash"], after["basisHash"] = pending["profileHash"], pending["basisHash"]
					if scenario == "rejected" {
						for _, k := range []string{"publicationRef", "canonicalType", "outcomeReceiptRef", "anomalyReviewPending", "loadOutcome"} {
							delete(after, k)
						}
						after["state"], after["workflowState"], after["reasonCode"], after["challengeStatus"] = "REJECTED", "REJECTED", "REVIEW_REJECTED", "REJECTED"
						after["next"] = nextstep.Object{"contract": nextstep.Contract, "action": "DONE", "reasonCode": "CSV_REJECTED", "outcome": "REJECTED_BY_HUMAN"}
					}
					if scenario == "new revision" || scenario == "other basis" {
						after["basisHash"] = "sha256:" + strings.Repeat("e", 64)
						version, _ := pending["version"].(json.Number).Int64()
						if scenario == "new revision" {
							version += 3
						}
						after["version"], after["lockVersion"] = version, version
					}
					if scenario == "recheck" {
						delete(pending, "reviewUrl")
						delete(pending, "challengeId")
						pending["humanReviewPending"], pending["termVerificationWaiting"], pending["termVerificationPending"] = false, true, true
						pending["reasonCode"], pending["allowedActions"] = "DEPENDENCY_RECHECK_REQUIRED", []string{"HUMAN_RECHECK", "READ_AGAIN"}
						n["reasonCode"], n["human"].(nextstep.Object)["decisionKind"] = "CSV_REVIEW_TERMS_WAITING", "RECHECK"
					}
				case "wrong receipt":
					after["outcomeReceiptRef"] = after["receiptRef"]
				case "wrong selector":
					pending["resume"].(nextstep.Object)["arguments"].(nextstep.Object)["onboardingVersionId"] = unitAsset
				case "wrong link":
					pending["reviewUrl"] = "https://example.invalid/trusted-human/onboarding/?challenge=" + unitAsset
				}
				current := pending
				var changed bool
				selector := nextstep.Object{"sourceId": pending["sourceId"], "onboardingVersionId": pending["practiceRef"]}
				gateway := worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					var q nextstep.Object
					if req.CapabilityID != "ouf.managed-source.onboarding.read" || json.Unmarshal(req.Arguments, &q) != nil || analysis.Digest(q) != analysis.Digest(selector) {
						t.Error("wrong read")
					}
					if changed && scenario == "replaced" {
						return orchestration.GatewayResponse{Status: 409, Problem: &orchestration.Problem{Status: 409, Code: "CSV_FILE_CHANGED"}}, nil
					}
					for _, key := range []string{"rowOutcome", "loadOutcome"} {
						if outcome, ok := current[key].(nextstep.Object); ok {
							outcome["private"] = sentinel
							if questions, ok := outcome["questions"].([]any); ok && len(questions) > 0 {
								questions[0].(nextstep.Object)["private"] = sentinel
							}
						}
					}
					current["private"] = sentinel
					current["next"].(nextstep.Object)["private"] = sentinel
					if resume, ok := current["resume"].(nextstep.Object); ok {
						resume["private"] = sentinel
						resume["userMessage"] = sentinel
					}
					return batchDecisionOwnerReply(current)
				})
				connect := func() *mcp.ClientSession {
					service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
					return revisionSessionInProcess(t, service, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.onboarding.read ouf.wait")
				}
				session := connect()
				call := func(tool string, args any) nextstep.Object {
					t.Helper()
					res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
					if err != nil {
						t.Fatal(err)
					}
					wire, _ := json.Marshal(res)
					if strings.Contains(string(wire), sentinel) {
						t.Fatal("private content")
					}
					return ownerObject(res)
				}
				if strings.HasPrefix(scenario, "csv-") {
					receipt := chatbotJSON(t, scenario)
					resume := receipt["resume"].(nextstep.Object)
					if resume["tool"] != "source.onboarding.read" || analysis.Digest(resume["arguments"]) != analysis.Digest(selector) {
						t.Fatal("wrong resume")
					}
					selector = resume["arguments"].(nextstep.Object)
				}
				first := call("source.onboarding.read", selector)
				n := first["next"].(nextstep.Object)
				if scenario == "wrong selector" || scenario == "wrong link" {
					if n["action"] != "BLOCKED" || first["reviewUrl"] != nil {
						t.Fatal(n["action"])
					}
					return
				}
				if pending["rowOutcome"] != nil && first["rowOutcome"] == nil || pending["loadOutcome"] != nil && first["loadOutcome"] == nil {
					t.Fatal("lost public outcome")
				}
				link := pending["reviewUrl"]
				if scenario == "recheck" {
					link = pending["next"].(nextstep.Object)["human"].(nextstep.Object)["reviewUrl"]
					if human, _ := n["human"].(nextstep.Object); human["decisionKind"] != "RECHECK" || human["expiresAt"] != pending["expiresAt"] {
						t.Fatal(n["reasonCode"], human)
					}
				}
				if n["action"] != "WAIT_FOR_HUMAN" || n["tool"] != "ouf.wait" || strings.Count(n["userMessage"].(string), link.(string)) != 1 || strings.Contains(n["userMessage"].(string), "fatto") {
					t.Fatal(n["action"], n["reasonCode"])
				}
				if scenario == "rename" {
					current = chatbotJSON(t, "csv-read")
					for _, k := range []string{"state", "revision", "version", "lockVersion", "basisHash", "receiptRef", "profileHash"} {
						current[k] = pending[k]
					}
					current["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "reasonCode": "PREPARE_SOURCE_REVIEW", "tool": "source.onboarding.review.prepare", "userMessage": sentinel, "arguments": nextstep.Object{"sourceId": pending["sourceId"], "onboardingVersionId": pending["practiceRef"], "expectedVersion": 3, "analysisId": analysis.Digest("table")}}
				}
				if scenario == "anomalies" || scenario == "rename" {
					unchanged := call("ouf.wait", n["arguments"])
					n = unchanged["next"].(nextstep.Object)
					wire, _ := json.Marshal(unchanged)
					if unchanged["changed"] != false || n["action"] != "POLL" || strings.Contains(string(wire), pending["reviewUrl"].(string)) {
						t.Fatal("duplicate invitation", n["action"], n["reasonCode"])
					}
				}
				changed, current = true, after
				session = connect()
				result := call("ouf.wait", n["arguments"])
				next := result["next"].(nextstep.Object)
				obs, _ := result["observation"].(nextstep.Object)
				switch scenario {
				case "wrong receipt", "other basis", "withdrawal drift":
					if next["reasonCode"] != "WAIT_RESOURCE_CHANGED" {
						t.Fatal(next["reasonCode"])
					}
				case "replaced":
					if next["reasonCode"] != "CSV_FILE_CHANGED" || !strings.Contains(next["userMessage"].(string), "originale") {
						t.Fatal(next["reasonCode"])
					}
				default:
					if scenario == "rejected" && (next["outcome"] != "REJECTED_BY_HUMAN" || !strings.Contains(next["userMessage"].(string), "rifiutata")) {
						t.Fatal(next)
					}
					if scenario == "withdrawing" && !strings.Contains(strings.ToLower(next["userMessage"].(string)), "ritiro") {
						t.Fatal(next["reasonCode"], next["userMessage"])
					}
					if result["changed"] != true || obs["practiceRef"] != pending["practiceRef"] || obs["terminal"] != after["terminal"] || next["action"] != ending(after) {
						t.Fatal("resume", result["changed"], obs["terminal"], next["action"], next["reasonCode"])
					}
				}
			})
		})
	}
}

// Exercise the batch read, durable checkpoint and the same wait after
// reconnecting. The owner examples use the profile of a different file.
func TestCSVContinuationBatchRestart(t *testing.T) {
	epochSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 2)
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
		start := table.store.start
		p := start.CSV.Pin
		sample := func(name string) nextstep.Object {
			o := chatbotJSON(t, name)
			o["practiceRef"], o["onboardingVersionId"], o["sourceId"], o["profileHash"] = p.PracticeRef, p.PracticeRef, p.SourceID, p.ProfileHash
			if resume, ok := o["resume"].(nextstep.Object); ok {
				resume["arguments"] = nextstep.Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}
			}
			return o
		}
		current := sample("csv-visible-anomalies")
		table.store.head = &analysis.CSVRevision{State: "IN_REVIEW", Revision: 1, OwnerVersion: 4, Started: time.Now(), Delivery: analysis.CSVReceived, Receipt: current["receiptRef"].(string), BasisHash: current["basisHash"].(string), Reading: &analysis.CSVReading{}, Basis: []byte(`{"plan":{}}`)}
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var args nextstep.Object
			if r.CapabilityID != "ouf.managed-source.onboarding.read" || json.Unmarshal(r.Arguments, &args) != nil || args["onboardingVersionId"] != p.PracticeRef || args["sourceId"] != p.SourceID {
				t.Error("wrong practice", r.CapabilityID)
			}
			return batchDecisionOwnerReply(current)
		})
		call := func(tool string, args any) nextstep.Object {
			t.Helper()
			session := table.connect(t)
			defer session.Close()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			obj := ownerObject(res)
			if res.IsError {
				t.Fatal(obj["code"])
			}
			return obj
		}
		body := call("source.analysis.read", nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"})
		step, _ := body["next"].(nextstep.Object)
		data, _ := body["data"].(nextstep.Object)
		if step["action"] != "WAIT_FOR_HUMAN" || data["terminal"] != false || data["resume"] == nil {
			t.Fatal("not waiting", step["action"], step["reasonCode"], body["station"])
		}
		raw, _ := json.Marshal(table.store.head)
		var saved analysis.CSVRevision
		if json.Unmarshal(raw, &saved) != nil || saved.Closed() || saved.Continuation == nil {
			t.Fatal("lost checkpoint")
		}
		table.store.head = &saved
		current = sample("csv-visible-reviewed")
		done := call("ouf.wait", step["arguments"])
		step, _ = done["next"].(nextstep.Object)
		obs, _ := done["observation"].(nextstep.Object)
		data, _ = obs["data"].(nextstep.Object)
		search, _ := step["arguments"].(nextstep.Object)
		if done["changed"] != true || step["action"] != "CALL_TOOL" || step["tool"] != "urban.object.search" ||
			search["practiceRef"] != p.PracticeRef || search["sourceId"] != p.SourceID || search["publicationRef"] != current["publicationRef"] || search["canonicalType"] != current["canonicalType"] || search["limit"] != json.Number("1") ||
			data["terminal"] != true || data["practiceRef"] != p.PracticeRef || data["resume"] != nil || !table.store.head.Closed() {
			t.Fatal("not concluded", step["action"], step["reasonCode"], data["terminal"], search)
		}
		// An unchanged observation preserves the closed result.
		read := nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}
		visible := current
		step, _ = call("source.analysis.read", read)["next"].(nextstep.Object)
		if step["reasonCode"] != "CSV_VISIBLE" {
			t.Fatal("closed result lost", step["action"], step["reasonCode"])
		}
		// The person withdraws it later. The chat must not keep saying that it is visible.
		current = sample("csv-visible-reviewed")
		for _, k := range []string{"outcomeReceiptRef", "publicationRef", "canonicalType", "anomalyReviewPending", "loadOutcome"} {
			delete(current, k)
		}
		current["state"], current["workflowState"], current["reasonCode"], current["allowedActions"] = "HELD", "WITHDRAWN", "PUBLICATION_WITHDRAWN", []any{"NONE"}
		current["next"] = nextstep.Object{"action": "BLOCKED", "actor": "HUMAN_THS", "contract": "ouf.next-step.v1", "reasonCode": "CSV_WITHDRAWN", "alternatives": []any{}, "userMessage": "Ritirata."}
		gone := call("source.analysis.read", read)
		step, _ = gone["next"].(nextstep.Object)
		if msg, _ := step["userMessage"].(string); step["action"] != "BLOCKED" || step["reasonCode"] != "CSV_WITHDRAWN" || !strings.Contains(msg, "ritirata") {
			t.Fatal("withdrawal not told", step["action"], step["reasonCode"], msg)
		}
		// After restart a stale visible observation cannot undo the saved withdrawal.
		raw, err := json.Marshal(table.store.head)
		var withdrawn analysis.CSVRevision
		if err != nil || json.Unmarshal(raw, &withdrawn) != nil || !analysis.CSVWithdrawal(withdrawn.Continuation) {
			t.Fatal("withdrawal checkpoint lost")
		}
		table.store.head = &withdrawn
		current = visible
		step, _ = call("source.analysis.read", read)["next"].(nextstep.Object)
		if step["action"] != "BLOCKED" || step["reasonCode"] != "CSV_WITHDRAWN" {
			t.Fatal("withdrawal lost after restart", step["action"], step["reasonCode"])
		}
	})
}

func TestCSVContinuationTools(t *testing.T) {
	epochSettings(t)
	table := newJourney(t, "tutti", 2)
	session := table.connect(t)
	defer session.Close()
	list, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, tool := range list.Tools {
		switch tool.Name {
		case "source.onboarding.read", "ouf.wait", "source.analysis.read":
			wire, err := json.Marshal(tool.OutputSchema)
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"practiceRef", "profileHash", "basisHash", "receiptRef", "challengeStatus", "anomalyReviewPending", "outcomeReceiptRef", "resume", "terminal"} {
				if !strings.Contains(string(wire), `"`+key+`"`) {
					t.Errorf("%s missing %s", tool.Name, key)
				}
			}
			if !strings.Contains(tool.Description, "terminal=true") {
				t.Errorf("%s missing guidance", tool.Name)
			}
			found[tool.Name] = true
		}
	}
	if len(found) != 3 {
		t.Fatal("missing tools", found)
	}
}
