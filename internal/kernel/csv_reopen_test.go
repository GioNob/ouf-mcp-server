package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A new policy version cannot carry on a file work whose mandate is over. The
// client reaches a new one from the saved file by following next, unless the
// owner refuses it. With a live mandate the work goes on (csv_epoch_test.go).
func TestCSVReopensAfterPermissionChange(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, denied := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			table := newJourney(t, "tutti", 1)
			p := table.store.start.Profile
			unit := table.store.start.CSV.Pin.Unit
			table.store.start.Epoch, table.store.start.Mandate.State = analysis.Digest("before"), "EXPIRED"
			table.store.draft.Start.Epoch = table.store.start.Epoch
			table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.CapabilityID != "ouf.managed-source.preview" {
					t.Fatal("work on the closed analysis", r.CapabilityID)
				}
				if denied {
					return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
				}
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "headerConfirmed": true, "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": nextstep.Object{"assetId": unitAsset}, "unitRef": unit.UnitRef, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash,
					"offset": 0, "columnCount": 1, "columns": []nextstep.Object{{"ordinal": 0, "name": "codice"}}, "hasMore": false})
			})
			session := table.connect(t)
			defer session.Close()
			call := func(tool string, args any) (nextstep.Object, *mcp.CallToolResult) {
				res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
				if err != nil {
					t.Fatal(err)
				}
				next, _ := ownerObject(res)["next"].(nextstep.Object)
				return next, res
			}
			for _, view := range []string{"ROW_MODEL", "TABLE_DRAFT"} {
				next, res := call("source.analysis.read", nextstep.Object{"analysisId": table.id, "view": view})
				args, _ := next["arguments"].(nextstep.Object)
				if !strings.Contains(fmt.Sprint(next["userMessage"]), "scadut") {
					t.Error(next["userMessage"])
				}
				msg, _ := next["userMessage"].(string)
				if !res.IsError || next["action"] != "CALL_TOOL" || next["tool"] != "source.file.preview" || args["profileId"] != p.ProfileID || args["unitRef"] != p.UnitRef || !strings.Contains(msg, "Il file è salvo") {
					raw, _ := json.Marshal(next)
					t.Fatal(view, string(raw))
				}
				next, res = call("source.file.preview", args)
				if denied {
					if !res.IsError || next["action"] != "BLOCKED" {
						t.Fatal("refusal hidden", next)
					}
					continue
				}
				args, _ = next["arguments"].(nextstep.Object)
				if next["tool"] != "source.analysis.plan" || args["mode"] != analysis.BatchMode || args["replanOf"] != nil || args["commandKey"] == nil {
					t.Fatal("no new analysis", next)
				}
			}
		})
	}
}

// The mandate is over here too. With a live one see csv_epoch_test.go.
// Once a proposal may have reached the practice, a new analysis would only
// conflict. The client reads the practice instead and never goes in circles.
func TestCSVPermissionChangeByPhase(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	const reopen, watch, card, count, stop = "source.file.preview", "POLL", "WAIT_FOR_HUMAN", "urban.object.search", "BLOCKED"
	type phase struct {
		name, state, delivery, owner, want string
		revision                           int64
		practice                           int64 // Revision known to the practice.
	}
	phases := []phase{
		{"none", "", "", "", reopen, 0, 0},
		{"prepared", analysis.CSVPrepared, analysis.DeliveryPrepared, "", reopen, 1, 0},
		{"held before sending", "HELD", analysis.DeliveryPrepared, "", reopen, 1, 0},
		{"refused", analysis.CSVRefused, analysis.DeliveryRefused, "", reopen, 1, 0},
		{"second prepared", analysis.CSVPrepared, analysis.DeliveryPrepared, "CHANGES_REQUESTED", stop, 2, 1},
		{"second refused", analysis.CSVRefused, analysis.DeliveryRefused, "CHANGES_REQUESTED", stop, 2, 1},
		{"uncertain, not received", analysis.CSVUncertain, analysis.DeliveryUncertain, "PINNED", stop, 1, 0},
		{"uncertain, received", analysis.CSVUncertain, analysis.DeliveryUncertain, "VERIFYING", watch, 1, 1},
		{"held after sending", "HELD", analysis.DeliveryUncertain, "VERIFYING", watch, 1, 1},
		{"verifying", "VERIFYING", analysis.CSVReceived, "VERIFYING", watch, 1, 1},
		{"verified", "PASS", analysis.CSVReceived, "VERIFIED", stop, 1, 1},
		{"blocked check", "BLOCKED", analysis.CSVReceived, "BLOCKED", stop, 1, 1},
		{"review", "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", card, 1, 1},
		{"review expired", "IN_REVIEW", analysis.CSVReceived, "EXPIRED", stop, 1, 1},
		{"review approved meanwhile", "IN_REVIEW", analysis.CSVReceived, "RUNNING", watch, 1, 1},
		{"changes full", "CHANGES_REQUESTED", analysis.CSVReceived, "CHANGES_REQUESTED", stop, 1, 1},
		{"changes", "CHANGES_REQUESTED", analysis.CSVReceived, "CHANGES_REQUESTED", stop, 1, 1},
		{"stale", "STALE", analysis.CSVReceived, "STALE", stop, 1, 1},
		{"rejected", "REJECTED", analysis.CSVReceived, "REJECTED", stop, 1, 1},
		{"revoked", "REVOKED", analysis.CSVReceived, "REVOKED", stop, 1, 1},
		{"cancelled", "CANCELLED", analysis.CSVReceived, "CANCELLED", stop, 1, 1},
		{"load blocked", analysis.CSVExecutionBlocked, analysis.CSVReceived, "BLOCKED", stop, 1, 1},
		{"load held", "HELD", analysis.CSVReceived, "HELD", watch, 1, 1},
		{"visible", "VISIBLE", analysis.CSVReceived, "VISIBLE", count, 1, 1},
		{"unknown", "RUNNING", analysis.CSVReceived, "SOMETHING_NEW", stop, 1, 1},
	}
	for _, state := range []string{"APPROVED", "CANDIDATE_FROZEN", "RESERVED", "COMPATIBLE", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED"} {
		phases = append(phases, phase{state, state, analysis.CSVReceived, state, watch, 1, 1})
	}
	for _, p := range phases {
		for _, answer := range []string{"ok", "denied", "busy"} {
			if p.want == reopen && answer != "ok" {
				continue // Nothing is read.
			}
			if answer != "ok" && (p.state == p.owner && p.want == watch && p.state != "RUNNING" && p.state != "VERIFYING" && p.state != "HELD" || p.name == "review expired" || p.name == "review approved meanwhile") {
				continue // Another phase has the same saved state and failure.
			}
			t.Run(p.name+"/"+answer, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					table := newJourney(t, "tutti", 1)
					store := table.store
					store.start.Epoch, store.start.Mandate.State = analysis.Digest("before"), "EXPIRED"
					store.draft.Start.Epoch = store.start.Epoch
					basis := "sha256:" + analysis.Digest("basis")
					if p.state != "" {
						store.head = &analysis.CSVRevision{State: p.state, Delivery: p.delivery, Revision: p.revision, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}}
						if p.delivery == analysis.CSVReceived {
							store.head.Receipt = unitAsset
						}
					}
					saved := analysis.Digest(store.head)
					reads := 0
					table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						if r.CapabilityID != "ouf.managed-source.onboarding.read" || p.want == reopen {
							t.Fatal("work on the closed analysis", r.CapabilityID)
						}
						reads++
						switch answer {
						case "denied":
							return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
						case "busy":
							return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
						}
						v := practiceReply(table, basis, p.owner, p.practice)
						if p.name == "changes full" {
							v["terminal"], v["practiceRef"], v["challengeStatus"] = false, v["onboardingVersionId"], "COMPLETED"
							v["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "reasonCode": "REVISE_PROPOSAL"}
							v["resume"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "reasonCode": "CSV_READ_PRACTICE", "tool": "source.onboarding.read", "arguments": nextstep.Object{"sourceId": v["sourceId"], "onboardingVersionId": v["practiceRef"]}}
							raw, _ := json.Marshal(v)
							if c, ok := orchestration.ReadCSVContinuation(raw); !ok || c == nil {
								t.Fatal("invalid fixture")
							}
						}
						return batchDecisionOwnerReply(v)
					})
					session := table.connect(t)
					defer session.Close()
					call := func(args any) nextstep.Object {
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: args})
						if err != nil {
							t.Fatal(err)
						}
						return checkStep(t, res)
					}
					next := call(nextstep.Object{"analysisId": table.id, "view": "STATUS"})
					if p.want == reopen {
						if next["tool"] != reopen {
							t.Fatal("not reopened", next)
						}
						return
					}
					args, _ := next["arguments"].(nextstep.Object)
					if next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" || args["view"] != "ROW_MODEL" {
						t.Fatal("the practice is hidden", next)
					}
					next = call(args)
					msg, _ := next["userMessage"].(string)
					want := p.want
					if answer == "denied" {
						want = stop
					}
					if answer == "busy" {
						want = watch
					}
					if reads != 1 || next["action"] != want && next["tool"] != want || strings.Contains(msg, "riapro") || msg == "" {
						t.Fatal(reads, "want", want, "got", next)
					}
					if want == stop {
						alternatives, _ := next["alternatives"].([]any)
						for _, a := range alternatives {
							if tool := a.(nextstep.Object)["tool"]; tool != nil {
								t.Fatal("a stop that calls a tool", tool)
							}
						}
					}
					// A practice that does not move is followed through every wait.
					for range 2 {
						if next["tool"] != "ouf.wait" {
							break
						}
						before := time.Now()
						next = waitStep(t, session, next)
						if (next["action"] != want || next["tool"] != "ouf.wait") && next["tool"] != "source.analysis.read" {
							t.Fatal("the wait lost the practice", next)
						}
						if !time.Now().After(before) {
							t.Fatal("a wait without a pause")
						}
						if next["tool"] == "source.analysis.read" {
							next = call(next["arguments"])
						}
					}
					if analysis.Digest(store.head) != saved {
						t.Fatal("the closed analysis advanced")
					}
				})
			})
		}
	}
}

func checkStep(t *testing.T, res *mcp.CallToolResult) nextstep.Object {
	next, _ := ownerObject(res)["next"].(nextstep.Object)
	raw, _ := json.Marshal(next)
	var step nextstep.Object
	if json.Unmarshal(raw, &step) != nil || nextContract(t).Validate(step) != nil {
		t.Fatal("invalid next", string(raw))
	}
	return step
}

func waitStep(t *testing.T, session *mcp.ClientSession, next nextstep.Object) nextstep.Object {
	t.Helper()
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]})
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return checkStep(t, res)
}

// practiceReply is the owner's public reading of the practice.
func practiceReply(table journeyTable, basis, state string, revision int64) nextstep.Object {
	pin := table.store.start.CSV.Pin
	v := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": 3, "lockVersion": 3, "revision": revision, "basisHash": basis, "state": state, "receiptRef": unitAsset, "next": table.owner.done}
	switch state {
	case "VERIFYING":
		v["version"], v["lockVersion"] = 2, 2
		delete(v, "receiptRef")
	case "IN_REVIEW":
		v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
	case "EXPIRED":
		v["state"], v["expiresAt"], v["challengeStatus"], v["challengeExpired"], v["challengeRenewable"] = "IN_REVIEW", time.Now().Add(-time.Hour), "EXPIRED", true, true
	case "CHANGES_REQUESTED":
		v["version"], v["lockVersion"] = 4, 4
		v["reviewFeedback"] = []nextstep.Object{{"section": "SEMANTIC", "target": "grain", "comment": "Rivedi"}}
	case "VISIBLE":
		v["publicationRef"], v["canonicalType"] = "bundle:one:sha256:"+analysis.Digest("bundle"), "type"
	}
	return v
}

// A wait shows what a direct read shows. This holds for an open analysis and
// for one closed by a permission change, whatever happens during the wait.
func TestCSVWaitMatchesRead(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	later := []string{"VERIFIED", "IN_REVIEW", "EXPIRED", "CHANGES_REQUESTED", "BLOCKED", "STALE", "REJECTED", "REVOKED", "CANCELLED", "HELD", "RUNNING", "VISIBLE", "SOMETHING_NEW", "busy", "denied", "auth", "mandate", "permission"}
	for _, closed := range []bool{false, true} {
		for _, first := range []string{"VERIFYING", "IN_REVIEW", "AUTHORIZED", "busy"} {
			for n, then := range later {
				if !closed && first == "VERIFYING" && n < slices.Index(later, "busy") {
					continue // Needs a verified model. TestCSVJourneyFollowsOnlyNext has one.
				}
				if first != "AUTHORIZED" && then != "CHANGES_REQUESTED" && then != "busy" && then != "permission" {
					continue // The start only has to reach a wait. One start tries every event.
				}
				t.Run(fmt.Sprint(closed, "/", first, "/", then), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						table := newJourney(t, "tutti", 1)
						store := table.store
						change := func() {
							store.start.Epoch = analysis.Digest("before")
							store.draft.Start.Epoch = store.start.Epoch
						}
						if closed {
							change()
							store.start.Mandate.State = "EXPIRED"
						}
						basis := "sha256:" + analysis.Digest("basis")
						state, answer := first, first
						if first == "busy" {
							state = "IN_REVIEW"
						}
						store.head = &analysis.CSVRevision{State: state, Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}, Basis: json.RawMessage(`{"plan":{}}`)}
						if state == "VERIFYING" {
							store.head.Receipt = ""
						}
						table.svc.Auth = switchAuth{table.svc.Auth, &answer}
						table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
							switch {
							case answer == "denied":
								return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
							case answer == "busy":
								return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
							case r.RowOperation == orchestration.RowPin:
								return batchDecisionOwnerReply(store.start.CSV.Pin)
							case r.CapabilityID != "ouf.managed-source.onboarding.read":
								t.Fatal("unexpected call", r.CapabilityID)
							case r.RowOperation == orchestration.RowRead:
								return batchDecisionOwnerReply(nextstep.Object{"analysisId": table.id, "practiceRef": store.start.CSV.Pin.PracticeRef, "version": 2, "state": "VERIFYING", "next": table.owner.done})
							}
							return batchDecisionOwnerReply(practiceReply(table, basis, answer, 1))
						})
						session := table.connect(t)
						defer session.Close()
						read := func() nextstep.Object {
							res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"}})
							if err != nil {
								t.Fatal(err)
							}
							return checkStep(t, res)
						}
						next := read()
						if next["tool"] != "ouf.wait" {
							t.Fatal("no wait", next)
						}
						switch answer = then; then {
						case "mandate":
							answer, store.mandateErr = first, &analysis.BatchMandateError{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: time.Now().Add(time.Minute)})}
						case "permission":
							answer = "AUTHORIZED"
							change()
						}
						for n := 0; next["tool"] == "ouf.wait" && n < 8; n++ {
							next = waitStep(t, session, next)
						}
						direct := read()
						t.Log(next["action"], next["reasonCode"], next["tool"], "| read:", direct["action"], direct["reasonCode"], direct["tool"])
						reason, _ := next["reasonCode"].(string)
						if strings.HasPrefix(reason, "WAIT_") {
							t.Fatal("the wait hides the practice", next, direct)
						}
						if next["tool"] == "source.analysis.read" && direct["action"] != "BLOCKED" {
							return // The read itself is the next step.
						}
						if next["action"] != direct["action"] || next["reasonCode"] != direct["reasonCode"] || next["tool"] != direct["tool"] {
							t.Fatal("wait", next, "read", direct)
						}
					})
				})
			}
		}
	}
}

type switchAuth struct {
	orchestration.AuthorizationPort
	answer *string
}

func (a switchAuth) Authorize(ctx context.Context, in orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	if *a.answer == "auth" {
		return orchestration.AuthorizationDecision{}, context.DeadlineExceeded
	}
	return a.AuthorizationPort.Authorize(ctx, in)
}

// The same rule holds while the missing terms are prepared and reviewed.
func TestCSVTermsWaitMatchesRead(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, stage := range []string{nextstep.CSVProgress, nextstep.CSVTermsWait} {
		for _, then := range []string{"same", "approved", "busy", "denied", "auth", "mandate", "permission"} {
			if stage == nextstep.CSVProgress && (then == "approved" || then == "denied" || then == "auth") {
				continue // Nothing to approve yet. The other stage has the same refusals.
			}
			t.Run(stage+"/"+then, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					table := newJourney(t, "zero", 12)
					table.store.items[0].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno"}
					answer := ""
					table.svc.Auth = switchAuth{table.svc.Auth, &answer}
					table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						switch answer {
						case "denied":
							return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
						case "busy":
							return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
						}
						return table.owner.execute(r)
					})
					session := table.connect(t)
					defer session.Close()
					call := func(tool string, args any) nextstep.Object {
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
						if err != nil {
							t.Fatal(err)
						}
						synctest.Wait()
						return checkStep(t, res)
					}
					read := func() nextstep.Object {
						return call("source.analysis.read", nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"})
					}
					next := call("source.analysis.decide", nextstep.Object{"analysisId": table.id, "expectedRevision": table.store.draft.Revision, "commandKey": uuid.NewString(), "rowAction": "PROPOSE",
						"csvPlan": nextstep.Object{"grain": "Una riga per sede", "reason": "Il codice distingue le righe.", "key": []any{"campo_0"}}})
					for n := 0; next["reasonCode"] != stage || next["tool"] != "ouf.wait"; n++ {
						if n > 200 || next["action"] == "BLOCKED" {
							t.Fatal("no wait", next)
						}
						next = call(next["tool"].(string), next["arguments"])
					}
					switch answer = then; then {
					case "approved":
						if stage == nextstep.CSVTermsWait {
							table.owner.approve()
						}
					case "mandate":
						table.store.mandateErr = &analysis.BatchMandateError{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: time.Now().Add(time.Minute)})}
					case "permission":
						table.store.start.Epoch = analysis.Digest("before")
						table.store.draft.Start.Epoch = table.store.start.Epoch
					}
					for n := 0; next["tool"] == "ouf.wait" && n < 8; n++ {
						next = waitStep(t, session, next)
					}
					time.Sleep(time.Minute) // Equal reads have a limit per minute.
					direct := read()
					t.Log(next["action"], next["reasonCode"], next["tool"], "| read:", direct["action"], direct["reasonCode"], direct["tool"])
					reason, _ := next["reasonCode"].(string)
					if strings.HasPrefix(reason, "WAIT_") || (next["action"] == "BLOCKED") != (direct["action"] == "BLOCKED") {
						t.Fatal("wait", next, "read", direct)
					}
				})
			})
		}
	}
}

// UDP answers 404 also when nothing will change by itself. The practice tells
// which case it is: a final one stops at once and says why, a passing one waits,
// tells the current visibility and ends.
func TestCSVLoadedButReserved(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	const origin = "https://review.invalid"
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	const reserved = `{"plan":{"leaves":[{"action":"INCLUDE","dataAccessLabel":"RESTRICTED"},{"action":"EXCLUDE","dataAccessLabel":"RESTRICTED"}]}}`
	const opened = `{"plan":{"leaves":[{"action":"INCLUDE","dataAccessLabel":"OPEN"},{"action":"INCLUDE","dataAccessLabel":"RESTRICTED"}]}}`
	const busy, other, untold = "busy", "other", -1
	for _, c := range []struct {
		name, saved, owner, basis string
		revision                  int64
		columns                   int
		closed                    bool // The permissions changed after the load.
		status                    int
		heal                      time.Duration // When the search answers again. Zero is never.
		code, text                string
		first                     string // What the first pause tells.
		least, most               time.Duration
	}{
		{"all closed", "VISIBLE", "VISIBLE", reserved, 1, 0, false, 404, 0, "CSV_DATA_RESERVED", "Nessuna colonna è pubblica", "", 0, 0},
		{"closed after the approval", "VISIBLE", "VISIBLE", opened, 1, 0, false, 404, 0, "CSV_DATA_RESERVED", "Nessuna colonna è pubblica", "", 0, 0},
		{"seen by the owner only", "DELIVERED", "VISIBLE", reserved, 1, 0, false, 404, 0, "CSV_DATA_RESERVED", "Nessuna colonna è pubblica", "", 0, 0},
		{"opened in the card, then closed", "DELIVERED", "VISIBLE", reserved, 2, 0, false, 404, 0, "CSV_DATA_RESERVED", "Nessuna colonna è pubblica", "", 0, 0},
		{"permission changed", "RUNNING", "VISIBLE", reserved, 1, 0, true, 404, 0, "CSV_DATA_RESERVED", "Nessuna colonna è pubblica", "", 0, 0},
		{"declared withdrawal", "VISIBLE", "CSV_WITHDRAWN", opened, 1, untold, false, 404, 0, "CSV_WITHDRAWN", "ritirata", "", 0, 0},
		{"withdrawn", "VISIBLE", "CSV_WITHDRAWN", opened, 1, untold, false, 404, 0, "CSV_WITHDRAWN", "ritirata", "", 0, 0},
		{"withdrawn during a change", "VISIBLE", "CSV_WITHDRAWN", opened, 1, untold, false, 409, 0, "CSV_WITHDRAWN", "ritirata", "", 0, 0},
		{"revoked", "VISIBLE", "CSV_REVOKED", opened, 1, untold, false, 404, 0, "CSV_REVOKED", "revocata", "", 0, 0},
		{"revoked state", "VISIBLE", "REVOKED", opened, 1, untold, false, 404, 0, "REVOKED", "revocata", "", 0, 0},
		{"no practice", "VISIBLE", other, opened, 1, untold, false, 404, 0, "CSV_GENERATION_NOT_VISIBLE", "Rileggi la pratica", "", 0, 0},
		{"opened after a closed proposal", "VISIBLE", "VISIBLE", reserved, 1, 1, false, 404, time.Minute, "READ_VERIFIED", "consultabili", "Una colonna è pubblica", time.Minute, time.Hour},
		{"opened in the card", "DELIVERED", "VISIBLE", reserved, 2, 2, false, 404, time.Minute, "READ_VERIFIED", "consultabili", "Le colonne pubbliche sono 2", time.Minute, time.Hour},
		{"generation changing", "VISIBLE", "VISIBLE", opened, 1, 1, false, 409, time.Minute, "READ_VERIFIED", "consultabili", "Una colonna è pubblica", time.Minute, time.Hour},
		{"closed while changing", "VISIBLE", "VISIBLE", opened, 1, 0, false, 409, time.Minute, "READ_VERIFIED", "consultabili", "Nessuna colonna è pubblica", time.Minute, time.Hour},
		{"still loading", "DELIVERED", "DELIVERED", reserved, 1, untold, false, 404, time.Minute, "READ_VERIFIED", "consultabili", "stanno cambiando", time.Minute, time.Hour},
		{"practice unreadable", "VISIBLE", busy, reserved, 1, untold, false, 404, time.Minute, "READ_VERIFIED", "consultabili", "stanno cambiando", time.Minute, time.Hour},
		{"public after a long outage", "VISIBLE", "VISIBLE", opened, 1, 1, false, 404, 75 * time.Minute, "READ_VERIFIED", "consultabili", "Una colonna è pubblica", time.Hour, 2 * time.Hour},
		{"public without a number", "VISIBLE", "VISIBLE", opened, 1, untold, false, 404, 75 * time.Minute, "READ_VERIFIED", "consultabili", "stanno cambiando", time.Hour, 2 * time.Hour},
		{"loading for long", "DELIVERED", "DELIVERED", opened, 1, untold, false, 404, 0, "ANALYSIS_NEXT_PAGE", "", "stanno cambiando", time.Hour, 2 * time.Hour},
		{"held", "DELIVERED", "HELD", opened, 1, untold, false, 404, 0, "ANALYSIS_NEXT_PAGE", "Il caricamento è sospeso e il lavoro è conservato. Rileggo la pratica", "", 0, 0},
		{"held during a change", "DELIVERED", "HELD", opened, 1, untold, false, 409, 0, "ANALYSIS_NEXT_PAGE", "Il caricamento è sospeso e il lavoro è conservato. Rileggo la pratica", "", 0, 0},
		{"nobody answers", "VISIBLE", busy, opened, 1, untold, false, 409, 75 * time.Minute, "READ_VERIFIED", "consultabili", "stanno cambiando", time.Hour, 2 * time.Hour},
	} {
		run := func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				table := newJourney(t, "tutti", 1)
				store, pin := table.store, table.store.start.CSV.Pin
				if c.closed {
					store.start.Epoch = analysis.Digest("before")
					store.draft.Start.Epoch = store.start.Epoch
				}
				basis := "sha256:" + analysis.Digest("basis")
				publication := practiceReply(table, basis, "VISIBLE", 1)["publicationRef"]
				store.head = &analysis.CSVRevision{State: c.saved, Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}, Basis: json.RawMessage(c.basis)}
				if c.saved == "VISIBLE" {
					store.head.PublicationRef, store.head.CanonicalType = publication.(string), "type"
				}
				saved, start := analysis.Digest(store.head), time.Now()
				link := origin + "/trusted-human/published-data/?practice=" + pin.PracticeRef
				table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					switch {
					case r.CapabilityID == "urban.object.search" && c.heal > 0 && time.Since(start) >= c.heal:
						return batchDecisionOwnerReply(nextstep.Object{"publicationRef": publication, "lotId": unitAsset, "sequenceNo": 1, "heldRows": 0, "visibleHash": "sha256:" + analysis.Digest("rows"), "count": 4, "state": "VISIBLE"})
					case r.CapabilityID == "urban.object.search":
						return orchestration.GatewayResponse{Status: c.status, Problem: &orchestration.Problem{Status: c.status, Code: "PRIVATE"}}, nil
					case r.CapabilityID != "ouf.managed-source.onboarding.read":
						t.Fatal("unexpected call", r.CapabilityID)
					case c.owner == busy && (c.heal == 0 || time.Since(start) < c.heal):
						return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
					case c.owner == other:
						return orchestration.GatewayResponse{Status: 404, Problem: &orchestration.Problem{Status: 404, Code: "PRIVATE"}}, nil
					case r.RowOperation == orchestration.RowRead:
						row := nextstep.Object{"analysisId": store.start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": 3, "visibilityUrl": link, "next": table.owner.done, "heldRows": 2}
						if c.columns >= 0 {
							row["publicColumns"] = c.columns
						}
						return batchDecisionOwnerReply(row)
					case strings.HasPrefix(c.owner, "CSV_"):
						reply := practiceReply(table, basis, "HELD", c.revision)
						reply["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": c.owner, "userMessage": "PRIVATE"}
						if c.name == "declared withdrawal" {
							reply["workflowState"], reply["reasonCode"], reply["challengeStatus"] = "WITHDRAWN", "PUBLICATION_WITHDRAWN", "CONFIRMED"
							reply["terminal"], reply["practiceRef"] = true, pin.PracticeRef
							reply["next"].(nextstep.Object)["actor"] = "HUMAN_THS"
						}
						return batchDecisionOwnerReply(reply)
					}
					if c.owner == busy {
						return batchDecisionOwnerReply(practiceReply(table, basis, "VISIBLE", c.revision))
					}
					return batchDecisionOwnerReply(practiceReply(table, basis, c.owner, c.revision))
				})
				table.scopes = append(table.scopes, "urban.object.search", "ouf.wait")
				session := table.connect(t)
				defer session.Close()
				var next nextstep.Object
				call := func(tool string, args any) {
					t.Helper()
					res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
					if err != nil {
						t.Fatal(err)
					}
					if wire, _ := json.Marshal(res); strings.Contains(string(wire), "PRIVATE") {
						t.Fatal("owner details")
					}
					next = checkStep(t, res)
				}
				call("urban.object.search", nextstep.Object{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "publicationRef": publication, "canonicalType": "type", "limit": 1})
				first, _ := next["userMessage"].(string)
				if (next["tool"] == "ouf.wait") != (c.first != "") || !strings.Contains(first, c.first) || c.first != "" && !strings.HasPrefix(first, "I dati stanno cambiando.") {
					t.Fatal(next)
				}
				if told := c.owner == "VISIBLE"; strings.HasSuffix(guidedBody(t, first), link) != told {
					t.Fatal("link", first)
				}
				later := ""
				for next["tool"] == "ouf.wait" && time.Since(start) < 2*c.most {
					call("ouf.wait", next["arguments"])
					// A change does not last for minutes: say what is known.
					text, _ := next["userMessage"].(string)
					if spent := time.Since(start); spent > 5*time.Minute && next["tool"] == "ouf.wait" && c.name != "loading for long" && strings.Contains(text, "stanno cambiando") {
						t.Fatal("not true after", spent, text)
					}
					if strings.Contains(text, "Adesso non riesco a leggere questi dati. Riprovo da solo") {
						later = text
					}
				}
				if (later != "") != (c.most > time.Hour && c.name != "loading for long") {
					t.Fatal("later text", later)
				}
				msg, _ := next["userMessage"].(string)
				if spent := time.Since(start); next["reasonCode"] != c.code || !strings.Contains(msg, c.text) || utf8.RuneCountInString(msg) > 400 || spent < c.least || spent > c.most {
					t.Fatal(spent, next)
				} else if c.code == "ANALYSIS_NEXT_PAGE" {
					// The practice follows its own load: the search does not close it.
					if args, _ := next["arguments"].(nextstep.Object); next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" || args["view"] != "ROW_MODEL" {
						t.Fatal(next)
					}
				} else if c.code != "READ_VERIFIED" && next["action"] != "BLOCKED" {
					t.Fatal("not a stop", next)
				}
				if c.code == "CSV_DATA_RESERVED" && (!strings.Contains(msg, "Attendere non serve") || len(next["alternatives"].([]any)) == 0) {
					t.Fatal(next)
				}
				if analysis.Digest(store.head) != saved {
					t.Fatal("a read changed the practice")
				}
			})
		}
		long := c.most > time.Hour || c.name == "practice unreadable"
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("OUF_WAIT_NO_PROGRESS_SECONDS", "600")
			run(t)
		})
		if long {
			// Keep checking eventual recovery and owner deadlines beyond the default turn.
			t.Run(c.name+"/extended", func(t *testing.T) {
				t.Setenv("OUF_WAIT_NO_PROGRESS_SECONDS", "10800")
				run(t)
			})
		}
	}
}
