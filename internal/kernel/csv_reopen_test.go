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
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A permission granted or revoked closes the analysis. The client reaches a
// new one from the saved file by following next, unless the owner refuses it.
func TestCSVReopensAfterPermissionChange(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	for _, denied := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			table := newJourney(t, "tutti", 1)
			p := table.store.start.Profile
			unit := table.store.start.CSV.Pin.Unit
			table.store.start.Epoch = analysis.Digest("before")
			table.store.draft.Start.Epoch = table.store.start.Epoch
			table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.CapabilityID != "ouf.managed-source.preview" {
					t.Fatal("work on the closed analysis", r.CapabilityID)
				}
				if denied {
					return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "AUTHORIZATION_DENIED"}}, nil
				}
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": nextstep.Object{"assetId": unitAsset}, "unitRef": unit.UnitRef, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash,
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
			t.Run(p.name+"/"+answer, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					table := newJourney(t, "tutti", 1)
					store, pin := table.store, table.store.start.CSV.Pin
					store.start.Epoch = analysis.Digest("before")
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
						v := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": 3, "lockVersion": 3, "revision": p.practice, "basisHash": basis, "state": p.owner, "next": table.owner.done}
						switch p.owner {
						case "IN_REVIEW":
							v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
						case "EXPIRED":
							v["state"], v["expiresAt"], v["challengeStatus"], v["challengeExpired"], v["challengeRenewable"] = "IN_REVIEW", time.Now().Add(-time.Hour), "EXPIRED", true, true
						case "VISIBLE":
							v["publicationRef"], v["canonicalType"] = "bundle:one:sha256:"+analysis.Digest("bundle"), "type"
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
