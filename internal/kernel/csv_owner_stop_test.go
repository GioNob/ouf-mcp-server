package kernel

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// The practice of the person stops at the owner. Whoever is waiting must be
// told at the next observation, and must find it again if the owner resumes.
func TestCSVOwnerStopReachesTheChat(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	const service = "Un servizio è temporaneamente indisponibile. Il controllo riprenderà automaticamente. La base dati non risponde."
	hold := func(action, code, message string) nextstep.Object {
		return nextstep.Object{"contract": "ouf.next-step.v1", "action": action, "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": code, "userMessage": message}
	}
	for _, code := range []string{"CSV_BLOCKED", "CSV_CONFLICT", "CSV_CONSENT_EXPIRED", "CSV_CONTENT_CHANGED", "CSV_CSV_INCOMPATIBLE", "CSV_INVALID", "CSV_REVOKED", "CSV_SUPERSEDED", "CSV_VETO_CONFIRMED",
		"CSV_OUTCOME_COVERAGE", "CSV_OUTCOME_HASH", "CSV_OUTCOME_INVALID", "CSV_OUTCOME_PENDING_SUMMARY", "CSV_OUTCOME_ROWS", "CSV_OUTCOME_SCHEMA", "CSV_SOMETHING_NEW"} {
		t.Run(code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				table := newJourney(t, "tutti", 1)
				basis := "sha256:" + analysis.Digest("basis")
				table.store.head = &analysis.CSVRevision{State: "RUNNING", Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}}
				state, version, step := "RUNNING", 3, table.owner.done
				table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					if r.CapabilityID != "ouf.managed-source.onboarding.read" {
						t.Fatal("unexpected work", r.CapabilityID)
					}
					v := practiceReply(table, basis, state, 1)
					v["version"], v["lockVersion"], v["next"] = version, version, step
					return batchDecisionOwnerReply(v)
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
				// observe follows the wait until it says something else.
				observe := func(next nextstep.Object, until func(nextstep.Object) bool) nextstep.Object {
					for range 6 {
						if until(next) {
							return next
						}
						if next["tool"] == "source.analysis.read" {
							next = read()
						} else {
							next = waitStep(t, session, next)
						}
					}
					t.Fatal("not told", next)
					return nil
				}
				stopped := func(next nextstep.Object) bool { return next["action"] == "BLOCKED" }

				next := read()
				if next["action"] != "POLL" || next["tool"] != "ouf.wait" {
					t.Fatal("running", next)
				}
				// A hold that waits is still a wait, and names its cause.
				state, version, step = "HELD", 4, hold("POLL", "CSV_SERVICE_WAIT", service)
				next = observe(next, func(n nextstep.Object) bool { return strings.Contains(n["userMessage"].(string), "base dati") })
				if next["action"] != "POLL" {
					t.Fatal("the wait is not a stop", next)
				}
				// The same hold is now declared a stop.
				version, step = 5, hold("BLOCKED", code, "RSSMRA80A01H501U non elaborabile.")
				want := code
				if code == "CSV_SOMETHING_NEW" {
					want = "CSV_BLOCKED"
				}
				for _, told := range []nextstep.Object{observe(next, stopped), read()} {
					msg, _ := told["userMessage"].(string)
					alternatives, _ := told["alternatives"].([]any)
					if told["action"] != "BLOCKED" || told["reasonCode"] != want || strings.Contains(msg, "RSSMRA") || msg == "" || len(alternatives) == 0 || alternatives[0].(nextstep.Object)["tool"] != "source.analysis.read" {
						t.Fatal("told", told)
					}
				}
				// The owner resumes: the next read goes on.
				state, version, step = "RUNNING", 6, table.owner.done
				if next = read(); next["action"] != "POLL" || next["tool"] != "ouf.wait" {
					t.Fatal("not resumed", next)
				}
			})
		})
	}
}
