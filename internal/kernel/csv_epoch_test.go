package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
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

// The fixture keeps the rules of the PostgreSQL store: one version replaces
// the one just read, and the stops of the policy open again with it.
func (s *csvStore) ReadEpochStage(context.Context, analysis.Scope, string) (analysis.EpochStage, error) {
	stage := analysis.EpochStage{Terms: s.draft.Terms}
	if s.head != nil {
		stage.State = s.head.State
	}
	return stage, nil
}

func (s *csvStore) MoveBatchEpoch(_ context.Context, scope analysis.Scope, _ string, start analysis.BatchStart, epoch string) (analysis.BatchStart, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope != s.scope || start.ID != s.start.ID {
		return start, analysis.ErrScope
	}
	if s.start.Epoch != start.Epoch {
		return s.start, nil
	}
	s.start.Opened, s.start.Epoch = s.start.OpeningEpoch(), epoch
	s.draft.Start.Opened, s.draft.Start.Epoch = s.start.Opened, epoch
	s.draft.RowClass.ReopenRights(time.Now(), s.start)
	s.draft.Terms.ReopenRights()
	if s.head != nil {
		if next, ok := s.head.ReopenRights(); ok {
			s.head = &next
		}
	}
	return s.start, nil
}

func (s *csvStore) OpenTableAnalysis(_ context.Context, scope analysis.Scope, _ string, p analysis.Profile, authority string) (string, error) {
	if scope != s.scope || !s.start.Seeded || s.start.CSV == nil || s.start.Authority != authority || p.ProfileID != s.start.Profile.ProfileID {
		return "", nil
	}
	return s.start.ID, nil
}

// policyAuth is a policy service whose version and grants change at will.
type policyAuth struct {
	orchestration.AuthorizationPort
	version int64
	denied  map[string]bool
	silent  bool
	every   int // Publish a new version after this many answers.
	answers int
}

func (a *policyAuth) Authorize(ctx context.Context, in orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	if a.silent {
		return orchestration.AuthorizationDecision{}, context.DeadlineExceeded
	}
	d, err := a.AuthorizationPort.Authorize(ctx, in)
	if a.answers++; a.every > 0 && a.answers%a.every == 0 {
		a.version++
	}
	d.BundleVersion = a.version
	if a.denied[in.CapabilityID] {
		d.Allowed, d.DecisionCode = false, "NO_APPLICABLE_GRANT"
	}
	return d, err
}

func epochSettings(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
}

type epochTable struct {
	journeyTable
	auth    *policyAuth
	session *mcp.ClientSession
}

func newEpochTable(t *testing.T, published string, n int) epochTable {
	table := newJourney(t, published, n)
	auth := &policyAuth{AuthorizationPort: table.svc.Auth, version: 1, denied: map[string]bool{}}
	table.svc.Auth = auth
	return epochTable{table, auth, nil}
}

func (e epochTable) call(t *testing.T, tool string, args any) (nextstep.Object, nextstep.Object) {
	t.Helper()
	res, err := e.session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return checkStep(t, res), ownerObject(res)
}

// practice puts the saved proposal and the owner in one phase.
func (e epochTable) practice(t *testing.T, state, delivery, owner string, revision, known int64) *int {
	basis := "sha256:" + analysis.Digest("basis")
	if state != "" {
		e.store.head = &analysis.CSVRevision{State: state, Delivery: delivery, Revision: revision, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}, Basis: json.RawMessage(`{"plan":{}}`)}
		if delivery == analysis.CSVReceived && state != "VERIFYING" {
			e.store.head.Receipt = unitAsset
		}
	}
	calls := new(int)
	e.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		*calls++
		switch {
		case r.RowOperation == orchestration.RowPin:
			return batchDecisionOwnerReply(e.store.start.CSV.Pin)
		case r.CapabilityID == "ouf.managed-source.onboarding.read" && r.RowOperation == orchestration.RowRead:
			return batchDecisionOwnerReply(nextstep.Object{"analysisId": e.id, "practiceRef": e.store.start.CSV.Pin.PracticeRef, "version": 2, "state": "VERIFYING", "next": e.owner.done})
		case r.CapabilityID == "ouf.managed-source.onboarding.read" && r.RowOperation == 0 && owner != "":
			return batchDecisionOwnerReply(practiceReply(e.journeyTable, basis, owner, known))
		}
		return e.owner.execute(r)
	})
	return calls
}

func epochSay(next nextstep.Object) string {
	return fmt.Sprint(next["action"], " ", next["tool"], " ", next["reasonCode"], " ", next["actor"], " ", next["userMessage"])
}

// A permission granted to somebody else must not be visible in any phase: the
// same reads give the same answers, on the same analysis.
func TestPolicyVersionKeepsEveryPhase(t *testing.T) {
	epochSettings(t)
	phases := []struct {
		name, state, delivery, owner string
		revision, known              int64
	}{
		{"search", "", "", "", 0, 0},
		{"verifying", "VERIFYING", analysis.CSVReceived, "VERIFYING", 1, 1},
		{"sent, uncertain", analysis.CSVUncertain, analysis.DeliveryUncertain, "VERIFYING", 1, 1},
		{"card open", "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", 1, 1},
		{"card expired", "IN_REVIEW", analysis.CSVReceived, "EXPIRED", 1, 1},
		{"card asks changes", "IN_REVIEW", analysis.CSVReceived, "CHANGES_REQUESTED", 1, 1},
		{"changes", "CHANGES_REQUESTED", analysis.CSVReceived, "CHANGES_REQUESTED", 1, 1},
		{"approved", "APPROVED", analysis.CSVReceived, "APPROVED", 1, 1},
		{"loading", "RUNNING", analysis.CSVReceived, "RUNNING", 1, 1},
		{"loaded", "DELIVERED", analysis.CSVReceived, "VISIBLE", 1, 1},
		{"rejected", "REJECTED", analysis.CSVReceived, "REJECTED", 1, 1},
	}
	for _, p := range phases {
		t.Run(p.name, func(t *testing.T) {
			var said [2][]string
			for n := range said {
				synctest.Test(t, func(t *testing.T) {
					table := newEpochTable(t, "tutti", 1)
					table.practice(t, p.state, p.delivery, p.owner, p.revision, p.known)
					table.session = table.connect(t)
					defer table.session.Close()
					opened := table.store.start.Epoch
					if n == 1 {
						table.auth.version = 7
					}
					for _, view := range []string{"STATUS", "TABLE_DRAFT", "ROW_MODEL"} {
						next, body := table.call(t, "source.analysis.read", nextstep.Object{"analysisId": table.id, "view": view})
						if body["analysisId"] != table.id {
							t.Fatal("another analysis", body)
						}
						said[n] = append(said[n], epochSay(next))
					}
					s := table.store.start
					if n == 1 && (s.Epoch != analysis.Digest([]any{"fixture-bundle", 7}) || s.OpeningEpoch() != opened) {
						t.Fatal("version not settled", s.Epoch, s.Opened)
					}
				})
			}
			if !slices.Equal(said[0], said[1]) {
				t.Fatalf("before\n%s\nafter\n%s", strings.Join(said[0], "\n"), strings.Join(said[1], "\n"))
			}
		})
	}
}

// New versions keep arriving during the whole path, also between two answers
// of the same step. The person reaches the card with one proposal.
func TestPolicyVersionDuringTheJourney(t *testing.T) {
	epochSettings(t)
	for _, c := range []struct {
		published string
		every     int
	}{{"zero", 13}, {"zero", 25}, {"zero", 41}, {"tutti", 13}, {"tutti", 25}} {
		t.Run(fmt.Sprint(c.published, "/", c.every), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var auth *policyAuth
				journeyPolicy = func(port orchestration.AuthorizationPort) orchestration.AuthorizationPort {
					auth = &policyAuth{AuthorizationPort: port, version: 1, every: c.every}
					return auth
				}
				defer func() { journeyPolicy = nil }()
				csvJourney(t, c.published, false, 3, 0)
				if auth.version < 3 {
					t.Fatal("the version did not change", auth.version, auth.answers)
				}
			})
		})
	}
}

func TestPolicyRightRemovedAndRestored(t *testing.T) {
	epochSettings(t)
	const read, prepare, discovery = "ouf.managed-source.onboarding.read", "ouf.managed-source.onboarding.review.prepare", "ouf.semantic.discovery"
	for _, c := range []struct {
		name, state, delivery, owner, right, says string
		stops                                     bool
	}{
		{"search without preview", "", "", "", "ouf.managed-source.preview", "leggere i file caricati", true},
		{"search without discovery", "", "", "", discovery, "cercare i significati delle colonne", true},
		{"search without published meanings", "", "", "", "ouf.semantic.search", "cercare i significati pubblicati", true},
		{"search without proposal", "", "", "", prepare, "inviare la proposta da confermare", true},
		{"card without reading", "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", read, "leggere lo stato della pratica", true},
		{"card without discovery", "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", discovery, "", false},
		{"loading without proposal", "RUNNING", analysis.CSVReceived, "RUNNING", prepare, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				table := newEpochTable(t, "tutti", 1)
				if !slices.Contains(table.scopes, c.right) {
					table.scopes = append(table.scopes, c.right)
				}
				calls := table.practice(t, c.state, c.delivery, c.owner, 1, 1)
				table.session = table.connect(t)
				defer table.session.Close()
				view := nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"}
				if c.state == "" {
					view["view"] = "TABLE_DRAFT"
				}
				before, _ := table.call(t, "source.analysis.read", view)
				*calls = 0
				epoch, saved := table.store.start.Epoch, analysis.Digest([]any{table.store.head, table.store.draft, table.store.items})
				table.auth.version, table.auth.denied[c.right] = 2, true
				time.Sleep(time.Minute)
				next, _ := table.call(t, "source.analysis.read", view)
				if !c.stops {
					if epochSay(next) != epochSay(before) {
						t.Fatal("stopped on a right it does not use", epochSay(next))
					}
					return
				}
				msg, _ := next["userMessage"].(string)
				if next["action"] != "BLOCKED" || next["actor"] != "HUMAN_THS" || !strings.Contains(msg, c.says) || !strings.Contains(msg, "riprende da sola") || strings.Contains(msg, "ouf.") {
					t.Fatal(epochSay(next))
				}
				if *calls != 0 || table.store.start.Epoch != epoch || analysis.Digest([]any{table.store.head, table.store.draft, table.store.items}) != saved {
					t.Fatal("the stop changed the analysis", *calls)
				}
				// Neither a retry nor a new version without the right goes on.
				table.auth.version = 3
				if next, _ = table.call(t, "source.analysis.read", view); next["action"] != "BLOCKED" {
					t.Fatal(epochSay(next))
				}
				table.auth.version = 4
				clear(table.auth.denied)
				time.Sleep(time.Minute)
				if next, _ = table.call(t, "source.analysis.read", view); epochSay(next) != epochSay(before) {
					t.Fatal("not resumed", epochSay(before), "|", epochSay(next))
				}
			})
		})
	}
}

// Silence of the policy service is not a change of permissions.
func TestPolicySilenceWaits(t *testing.T) {
	epochSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newEpochTable(t, "tutti", 1)
		calls := table.practice(t, "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", 1, 1)
		table.session = table.connect(t)
		defer table.session.Close()
		view := nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"}
		table.auth.version, table.auth.silent = 2, true
		next, _ := table.call(t, "source.analysis.read", view)
		if next["tool"] != "ouf.wait" || next["action"] != "POLL" || *calls != 0 || table.store.start.Opened != "" {
			t.Fatal(epochSay(next), *calls)
		}
		table.auth.silent = false
		for n := 0; next["action"] == "POLL" || next["action"] == "CALL_TOOL"; n++ {
			if n > 6 {
				t.Fatal("no way back", epochSay(next))
			}
			next, _ = table.call(t, next["tool"].(string), next["arguments"])
		}
		if next["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(fmt.Sprint(next), "https://review.invalid/card") {
			t.Fatal("the card is lost", epochSay(next))
		}
	})
}

// The authority recorded at the opening is checked before the version.
func TestPolicyVersionNeverHandsOver(t *testing.T) {
	epochSettings(t)
	for _, change := range []string{"authority", "none recorded", "expired mandate"} {
		synctest.Test(t, func(t *testing.T) {
			table := newEpochTable(t, "tutti", 1)
			calls := table.practice(t, "", "", "", 0, 0)
			table.auth.version = 2
			switch change {
			case "authority":
				table.store.start.Authority = analysis.Digest("somebody else")
			case "none recorded":
				table.store.start.Authority = "" // Restored by the fixture unless read directly.
				i := table.identity
				i.Delegation = "x"
				c := analysis.Coordinator{Store: table.store.csvStore, Service: table.svc}
				snapshot, err := manifest.Load()
				if err != nil {
					t.Fatal(err)
				}
				c.Manifest = snapshot
				if _, err := c.SettleEpoch(t.Context(), i, table.store.start); err == nil || err.Error() != analysis.ErrEpochChanged.Error() || table.store.start.Opened != "" {
					t.Fatal("an unknown authority resumed", err)
				}
				return
			case "expired mandate":
				table.store.start.Mandate.State = "EXPIRED"
			}
			table.session = table.connect(t)
			defer table.session.Close()
			next, _ := table.call(t, "source.analysis.read", nextstep.Object{"analysisId": table.id, "view": "TABLE_DRAFT"})
			if table.store.start.Opened != "" || *calls != 0 {
				t.Fatal(change, "resumed", epochSay(next))
			}
			if change == "expired mandate" && next["tool"] != "source.file.preview" || change == "authority" && next["action"] != "BLOCKED" {
				t.Fatal(change, epochSay(next))
			}
		})
	}
}

// Live path of 24 December: the proposal is sent, a permission is granted to
// somebody else, and the chat plans the same file. It must reach the card.
func TestPlanOnOpenFileResumesIt(t *testing.T) {
	epochSettings(t)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	for _, version := range []int64{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			table := newEpochTable(t, "tutti", 1)
			table.practice(t, "IN_REVIEW", analysis.CSVReceived, "IN_REVIEW", 1, 1)
			table.session = table.connect(t)
			defer table.session.Close()
			// The fixture records the authority at the first read.
			table.call(t, "source.analysis.read", nextstep.Object{"analysisId": table.id, "view": "STATUS"})
			table.auth.version = version
			unit := table.store.start.CSV.Pin.Unit
			saved := analysis.Digest(table.store.head)
			next, body := table.call(t, "source.analysis.plan", nextstep.Object{"mode": analysis.BatchMode, "tableDiscoveryVersion": 1, "commandKey": uuid.NewString(), "assetId": unitAsset,
				"unitProfileRef": nextstep.Object{"profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "unitRef": unit.UnitRef}})
			msg, _ := next["userMessage"].(string)
			if body["analysisId"] != table.id || !strings.HasPrefix(msg, "Questo file ha già un’analisi aperta") {
				t.Fatal(version, epochSay(next), body)
			}
			if next["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(fmt.Sprint(next), "https://review.invalid/card") || analysis.Digest(table.store.head) != saved && version == 1 {
				t.Fatal(version, epochSay(next))
			}
		})
	}
}

// What a previous release closed on the version starts again at the first read.
func TestPolicyStopsReopen(t *testing.T) {
	epochSettings(t)
	code := analysis.ErrEpochChanged.Error()
	t.Run("terms", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			table := newEpochTable(t, "zero", 3)
			table.store.items[0].Disposition = analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Codice interno"}
			table.session = table.connect(t)
			defer table.session.Close()
			next, _ := table.call(t, "source.analysis.decide", nextstep.Object{"analysisId": table.id, "expectedRevision": table.store.draft.Revision, "commandKey": uuid.NewString(), "rowAction": "PROPOSE",
				"csvPlan": nextstep.Object{"grain": "Una riga per sede", "reason": "Il codice distingue le righe.", "key": []any{"campo_0"}}})
			for n := 0; next["reasonCode"] != nextstep.CSVTermsWait; n++ {
				if n > 200 || next["action"] == "BLOCKED" {
					t.Fatal("no card", epochSay(next))
				}
				next, _ = table.call(t, next["tool"].(string), next["arguments"])
			}
			j := table.store.draft.Terms
			batch, proposed := j.BatchID, len(table.owner.collection)
			j.StoppedAt, j.Stage, j.Reason, j.Due = j.Stage, "HELD", code, time.Time{}
			table.auth.version = 2
			for n := 0; next["reasonCode"] != nextstep.CSVTermsWait || n == 0; n++ {
				if n > 20 || next["action"] == "BLOCKED" {
					t.Fatal("not reopened", epochSay(next))
				}
				next, _ = table.call(t, "source.analysis.read", nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"})
				time.Sleep(30 * time.Second)
			}
			if j := table.store.draft.Terms; j.BatchID != batch || len(table.owner.collection) != proposed {
				t.Fatal("the terms were collected again", j.BatchID, batch)
			}
		})
	})
	t.Run("owner denial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			table := newEpochTable(t, "tutti", 1)
			table.practice(t, "HELD", analysis.DeliveryPrepared, "", 1, 0)
			h := table.store.head
			h.CommandKey, h.StoppedAt, h.Reasons = uuid.NewString(), analysis.CSVUncertain, []string{"ROW_DENIED"}
			table.session = table.connect(t)
			defer table.session.Close()
			args := nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"}
			next, _ := table.call(t, "source.analysis.read", args)
			if next["action"] != "BLOCKED" || !strings.Contains(fmt.Sprint(next["userMessage"]), "amministratore") {
				t.Fatal(epochSay(next))
			}
			table.auth.version = 2
			table.auth.denied["ouf.managed-source.onboarding.review.prepare"] = true
			table.call(t, "source.analysis.read", args)
			if table.store.head.State != "HELD" {
				t.Fatal("rights still denied")
			}
			delete(table.auth.denied, "ouf.managed-source.onboarding.review.prepare")
			table.call(t, "source.analysis.read", nextstep.Object{"analysisId": table.id, "view": "STATUS"})
			if got := table.store.head; got.State != analysis.CSVUncertain || got.CommandKey != h.CommandKey || !got.ServiceWait {
				t.Fatal("not reopened", got.State)
			}
		})
	})
	t.Run("proposal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			table := newEpochTable(t, "tutti", 1)
			table.practice(t, "HELD", analysis.DeliveryUncertain, "", 1, 1)
			table.store.head.CommandKey, table.store.head.StoppedAt, table.store.head.Reasons = uuid.NewString(), analysis.CSVUncertain, []string{code}
			key := table.store.head.CommandKey
			start := table.store.start
			start.Authority = analysis.Digest("a")
			if _, err := table.store.MoveBatchEpoch(t.Context(), table.scope, "", start, analysis.Digest("next")); err != nil {
				t.Fatal(err)
			}
			if h := table.store.head; h.State != analysis.CSVUncertain || h.CommandKey != key || !h.ServiceWait || h.Reasons != nil {
				t.Fatal("not reconciled first", h.State, h.Reasons)
			}
		})
	})
	t.Run("search", func(t *testing.T) {
		stop := analysis.CSVMeaningRetry{Stop: code}
		row := analysis.TableRowClass{ClassRetry: new(stop), MeaningRetry: new(stop), Pipeline: &analysis.CSVPipeline{Retry: stop}}
		other := analysis.TableRowClass{ClassRetry: &analysis.CSVMeaningRetry{Stop: "CATALOG_REVISION_UNAVAILABLE"}}
		if !row.ReopenRights(time.Now(), analysis.BatchStart{}) || row.ClassRetry.Stop != "" || row.MeaningRetry.Stop != "" || row.Pipeline.Retry.Stop != "" || other.ReopenRights(time.Now(), analysis.BatchStart{}) {
			t.Fatal(row, other)
		}
	})
}

// A mandate refused only for its version keeps the file reachable.
func TestPolicyMandateRefusedBeforeProposal(t *testing.T) {
	epochSettings(t)
	synctest.Test(t, func(t *testing.T) {
		table := newEpochTable(t, "tutti", 1)
		table.practice(t, "", "", "", 0, 0)
		table.session = table.connect(t)
		defer table.session.Close()
		table.auth.version = 2
		args := nextstep.Object{"analysisId": table.id, "view": "STATUS"}
		table.call(t, "source.analysis.read", args)
		table.store.draft.Phase, table.store.draft.Reason = "BLOCKED", "POLICY_EPOCH_CHANGED"
		next, _ := table.call(t, "source.analysis.read", args)
		want := maps.Clone(nextstep.Object{"view": "UNIT", "profileId": table.store.start.Profile.ProfileID, "unitRef": "table:0"})
		if next["tool"] != "source.file.preview" || fmt.Sprint(next["arguments"]) != fmt.Sprint(want) {
			t.Fatal(epochSay(next), next["arguments"])
		}
	})
}
