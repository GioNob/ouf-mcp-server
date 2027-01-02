package kernel

import (
	"context"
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
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// twoFiles keeps two works of the same person. Everything that names an
// analysis goes to its own store, and nothing may open another one.
type twoFiles struct {
	journeyStore
	t     *testing.T
	works []journeyStore
}

func (s twoFiles) of(id string) journeyStore {
	for _, work := range s.works {
		if work.start.ID == id {
			return work
		}
	}
	s.t.Fatal("unknown analysis", id)
	return journeyStore{}
}

func (s twoFiles) ReadBatchStart(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.BatchStart, error) {
	return s.of(id).ReadBatchStart(ctx, scope, id, sum)
}
func (s twoFiles) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, review, sum string, after, limit int, rev int64) (analysis.TableDraft, error) {
	return s.of(id).ReadTableDraft(ctx, scope, id, review, sum, after, limit, rev)
}
func (s twoFiles) CSVSnapshot(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	return s.of(id).CSVSnapshot(ctx, scope, id, sum)
}
func (s twoFiles) CSVHead(ctx context.Context, scope analysis.Scope, id string) (*analysis.CSVRevision, error) {
	return s.of(id).CSVHead(ctx, scope, id)
}
func (s twoFiles) SaveCSV(ctx context.Context, scope analysis.Scope, sum string, d analysis.TableDraft, prev *analysis.CSVRevision, next analysis.CSVRevision) error {
	return s.of(d.AnalysisID).SaveCSV(ctx, scope, sum, d, prev, next)
}
func (s twoFiles) ReadEpochStage(ctx context.Context, scope analysis.Scope, id string) (analysis.EpochStage, error) {
	return s.of(id).ReadEpochStage(ctx, scope, id)
}
func (s twoFiles) MoveBatchEpoch(ctx context.Context, scope analysis.Scope, sum string, start analysis.BatchStart, epoch string) (analysis.BatchStart, error) {
	return s.of(start.ID).MoveBatchEpoch(ctx, scope, sum, start, epoch)
}
func (s twoFiles) CSVAnalysis(ctx context.Context, scope analysis.Scope, practice, source string) (string, error) {
	for _, work := range s.works {
		if id, err := work.CSVAnalysis(ctx, scope, practice, source); err == nil {
			return id, nil
		}
	}
	return "", analysis.ErrScope
}
func (s twoFiles) CSVForAssets(_ context.Context, scope analysis.Scope, assets []string) (map[string]string, error) {
	found := map[string]string{}
	for _, asset := range assets {
		for _, work := range s.works {
			if scope == work.scope && work.start.Profile.AssetID == asset {
				found[asset] = work.start.ID
			}
		}
	}
	return found, nil
}
func (s twoFiles) SaveBatchStart(context.Context, analysis.Scope, string, string, string, analysis.BatchStart) (analysis.BatchStart, error) {
	s.t.Error("a new analysis was opened")
	return analysis.BatchStart{}, analysis.ErrInvalid
}
func (s twoFiles) SaveBatchMandateStart(context.Context, analysis.Scope, string, string, string, analysis.BatchStart, analysis.BatchMandate) (analysis.BatchStart, error) {
	s.t.Error("a new analysis was opened")
	return analysis.BatchStart{}, analysis.ErrInvalid
}

type twoMandates struct {
	*mandateTestIssuer
	files twoFiles
}

func (m twoMandates) Read(_ context.Context, key analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	for _, work := range m.files.works {
		if view := work.start.Mandate.BoundView(); view.Ref == key.Ref {
			return view, nil
		}
	}
	return analysis.BatchMandateView{}, analysis.ErrScope
}

// From an empty chat, a person who gives no identifier finds a load still
// running and one already finished. Nothing is opened, sent or prepared again.
// The mandate of the analysis lasts less than a load may be looked for.
func TestNewChatFindsRunningAndFinishedLoads(t *testing.T) {
	epochSettings(t)
	for name, age := range map[string]time.Duration{"same day": time.Hour, "days later": 72 * time.Hour, "declared": time.Hour, "declared days later": 72 * time.Hour} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				basis := "sha256:" + analysis.Digest("basis")
				work := func(asset, state string) journeyTable {
					journeyFile = asset
					defer func() { journeyFile = "" }()
					table := newJourney(t, "tutti", 1)
					table.store.head = &analysis.CSVRevision{State: state, Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{}, Basis: []byte(`{"plan":{}}`)}
					if state == "VISIBLE" {
						r := practiceReply(table, basis, state, 1)
						table.store.head.PublicationRef, table.store.head.CanonicalType = r["publicationRef"].(string), r["canonicalType"].(string)
						if strings.HasPrefix(name, "declared") {
							p := table.store.start.CSV.Pin
							table.store.head.Continuation = &orchestration.CSVContinuation{State: state, WorkflowState: "ACTIVE", Terminal: true, PracticeRef: p.PracticeRef, OnboardingVersionID: p.PracticeRef, SourceID: p.SourceID, ProfileHash: p.ProfileHash, ReceiptRef: unitAsset, BasisHash: basis, Revision: 1, Version: 2, ChallengeStatus: "CONFIRMED", Next: orchestration.CSVDirective{Contract: nextstep.Contract, Action: "DONE", Reason: "CSV_VISIBLE", Outcome: "SUCCEEDED"}}
						}
					}
					return table
				}
				running, finished := work("11111111-1111-4111-8111-111111111111", "RUNNING"), work("22222222-2222-4222-8222-222222222222", "VISIBLE")
				files := twoFiles{running.store, t, []journeyStore{running.store, finished.store}}
				states := map[string]string{}
				var labels []nextstep.Object
				for state, table := range map[string]journeyTable{"RUNNING": running, "VISIBLE": finished} {
					states[table.store.start.CSV.Pin.PracticeRef] = state
				}
				for _, table := range []journeyTable{running, finished} {
					pin := table.store.start.CSV.Pin
					labels = append(labels, nextstep.Object{"assetId": pin.AssetID, "status": "PROFILED", "profileId": pin.Unit.ProfileID, "sourceId": pin.SourceID, "workLabel": "sedi.csv · 01/12/2026 alle 10:00 (ora italiana) · 100 B"})
				}
				lot := uuid.NewString()
				svc := running.svc
				svc.Admission = files
				svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					switch r.CapabilityID {
					case "ouf.managed-source.preview":
						return batchDecisionOwnerReply(nextstep.Object{"items": labels, "hasMore": false})
					case "ouf.managed-source.onboarding.read":
						for _, table := range []journeyTable{running, finished} {
							if pin := table.store.start.CSV.Pin; strings.Contains(string(r.Arguments), pin.PracticeRef) {
								reply := practiceReply(table, basis, states[pin.PracticeRef], 1)
								if c := table.store.head.Continuation; c != nil {
									reply["terminal"], reply["workflowState"], reply["practiceRef"], reply["challengeStatus"], reply["next"] = true, c.WorkflowState, c.PracticeRef, c.ChallengeStatus, c.Next
								}
								return batchDecisionOwnerReply(reply)
							}
						}
					case "urban.object.search":
						return batchDecisionOwnerReply(nextstep.Object{"publicationRef": finished.store.head.PublicationRef, "lotId": lot, "sequenceNo": 3, "count": 240, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("a", 64), "state": "VISIBLE"})
					}
					t.Error("not a read", r.CapabilityID)
					return orchestration.GatewayResponse{}, analysis.ErrScope
				})
				time.Sleep(age)

				granted := strings.Join(append(running.scopes, "urban.object.search"), " ")
				handler, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), svc, "https://picker.invalid/trusted-human/managed-files/")
				if err != nil {
					t.Fatal(err)
				}
				handler = governedTestHandler(handler, running.scope, granted, mandateTestIngress(t, twoMandates{&mandateTestIssuer{}, files}, running.scope, granted, true))
				session := connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
				defer session.Close()
				call := func(tool string, args any) (nextstep.Object, nextstep.Object) {
					t.Helper()
					res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
					if err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					return checkStep(t, res), ownerObject(res)
				}

				next, list := call("source.file.preview", nextstep.Object{"view": "ASSETS"})
				if next["reasonCode"] != "CSV_SELECTION_REQUIRED" || !strings.Contains(next["userMessage"].(string), "Quale caricamento") {
					t.Fatal("the person is not asked which file", next)
				}
				said := map[string]string{}
				for _, v := range list["items"].([]any) {
					item := v.(nextstep.Object)
					id, _ := item["analysisId"].(string)
					if id == "" {
						t.Fatal("a load is not found", item)
					}
					step, _ := call("source.analysis.read", nextstep.Object{"analysisId": id, "view": "STATUS"})
					if args, _ := step["arguments"].(nextstep.Object); step["tool"] == "source.analysis.read" && args["view"] == "ROW_MODEL" {
						step, _ = call("source.analysis.read", args)
					}
					if step["tool"] == "urban.object.search" {
						step, _ = call("urban.object.search", step["arguments"])
					}
					said[item["assetId"].(string)] = epochSay(step)
				}
				if s := said[running.store.start.Profile.AssetID]; !strings.HasPrefix(s, "POLL ouf.wait") {
					t.Error("running load:", s)
				}
				if s := said[finished.store.start.Profile.AssetID]; !strings.HasPrefix(s, "DONE <nil> READ_VERIFIED") || !strings.Contains(s, "240 elementi") {
					t.Error("finished load:", s)
				}
			})
		})
	}
}
