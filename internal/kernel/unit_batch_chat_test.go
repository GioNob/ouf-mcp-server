package kernel

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type worksheetBatchStore struct {
	completedUnitAnalysis
	complete atomic.Bool
}

func (s *worksheetBatchStore) ReadBatch(ctx context.Context, scope analysis.Scope, id, checksum string, pack func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	head, err := s.batchSDKStore.ReadBatch(ctx, scope, id, checksum, pack)
	if err == nil && s.complete.Load() {
		head.Phase, head.Reason = "COMPLETE", "ANALYSIS_SUMMARY"
		head.Counts.Matched, head.Counts.Pending = head.Counts.Total, 0
	}
	return head, err
}

func (s *worksheetBatchStore) ReadBatchSummary(ctx context.Context, scope analysis.Scope, id, checksum string, _ analysis.Position) (analysis.Summary, error) {
	head, err := s.ReadBatch(ctx, scope, id, checksum, nil)
	return analysis.Summary{Seq: 1, Epoch: head.Epoch, Counts: head.Counts, Onboarding: true,
		Items: []json.RawMessage{json.RawMessage(`{"ordinal":0,"state":"MATCHED","changedSeq":"1",` +
			`"match":{"semanticId":"urn:test:name","revisionId":"11111111-1111-4111-8111-111111111111",` +
			`"publicationSetId":"22222222-2222-4222-8222-222222222222"}}`)}}, err
}

func (*worksheetBatchStore) ReadSummary(context.Context, analysis.Scope, string, string, analysis.Position, bool) (analysis.Summary, error) {
	return analysis.Summary{}, analysis.ErrScope
}

func (*worksheetBatchStore) AuditSummary(context.Context, analysis.Scope, string, string, int64, int, int, uuid.UUID, *analysis.Hint) error {
	return nil
}

func (*worksheetBatchStore) RecordDiscovery(context.Context, analysis.Scope, string, string, string, string, []byte, orchestration.OwnerObservation) (orchestration.OwnerObservation, error) {
	return orchestration.OwnerObservation{}, analysis.ErrScope
}

type worksheetBatchGateway func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error)

func (g worksheetBatchGateway) Execute(_ context.Context, in orchestration.GatewayRequest, _ time.Duration) (orchestration.GatewayResponse, error) {
	return g(in)
}

func TestFileUnitPreviewSchemaWithoutVocabulary(t *testing.T) {
	t.Setenv(analysis.FileUnitBatchSetting, "false")
	for unit, kind := range map[string]string{"table:0": "TABLE", "sheet:1": "SHEET"} {
		t.Run(unit, func(t *testing.T) {
			ref := fixtureUnit(unit)
			const cursor = "opaque-distinct-values-page"
			gateway := worksheetBatchGateway(func(in orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "view": "UNIT",
					"sourceKind": "FILE", "headerConfirmed": true, "status": "READY", "origin": nextstep.Object{"assetId": unitAsset},
					"unitRef": unit, "unitKind": kind, "profileId": ref.ProfileID, "profileVersion": ref.Version,
					"schemaHash": ref.SchemaHash, "columnCount": 1, "offset": 0, "hasMore": false,
					"columns": []nextstep.Object{{"ordinal": 0, "name": "category", "distinctCount": 2,
						"distinctValues": []string{"A"}, "distinctValuesComplete": false, "distinctValuesCursor": cursor}}})
			})
			service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: gateway,
				RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			session := revisionSessionInProcess(t, service, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.preview")
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.file.preview",
				Arguments: nextstep.Object{"view": "UNIT", "unitRef": unit, "profileId": ref.ProfileID}})
			if err != nil || result == nil || result.IsError {
				t.Fatal(result, err)
			}
			next := checkNext(t, nextContract(t), result)
			if next["reasonCode"] != "PLAN_UNIT_DISCOVERY" || next["arguments"].(nextstep.Object)["work"] == nil {
				t.Fatal("missing legacy unit plan", next)
			}
			columns := ownerObject(result)["columns"].([]any)
			column := columns[0].(nextstep.Object)
			if column["name"] == nil || column["distinctCount"] != nil || column["distinctValuesCursor"] != nil || column["distinctValuesComplete"] != nil || column["distinctValues"] != nil {
				t.Fatal("unsafe unit metadata", column)
			}
		})
	}
}
func TestFileUnitPreviewSchemaWithVocabulary(t *testing.T) {
	enableCodelist255(t)
	t.Setenv(analysis.FileUnitBatchSetting, "false")
	for unit, kind := range map[string]string{"table:0": "TABLE", "sheet:1": "SHEET"} {
		t.Run(unit, func(t *testing.T) {
			ref := fixtureUnit(unit)
			const cursor = "opaque-distinct-values-page"
			gateway := worksheetBatchGateway(func(in orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "view": "UNIT",
					"sourceKind": "FILE", "headerConfirmed": true, "status": "READY", "origin": nextstep.Object{"assetId": unitAsset},
					"unitRef": unit, "unitKind": kind, "profileId": ref.ProfileID, "profileVersion": ref.Version,
					"schemaHash": ref.SchemaHash, "columnCount": 1, "offset": 0, "hasMore": false,
					"columns": []nextstep.Object{{"ordinal": 0, "name": "category", "distinctCount": 2,
						"distinctValues": []string{"A"}, "distinctValuesComplete": false, "distinctValuesCursor": cursor}}})
			})
			service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &analysisSDKStore{}, Gateway: gateway,
				RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			session := revisionSessionInProcess(t, service, analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}, "ouf.managed-source.preview")
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.file.preview",
				Arguments: nextstep.Object{"view": "UNIT", "unitRef": unit, "profileId": ref.ProfileID}})
			if err != nil || result == nil || result.IsError {
				t.Fatal(result, err)
			}
			next := checkNext(t, nextContract(t), result)
			if next["reasonCode"] != "PLAN_UNIT_DISCOVERY" || next["arguments"].(nextstep.Object)["work"] == nil {
				t.Fatal("missing legacy unit plan", next)
			}
			columns := ownerObject(result)["columns"].([]any)
			column := columns[0].(nextstep.Object)
			if unit == "table:0" {
				if column["name"] == nil || column["distinctCount"] != nil {
					t.Fatal("unsafe CSV metadata")
				}
				return
			}
			values, _ := column["distinctValues"].([]any)
			if column["distinctValuesCursor"] != nil || column["distinctValuesComplete"] != nil || len(values) != 0 {
				t.Fatal("legacy UNIT projection exposed values", column)
			}
		})
	}
}

func TestXLSXWorksheetBatchToReview(t *testing.T) {
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	t.Setenv(analysis.TableCatalogSetting, "")
	ref := fixtureUnit("sheet:1")
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}
	pin := analysis.Profile{AssetID: unitAsset, ProfileID: ref.ProfileID, UnitRef: ref.UnitRef, Version: ref.Version,
		SchemaHash: ref.SchemaHash, ColumnCount: 1}
	id := analysis.BatchAnalysisID(scope, pin, mandateTestEpoch)
	store := &worksheetBatchStore{}
	gateway := worksheetBatchGateway(func(in orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var args struct {
			View, ProfileID, AssetID, UnitRef, ReviewContextRef, AnalysisID, Projection string
			UnitProfileRef                                                              analysis.UnitProfileRef
		}
		if err := json.Unmarshal(in.Arguments, &args); err != nil {
			return orchestration.GatewayResponse{}, err
		}
		var body railObject
		switch in.CapabilityID {
		case "ouf.managed-source.preview":
			if args.View != "UNIT" || args.ProfileID != ref.ProfileID || args.AssetID != "" || args.UnitRef != ref.UnitRef {
				t.Errorf("unexpected worksheet preview arguments: %+v", args)
			}
			body = railObject{"schema": "ouf.source-unit-profile.v1", "view": "UNIT", "sourceKind": "FILE", "headerConfirmed": true, "status": "READY",
				"unitKind": "SHEET", "unitRef": ref.UnitRef, "profileId": ref.ProfileID, "profileVersion": ref.Version,
				"schemaHash": ref.SchemaHash, "origin": railObject{"assetId": unitAsset}, "columnCount": 1,
				"offset": 0, "hasMore": false, "columns": []railObject{{"ordinal": 0, "name": "name"}}}
		case "ouf.semantic.proposal.read":
			if args.ReviewContextRef != id || args.AnalysisID != "" || args.Projection != "" {
				t.Errorf("unexpected owner review arguments: %+v", args)
			}
			body = railObject{"kind": "REVIEW_BATCH", "reviewContextRef": id, "state": "NONE", "itemCount": 0}
		case "ouf.managed-source.onboarding.create", "ouf.managed-source.onboarding.review.prepare":
			if args.UnitProfileRef != ref || args.AssetID != "" || args.ProfileID != "" {
				t.Errorf("onboarding lost worksheet selection: %+v", args)
			}
			body = railObject{"sourceId": "theatres", "onboardingVersionId": unitProfile, "lockVersion": 1, "workflowState": "IN_REVIEW"}
			if in.CapabilityID == "ouf.managed-source.onboarding.create" {
				body["workflowState"], body["allowedActions"], body["reasonCode"] = "DRAFT", []string{"PREPARE_REVIEW"}, "EXECUTION_PROPOSAL_REQUIRED"
			}
		default:
			t.Errorf("unexpected capability: %s", in.CapabilityID)
			return orchestration.GatewayResponse{}, analysis.ErrScope
		}
		raw, err := json.Marshal(body)
		return orchestration.GatewayResponse{Status: http.StatusOK, Body: raw}, err
	})
	service := &orchestration.Service{Auth: mandateTestAuth{analysisSDKAuth{}}, Admission: store, Gateway: gateway,
		RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	const granted = "ouf.managed-source.preview ouf.semantic.search ouf.semantic.proposal.read ouf.managed-source.onboarding.create ouf.managed-source.onboarding.review.prepare"
	session := revisionSessionForScope(t, service, scope, granted, mandateTestIngress(t, &mandateTestIssuer{}, scope, granted, true))
	call := func(tool string, args railObject) railObject {
		t.Helper()
		result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || result.IsError {
			t.Fatalf("%s: %v %v", tool, result, err)
		}
		return ownerObject(result)
	}
	follow := func(body railObject, tool string, complete func(railObject)) railObject {
		t.Helper()
		next, _ := body["next"].(railObject)
		if next["tool"] != tool {
			alternatives, _ := next["alternatives"].([]any)
			for _, entry := range alternatives {
				if option := entry.(railObject); option["tool"] == tool {
					next = option
					break
				}
			}
		}
		if next["tool"] != tool {
			t.Fatalf("missing continuation for %s: %v", tool, body)
		}
		args := next["arguments"].(railObject)
		if complete != nil {
			if args["analysisId"] != id {
				t.Fatalf("%s lost the batch analysis ID: %v", tool, args)
			}
			complete(args)
		}
		return call(tool, args)
	}

	sheet := call("source.file.preview", railObject{"view": "UNIT", "profileId": ref.ProfileID, "unitRef": ref.UnitRef})
	batch := follow(sheet, "source.analysis.plan", nil)
	if batch["analysisId"] != id || batch["mode"] != analysis.BatchMode || batch["phase"] != "RUNNING" {
		t.Fatal("worksheet did not start a batch", batch)
	}

	// Supply completed semantic evidence for the same batch at the store boundary.
	store.complete.Store(true)
	status := call("source.analysis.read", railObject{"analysisId": id, "view": "STATUS"})
	summary := follow(status, "source.analysis.read", nil)
	full := call("source.analysis.read", railObject{"analysisId": id})
	if full["view"] != "SUMMARY" || full["next"].(railObject)["tool"] != summary["next"].(railObject)["tool"] {
		t.Fatal("new worksheets did not retain the compact continuation", full)
	}
	items, _ := summary["items"].([]any)
	if summary["analysisId"] != id || summary["mode"] != analysis.BatchMode || summary["view"] != "SUMMARY" ||
		len(items) != 1 || items[0].(railObject)["semanticId"] != "urn:test:name" {
		t.Fatal("missing published worksheet mapping", summary)
	}
	review := follow(summary, "semantic.proposal.read", nil)
	draft := follow(review, "source.onboarding.create", func(args railObject) {
		args["sourceId"], args["name"], args["owner"], args["targetClassIri"] = "theatres", "Theatres", "Fixture", "urn:test:theatres"
		args["semanticRefs"], args["sourceObjectKeyFields"] = []string{"urn:test:theatres@1.0.0"}, []string{"name"}
		args["fields"] = []railObject{{"fieldName": "name", "extractionDecision": "INCLUDE", "dataAccessLabel": "RESTRICTED", "targetPropertyIri": "urn:test:name"}}
	})
	prepared := follow(draft, "source.onboarding.review.prepare", func(args railObject) {
		var proposal railObject
		if err := json.Unmarshal([]byte(reviewExecutionJSON), &proposal); err != nil {
			t.Fatal(err)
		}
		proposal["contract"] = "ouf.managed-unit-execution-proposal.v1"
		args["executionProposal"] = proposal
	})
	if prepared["workflowState"] != "IN_REVIEW" || store.plans != 0 {
		t.Fatal("batch did not reach onboarding review", prepared, store.plans)
	}
}

type tableBatchAssetStore struct {
	batchSDKStore
	analysis.TableStore
}

func (s *tableBatchAssetStore) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, _, checksum string, _, _ int, _ int64) (analysis.TableDraft, error) {
	start, err := s.ReadBatchStart(ctx, scope, id, checksum)
	return analysis.TableDraft{AnalysisID: id, Start: start, Phase: "ROW_CLASSES", Revision: 1, Created: start.CreatedAt}, err
}

type tableBatchAssetIssuer struct {
	mandateTestIssuer
	store  *tableBatchAssetStore
	scope  analysis.Scope
	asset  string
	issues atomic.Int32
}

func (g *tableBatchAssetIssuer) Issue(ctx context.Context, in analysis.BatchMandateIssue) (analysis.BatchMandateView, error) {
	g.issues.Add(1)
	b, valid := analysis.DecodeBatchStartBinding(in.StartBinding)
	start, err := g.store.ReadBatchStart(ctx, g.scope, in.AnalysisID, "")
	q := analysis.BatchEvidenceRequest{
		Action: "issue", AnalysisID: in.AnalysisID, StartRef: in.Ref, Generation: in.Generation, CommandKey: in.CommandKey,
		Mode: b.Mode, Installation: b.Installation, Issuer: b.Issuer, Workload: b.Workload, Scope: b.Scope,
		Tenant: b.Tenant, Subject: b.Subject, Client: b.Client, AssetID: b.AssetID, ProfileID: b.ProfileID, SchemaHash: b.SchemaHash,
	}
	if b.TableMandate || b.TableDiscoveryVersion != 1 || !valid || err != nil || !start.Seeded || q.AssetID != g.asset || !q.Matches(start, g.scope) {
		return analysis.BatchMandateView{}, analysis.ErrProfile
	}
	q.AssetID = uuid.NewString()
	if q.Matches(start, g.scope) {
		return analysis.BatchMandateView{}, analysis.ErrProfile
	}
	return g.mandateTestIssuer.Issue(ctx, in)
}

func TestFileUnitPreviewPlansCompactBatchWithBoundAsset(t *testing.T) {
	t.Setenv(analysis.TableReviewSetting, "true")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	t.Setenv(analysis.TableCatalogSetting, strings.Repeat("a", 64))
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.example.test")
	const granted = "ouf.managed-source.preview"
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}
	for unit, kind := range map[string]string{"table:0": "TABLE", "sheet:1": "SHEET"} {
		t.Run(unit, func(t *testing.T) {
			ref := fixtureUnit(unit)
			store := &tableBatchAssetStore{}
			issuer := &tableBatchAssetIssuer{store: store, scope: scope, asset: unitAsset}
			gateway := worksheetBatchGateway(func(in orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				var selector struct{ View, ProfileID, UnitRef string }
				if in.CapabilityID != granted || json.Unmarshal(in.Arguments, &selector) != nil ||
					selector.View != "UNIT" || selector.ProfileID != ref.ProfileID || selector.UnitRef != ref.UnitRef {
					t.Error("unexpected owner profile selector")
					return orchestration.GatewayResponse{}, analysis.ErrProfile
				}
				return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "view": "UNIT", "sourceKind": "FILE", "headerConfirmed": true,
					"status": "READY", "unitKind": kind, "unitRef": ref.UnitRef, "profileId": ref.ProfileID, "profileVersion": ref.Version,
					"schemaHash": ref.SchemaHash, "columnsHash": ref.SchemaHash, "origin": nextstep.Object{"assetId": unitAsset},
					"columnCount": 1, "offset": 0, "hasMore": false, "columns": []nextstep.Object{{"ordinal": 0, "name": "code"}}})
			})
			service := &orchestration.Service{Auth: mandateTestAuth{analysisSDKAuth{}}, Admission: store, Gateway: gateway,
				RequireDelegation: true, FingerprintKey: make([]byte, 32)}
			session := revisionSessionForScope(t, service, scope, granted, mandateTestIngress(t, issuer, scope, granted, true))
			call := func(tool string, args nextstep.Object) (*mcp.CallToolResult, error) {
				return session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			}
			preview, err := call("source.file.preview", nextstep.Object{"view": "UNIT", "profileId": ref.ProfileID, "unitRef": ref.UnitRef})
			if err != nil || preview == nil || preview.IsError {
				t.Fatal(preview, err)
			}
			next := checkNext(t, nextContract(t), preview)
			args := next["arguments"].(nextstep.Object)
			if next["tool"] != "source.analysis.plan" || next["alternatives"] != nil || len(args) != 5 ||
				args["mode"] != analysis.BatchMode || args["tableDiscoveryVersion"] != float64(1) ||
				args["assetId"] != unitAsset || args["unitProfileRef"].(nextstep.Object)["unitRef"] != unit {
				t.Fatal(next)
			}
			t.Setenv(analysis.TableReviewSetting, "")
			blocked, err := call("source.analysis.plan", args)
			if err != nil || blocked == nil || blocked.IsError || issuer.issues.Load() != 0 {
				t.Fatal("disabled plan", err, blocked)
			}
			if !strings.Contains(blocked.Content[0].(*mcp.TextContent).Text, "CSV") {
				t.Fatal("missing text-only fallback")
			}
			step := checkNext(t, nextContract(t), blocked)
			if step["reasonCode"] != "TABLE_REVIEW_DISABLED" || step["action"] != "BLOCKED" || !strings.Contains(step["userMessage"].(string), "CSV") || step["human"] != nil {
				t.Fatal(step)
			}
			t.Setenv(analysis.TableReviewSetting, "true")
			wrong := maps.Clone(args)
			wrong["assetId"], wrong["commandKey"] = uuid.NewString(), uuid.NewString()
			result, err := call("source.analysis.plan", wrong)
			if err != nil || result == nil || !result.IsError || ownerObject(result)["code"] != analysis.SafeError(analysis.ErrProfile) {
				t.Fatal(result, err)
			}
			for range 2 {
				result, err = call("source.analysis.plan", args)
				if err != nil || result == nil || result.IsError || ownerObject(result)["phase"] != "ROW_CLASSES" {
					t.Fatal(result, err)
				}
			}
			missing := maps.Clone(args)
			delete(missing, "assetId")
			if result, err := call("source.analysis.plan", missing); err == nil && (result == nil || !result.IsError) {
				t.Fatal("FILE plan accepted without assetId")
			}
			if got := issuer.issues.Load(); got != 1 {
				t.Fatalf("issue calls = %d, want one for the valid start and its replay", got)
			}
		})
	}
}

func TestCSVPreview(t *testing.T) {
	enableCodelist255(t)
	for _, cursor := range []string{"", "page"} {
		t.Setenv(analysis.FileUnitBatchSetting, "true")
		args, _ := json.Marshal(nextstep.Object{"view": "UNIT", "unitRef": "table:0", "profileId": unitProfile, "distinctValuesCursor": cursor})
		body, _ := json.Marshal(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "headerConfirmed": true, "origin": nextstep.Object{"assetId": unitAsset}, "profileVersion": 1, "profileId": unitProfile, "unitRef": "table:0", "view": "UNIT", "status": "READY", "offset": 0, "columnCount": 1, "hasMore": false, "columns": []any{nextstep.Object{"ordinal": 0, "name": "category", "accessLabel": "OPEN", "distinctCount": 1, "distinctValues": []string{"synthetic"}, "distinctValuesCursor": "page"}}})
		got, err := projectUnitPreview(args, body)
		if cursor != "" {
			if err != analysis.ErrCursor || len(got) != 0 {
				t.Fatal("retired value cursor", err)
			}
			continue
		}
		if err != nil || strings.Contains(string(got), "synthetic") || strings.Contains(string(got), "distinctValues") || strings.Contains(string(got), "distinctCount") {
			t.Error("unsafe CSV projection", err)
		}
	}
}
