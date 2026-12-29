package kernel

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type managedRowStore struct {
	batchSDKStore
	models map[string]string
}

func (s *managedRowStore) PinFileRowModel(_ context.Context, scope analysis.Scope, _ string, start analysis.BatchStart, version string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope != s.scope || start.ID != s.start.ID || start.FileContracts != s.start.FileContracts || start.Row != nil {
		return "", analysis.ErrScope
	}
	if s.models[version] == "" {
		s.models[version] = uuid.NewString()
	}
	return s.models[version], nil
}

type fileRowAuth struct{ source string }

func (a fileRowAuth) Authorize(_ context.Context, r orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	allowed := r.CapabilityID == "ouf.managed-source.preview" ||
		r.CapabilityID == "ouf.managed-source.onboarding.review.prepare" && r.Resource.ResourceID == a.source && r.Resource.Attributes["onboardingVersionId"] != ""
	return orchestration.AuthorizationDecision{Allowed: allowed, DecisionRef: "fixture"}, nil
}

func TestRowModelManagedReview(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	raw, err := os.ReadFile("../../contracts/ouf.row-model.v2/casi-riferimento/liste.json")
	var fixture struct{ Model analysis.RowModel }
	if err != nil || json.Unmarshal(raw, &fixture) != nil {
		t.Fatal(err)
	}
	doc := fixture.Model
	unit := doc.Source.UnitProfileRef
	installRowUnit(t, doc.Tenant, unit)
	t.Setenv(analysis.TableCatalogSetting, doc.Catalog.Hash)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const capability = "ouf.managed-source.onboarding.review.prepare"
	identity := requestIdentity{Identity: orchestration.Identity{Issuer: "issuer", Audience: "gateway", PrincipalID: "actor", TenantID: doc.Tenant, ServicePrincipalID: "client", ActorType: "HUMAN", Delegation: "test", Scopes: []string{capability, "ouf.managed-source.preview"}}}
	store := &managedRowStore{models: map[string]string{}}
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	echo := false
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.CapabilityID {
		case "ouf.managed-source.preview":
			return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "headerConfirmed": true, "view": "UNIT", "status": "READY", "unitKind": "TABLE",
				"unitRef": unit.UnitRef, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "columnsHash": unit.SchemaHash,
				"origin": nextstep.Object{"assetId": unitAsset}, "columnCount": 3, "offset": 0, "hasMore": false, "columns": []nextstep.Object{
					{"name": "sigla", "ordinal": 0}, {"name": "lista", "ordinal": 1}, {"name": "voce", "ordinal": 2}}})
		case capability:
			calls++
			var args nextstep.Object
			if json.Unmarshal(r.Arguments, &args) != nil || len(args) != 6 || args["analysisId"] != nil || r.RowOperation != 0 ||
				r.Identity.Delegation == "" || r.IdempotencyKey != args["commandKey"] || r.Owner != "onboarding" || r.OperationClass != "COMMAND" {
				t.Fatal("wrong file envelope", args)
			}
			version := args["onboardingVersionId"].(string)
			binding := args["rowModelBinding"].(nextstep.Object)
			if len(binding) != 3 || binding["contract"] != doc.Contract || binding["batchId"] != store.start.ID ||
				binding["analysisId"] != store.models[version] || !analysis.ValidBatchAttempt(store.models[version]) {
				t.Fatal("unpersisted binding", binding)
			}
			if echo {
				return batchDecisionOwnerReply(args)
			}
			return batchDecisionOwnerReply(nextstep.Object{"sourceId": doc.Source.SourceID, "onboardingVersionId": version, "lockVersion": 2, "workflowState": "IN_REVIEW"})
		default:
			t.Fatal("unexpected dispatch", r.CapabilityID)
			return orchestration.GatewayResponse{}, analysis.ErrScope
		}
	})
	service := &orchestration.Service{Auth: mandateTestAuth{fileRowAuth{doc.Source.SourceID}}, Admission: store, Gateway: gateway, RequireDelegation: true, FingerprintKey: make([]byte, 32)}
	coordinator := analysis.Coordinator{Service: service, Store: store, Manifest: snapshot}
	key := uuid.NewString()
	b := analysis.BatchStartBinding{Mode: analysis.BatchMode, TableDiscoveryVersion: 1, CommandKey: key, StartRef: key, Installation: "fixture", Workload: "mcp",
		Issuer: identity.Issuer, Audience: identity.Audience, Subject: identity.PrincipalID, Tenant: doc.Tenant, Client: identity.ServicePrincipalID, Scope: identity.Scopes,
		AssetID: unitAsset, UnitProfileRef: &unit, ProfileID: unit.ProfileID, SchemaHash: strings.TrimPrefix(unit.SchemaHash, "sha256:")}
	// Seed the predecessor checkpoint. New starts now require a live pin,
	// but this signed v2 practice must still use its historical selector.
	p := analysis.Profile{AssetID: unitAsset, ProfileID: unit.ProfileID, Version: unit.Version, SchemaHash: unit.SchemaHash, UnitRef: unit.UnitRef, ColumnCount: 3}
	scope := analysis.IdentityScope(identity.Identity)
	id := analysis.BatchIDForVersion(scope, p, mandateTestEpoch, 1)
	checkpoint := analysis.BatchStart{Profile: p, ID: id, TableDiscoveryVersion: 1, Epoch: mandateTestEpoch, Authority: analysis.BatchAuthorityBinding(identity.Identity), FileContracts: analysis.RowContracts{Model: doc.Contract, Bundle: "ouf.mapping-bundle.v1", Outcome: "ouf.lot-outcome.v1"}}
	pending := analysis.BatchMandate{StartRef: key, Generation: 1, CommandKey: key, StartBinding: testMandateBinding("start-binding", b)}
	intent := analysis.Digest([]any{analysis.BatchMode, unitAsset, unit.ProfileID, unit.SchemaHash, unit, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1}})
	if _, err = store.SaveBatchMandateStart(t.Context(), scope, "", key, intent, checkpoint, pending); err != nil {
		t.Fatal(err)
	}
	ctx := analysis.WithBatchMandateGateway(t.Context(), &mandateTestIssuer{})
	start, err := coordinator.StartBatch(ctx, identity.Identity, unitAsset, "", "", key, testMandateBinding("start-proof", b), &unit, analysis.BatchDiscoveryContext{TableDiscoveryVersion: 1})
	if err != nil || start.FileContracts.Model != doc.Contract || start.Row != nil {
		t.Fatal("file plan", err)
	}
	session := func() *mcp.ClientSession {
		sdk := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
		server, err := newWorkflowServer(sdk, snapshot, service.FingerprintKey)
		if err != nil {
			t.Fatal(err)
		}
		server.analysisService, server.toolInputs = service, &toolInputCache{}
		c, _ := analysis.Find(snapshot, "source.onboarding.review.prepare")
		registerGovernedTool(server, c, snapshot, service)
		sdk.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				return next(context.WithValue(ctx, identityKey{}, identity), method, req)
			}
		})
		a, b := mcp.NewInMemoryTransports()
		srv, err := sdk.Connect(t.Context(), a, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { srv.Close() })
		client, err := mcp.NewClient(&mcp.Implementation{Name: "chat", Version: "1"}, nil).Connect(t.Context(), b, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { client.Close() })
		return client
	}
	chat := session()
	call := func(args nextstep.Object, fail bool) {
		t.Helper()
		resp, err := chat.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.review.prepare", Arguments: args})
		if err != nil || resp.IsError != fail {
			t.Fatal(resp, err)
		}
		body, _ := json.Marshal(resp)
		if strings.Contains(string(body), "rowModelBinding") {
			t.Fatal("private binding in chat")
		}
		for _, id := range store.models {
			if strings.Contains(string(body), id) {
				t.Fatal("private UUID in chat")
			}
		}
	}
	version := uuid.NewString()
	args := nextstep.Object{"analysisId": start.ID, "sourceId": doc.Source.SourceID, "onboardingVersionId": version, "commandKey": uuid.NewString(), "expectedVersion": 1, "unitProfileRef": unit}
	wrong := maps.Clone(args)
	wrong["sourceId"] = "wrong"
	call(wrong, true)
	identity.ServicePrincipalID = "other"
	call(args, true)
	identity.ServicePrincipalID = "client"
	identity.Scopes = identity.Scopes[1:]
	call(args, true)
	identity.Scopes = b.Scope
	wrong = maps.Clone(args)
	delete(wrong, "analysisId")
	call(wrong, true)
	wrong = maps.Clone(args)
	changed := unit
	changed.Version++
	wrong["unitProfileRef"] = changed
	call(wrong, true)
	if calls != 0 || len(store.models) != 0 {
		t.Fatal("denial after reservation")
	}
	call(args, false)
	first := store.models[version]
	chat = session()
	call(args, false)
	if store.models[version] != first || calls != 2 {
		t.Fatal("changed replay")
	}
	args["onboardingVersionId"], args["commandKey"] = uuid.NewString(), uuid.NewString()
	call(args, false)
	if len(store.models) != 2 || store.models[args["onboardingVersionId"].(string)] == first {
		t.Fatal("draft identity reused")
	}
	echo = true
	args["commandKey"] = uuid.NewString()
	call(args, true)
	echo = false
	t.Setenv(manifest.RowModelV2Setting, "false")
	call(args, true)
	if calls != 4 {
		t.Fatal("disabled profile fallback")
	}
}
