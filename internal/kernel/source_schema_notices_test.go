package kernel

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const testSchemaIncident = "ingestion:tenant-a:edicole:issue-one"
const testSchemaScope = "00000000-0000-4000-8000-000000000003"
const testFrozenCheckpoint = "api-position:" + testSchemaScope + "/7"
const testObservedSchemaScope = "api-schema:" + testSchemaScope + "/"
const testObservedSchema = testObservedSchemaScope + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
const testChangedSchema = testObservedSchemaScope + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

func TestSchemaNoticesAtFirstInteractionAndAfterRevocation(t *testing.T) {
	var revoked atomic.Bool
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/source.onboarding/notices/read" {
			t.Error("unexpected notice dispatch", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req struct{ Arguments railObject }
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Arguments["state"] != "OPEN" || req.Arguments["limit"] != float64(3) || len(req.Arguments) != 2 {
			t.Error("expected a bounded, read-only notice request", req.Arguments)
		}
		calls.Add(1)
		notices := []any{}
		if !revoked.Load() {
			notices = append(notices, railObject{
				"noticeId": "notice-one", "sourceId": "edicole", "sourceName": "Edicole", "collection": "edicole",
				"incidentKey": testSchemaIncident, "observedSchemaRef": testObservedSchema, "previousCheckpointRef": testFrozenCheckpoint,
				"since": "2026-11-20T08:00:00Z", "positionExpiresAt": "2026-11-30T08:00:00Z",
				"noticeStatus": "OPEN", "observationPolls": 2, "endpoint": "foreign-owner-payload",
				"differences": []railObject{{"field": "categoria", "change": "NULLABILITY_CHANGED", "detail": "foreign-owner-payload"}},
			})
		}
		_ = json.NewEncoder(w).Encode(railObject{"notices": notices, "hasMore": false, "next": nil})
	}))
	defer upstream.Close()
	client := schemaChangeSession(t, upstream.URL, upstream.Client(), analysisSDKAuth{})
	if !strings.Contains(client.InitializeResult().Instructions, sourceNoticesTool) {
		t.Fatal("missing first-interaction instruction")
	}
	call := func() (railObject, railObject) {
		t.Helper()
		return callSchemaChangeTool(t, client, sourceNoticesTool, railObject{})
	}
	for range 2 {
		body, next := call()
		rows, _ := body["notices"].([]any)
		choices, _ := next["alternatives"].([]any)
		if len(rows) != 1 || len(choices) != 1 {
			t.Fatal("expected one visible notice and action", body)
		}
		notice := rows[0].(railObject)
		choice := choices[0].(railObject)
		args := choice["arguments"].(railObject)
		if notice["noticeStatus"] != "OPEN" || notice["frozenCheckpointRef"] != testFrozenCheckpoint || notice["observedSchemaRef"] != testObservedSchema ||
			notice["blockedSeconds"] == nil || notice["positionExpiresAt"] == nil || len(notice["differences"].([]any)) != 1 ||
			next["action"] != "BLOCKED" || choice["tool"] != "ouf.ingestion.delta.read" || args["incidentKey"] != testSchemaIncident || args["collection"] != "edicole" {
			t.Fatal("invalid notice or continuation", body)
		}
		wire, _ := json.Marshal(body)
		if strings.Contains(string(wire), "foreign-owner-payload") {
			t.Fatal("unprojected owner data in notice")
		}
	}
	revoked.Store(true)
	body, next := call()
	if len(body["notices"].([]any)) != 0 || next["action"] != "DONE" || calls.Load() != 3 {
		t.Fatal("revocation did not take effect on the next read", body)
	}
}

func TestSchemaNoticeWithLongIncidentKey(t *testing.T) {
	sourceID := strings.Repeat("s", 160)
	incidentKey := "ingestion:" + strings.Repeat("t", 128) + ":" + sourceID + ":" + strings.Repeat("i", 128)
	const schemaHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var out railObject
		switch r.URL.Path {
		case "/source.onboarding/notices/read":
			out = railObject{"hasMore": false, "notices": []railObject{
				{"noticeId": "notice-long", "sourceId": sourceID, "collection": "edicole", "incidentKey": incidentKey, "frozenCheckpointRef": testFrozenCheckpoint},
				{"noticeId": "notice-other", "sourceId": "edicole", "collection": "edicole", "incidentKey": testSchemaIncident, "frozenCheckpointRef": testFrozenCheckpoint},
			}}
		case "/ouf.ingestion.delta.read":
			out = railObject{
				"schema": sourceAPIConversation, "state": "SCHEMA_CHANGED", "sourceId": sourceID, "collection": "edicole",
				"incidentKey": incidentKey, "observedSchemaRef": "schema:observed", "frozenCheckpointRef": testFrozenCheckpoint,
				"parentVersionId": "00000000-0000-4000-8000-000000000001", "expectedVersion": 7, "configurationHash": schemaHash,
				"unitProfileRef": railObject{"profileId": "00000000-0000-4000-8000-000000000002", "profileVersion": 1, "unitRef": "collection:0", "schemaHash": schemaHash},
			}
		default:
			t.Error("unexpected dispatch", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer upstream.Close()
	client := schemaChangeSession(t, upstream.URL, upstream.Client(), analysisSDKAuth{})

	body, next := callSchemaChangeTool(t, client, sourceNoticesTool, railObject{})
	rows, _ := body["notices"].([]any)
	choices, _ := next["alternatives"].([]any)
	if len(rows) != 2 || len(choices) != 2 || rows[0].(railObject)["incidentKey"] != incidentKey {
		t.Fatal("expected both notices and their continuations", body)
	}
	choice := choices[0].(railObject)
	args := choice["arguments"].(railObject)
	if choice["tool"] != "ouf.ingestion.delta.read" || args["incidentKey"] != incidentKey {
		t.Fatal("expected the full incident key in the delta continuation", choice)
	}
	_, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", args)
	if next["action"] != "CALL_TOOL" || next["reasonCode"] != "NEW_PUBLICATION_REQUIRED" ||
		next["tool"] != "source.onboarding.revision.prepare" || next["arguments"].(railObject)["incidentKey"] != incidentKey {
		t.Fatal("the revision command must retain the full incident key", next)
	}
}

func TestSchemaChangeDeltaContinuation(t *testing.T) {
	// Keep both HTTP servers in memory so the polling clock can advance.
	synctest.Test(t, testSchemaChangeDeltaContinuation)
}

func testSchemaChangeDeltaContinuation(t *testing.T) {
	const parentID = "00000000-0000-4000-8000-000000000001"
	const profileID = "00000000-0000-4000-8000-000000000002"
	const configurationHash = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	const schemaHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const parentCapability = "ouf.managed-source.onboarding.read"
	var mode atomic.Int32
	var denyParent atomic.Bool
	var parentGrantChecks atomic.Int32
	var parentReads atomic.Int32
	var revisionCalls atomic.Int32
	auth := schemaChangeAuth(func(ctx context.Context, req orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
		if req.CapabilityID == parentCapability {
			parentGrantChecks.Add(1)
			if req.Owner != "onboarding" || req.OperationClass != "READ" || req.Identity.Delegation != "human-proof" ||
				req.Resource.TenantID != "tenant-a" || req.Resource.ResourceType != "source" || req.Resource.ResourceID != "edicole" ||
				req.Resource.Attributes["onboardingVersionId"] != parentID {
				t.Error("parent read did not request authorization for the exact resource", req.Resource)
				return orchestration.AuthorizationDecision{DecisionCode: "NO_APPLICABLE_GRANT"}, nil
			}
			if denyParent.Load() {
				return orchestration.AuthorizationDecision{DecisionCode: "NO_APPLICABLE_GRANT"}, nil
			}
		}
		return (analysisSDKAuth{}).Authorize(ctx, req)
	})
	profile := railObject{"profileId": profileID, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": schemaHash}
	upstream := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CapabilityID, Owner, OperationClass string
			Arguments                           railObject
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		args := req.Arguments
		out := railObject{"sourceId": "edicole", "collection": "edicole", "incidentKey": testSchemaIncident, "frozenCheckpointRef": testFrozenCheckpoint}
		switch r.URL.Path {
		case "/source.onboarding/notices/read":
			out = railObject{"notices": []railObject{{
				"noticeId": "notice-one", "sourceId": "edicole", "collection": "edicole",
				"incidentKey": testSchemaIncident, "observedSchemaRef": testObservedSchema,
				"frozenCheckpointRef": testFrozenCheckpoint, "noticeStatus": "OPEN",
			}}, "hasMore": false}
		case "/ouf.ingestion.delta.read":
			if args["sourceId"] != "edicole" || args["collection"] != "edicole" || len(args) != 2 {
				t.Error("unexpected delta selectors", args)
			}
			out["confirmedCheckpointRef"] = testFrozenCheckpoint
			out["noticeStatus"] = "OPEN"
			out["positionExpiresAt"] = "2026-11-30T08:00:00Z"
			switch mode.Load() {
			case 0, 1, 7, 8:
				out["reasonCode"] = "NEW_PUBLICATION_REQUIRED"
				out["blockCode"] = "SCHEMA_CHANGED"
				out["parentVersionId"], out["observedSchemaRef"], out["unitProfileRef"] = parentID, testObservedSchema, profile
				out["configurationHash"] = configurationHash
				out["observationVersion"] = "poll-1"
				switch mode.Load() {
				case 1:
					out["observationVersion"] = "poll-2"
				case 7:
					out["observedSchemaRef"] = testChangedSchema
				case 8:
					mode.Store(2)
				}
			case 2, 9:
				out["reasonCode"], out["publicationRef"], out["definitive"] = "SOURCE_API_DELTA_COMPLETE", "bundle:approved", true
			case 3, 4, 10:
				out["reasonCode"], out["noticeStatus"], out["definitive"] = "SOURCE_API_DELTA_COMPLETE", "RESOLVED", true
				out["publicationRef"], out["resolutionReason"] = "bundle:approved", "REVISION_ACTIVATED"
				if mode.Load() == 4 {
					out["publicationRef"], out["resolutionReason"] = "bundle:original", "SCHEMA_RETURNED"
				}
				out["confirmedCheckpointRef"] = "api-position:scope/8"
			case 5, 6:
				out["reasonCode"], out["gapFromCheckpointRef"] = "POSITION_LOST", testFrozenCheckpoint
				out["gapToCheckpointRef"] = "api-position:cut/11"
				if mode.Load() == 6 {
					out["reasonCode"] = "EPOCH_CHANGED"
				}
			}
			switch mode.Load() {
			case 9, 10:
				out["schema"], out["state"] = sourceAPIConversation, "DELTA_COMPLETE"
			default:
				out = railObject{"items": []railObject{out, {"sourceId": "edicole", "collection": "cantieri", "incidentKey": "other"}}}
			}
		case "/managed.file/review-read":
			parentReads.Add(1)
			if req.CapabilityID != parentCapability || req.Owner != "onboarding" || req.OperationClass != "READ" ||
				r.Header.Get("X-OUF-Delegation") != "human-proof" || len(args) != 2 || args["sourceId"] != "edicole" || args["onboardingVersionId"] != parentID {
				t.Error("expected a governed read of the exact parent", req)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			out = railObject{"sourceId": "edicole", "onboardingVersionId": parentID, "workflowState": "ACTIVE",
				"configurationHash": configurationHash, "lockVersion": 7}
		case "/source.revision/prepare":
			revisionCalls.Add(1)
			pin, _ := args["unitProfileRef"].(railObject)
			if args["sourceId"] != "edicole" || args["parentVersionId"] != parentID || args["incidentKey"] != testSchemaIncident ||
				args["observedSchemaRef"] != testObservedSchema || args["configurationHash"] != configurationHash ||
				args["expectedVersion"] != float64(7) || args["publicationEffect"] != "NEW_PUBLICATION_MAY_START_ACQUISITION" ||
				pin["profileId"] != profileID || pin["unitRef"] != "collection:0" ||
				pin["schemaHash"] != strings.TrimPrefix(schemaHash, "sha256:") || r.Header.Get("If-Match") != `W/"ov:7"` {
				t.Error("revision did not preserve the owner selectors and precondition", args)
			}
			out["schema"], out["state"], out["noticeStatus"] = sourceAPIConversation, "REVISION_PENDING", "OPEN"
			out["parentVersionId"], out["observedSchemaRef"], out["unitProfileRef"] = parentID, testObservedSchema, profile
			out["reviewUrl"], out["expiresAt"] = "https://"+r.Host+"/review/fixture", time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
			out["observationVersion"] = "review-one"
			out = railObject{"sourceAPI": out}
		default:
			t.Error("unexpected dispatch", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	httpClient := upstream.Client()
	// The fake transport serves both schemes in memory. Use TLS for Gateway.
	gatewayURL := "https:" + strings.TrimPrefix(upstream.URL, "http:")
	client := schemaChangeSession(t, gatewayURL, httpClient, auth)
	_, next := callSchemaChangeTool(t, client, sourceNoticesTool, railObject{})
	choices := next["alternatives"].([]any)
	if len(choices) != 1 || choices[0].(railObject)["tool"] != "ouf.ingestion.delta.read" {
		t.Fatal("notice did not offer the affected delta", next)
	}
	delta := choices[0].(railObject)["arguments"].(railObject)
	body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	if body["blockCode"] != "SCHEMA_CHANGED" || body["observedSchemaRef"] != testObservedSchema ||
		body["frozenCheckpointRef"] != testFrozenCheckpoint || body["positionExpiresAt"] == nil ||
		next["action"] != "CALL_TOOL" || next["reasonCode"] != "NEW_PUBLICATION_REQUIRED" || next["tool"] != "source.onboarding.revision.prepare" {
		t.Fatal("incomplete delta block", body)
	}
	revision := next["arguments"].(railObject)
	if parentGrantChecks.Load() != 1 || parentReads.Load() != 1 || revision["observedSchemaRef"] != testObservedSchema ||
		revision["expectedVersion"] != float64(7) || revision["configurationHash"] != configurationHash {
		t.Fatal("revision must use the exact parent read and its preconditions", parentReads.Load(), revision)
	}
	if key, _ := revision["commandKey"].(string); key == "" {
		t.Fatal("revision has no command key")
	}
	denyParent.Store(true)
	body, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	if parentGrantChecks.Load() != 2 || parentReads.Load() != 1 || body["state"] != "SCHEMA_CHANGED" ||
		next["action"] != "BLOCKED" || next["reasonCode"] != "NEW_PUBLICATION_REQUIRED" || next["arguments"] != nil {
		t.Fatal("a denied parent read must block the revision without dispatching the read", body)
	}
	denyParent.Store(false)
	mode.Store(1)
	_, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	if revision["commandKey"] != next["arguments"].(railObject)["commandKey"] {
		t.Fatal("the same observed schema received a different command key")
	}
	mode.Store(7)
	_, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	updated := next["arguments"].(railObject)
	if updated["observedSchemaRef"] != testChangedSchema || updated["commandKey"] == revision["commandKey"] {
		t.Fatal("a changed schema reused the original command key", updated)
	}
	mode.Store(0)
	body, next = callSchemaChangeTool(t, client, "source.onboarding.revision.prepare", revision)
	human, _ := next["human"].(railObject)
	waitArgs, _ := next["arguments"].(railObject)
	waitRef, _ := waitArgs["waitRef"].(string)
	if revisionCalls.Load() != 1 || body["noticeStatus"] != "OPEN" || next["action"] != "WAIT_FOR_HUMAN" || next["tool"] != "ouf.wait" ||
		human["decisionKind"] != "APPROVE_OR_REJECT" || human["reviewUrl"] != body["reviewUrl"] || waitRef == "" {
		t.Fatalf("expected a signed THS wait for the open notice, got %v/%v", next["action"], next["reasonCode"])
	}
	mode.Store(8)
	body, next = callSchemaChangeTool(t, client, "ouf.wait", waitArgs)
	observation, _ := body["observation"].(railObject)
	if body["changed"] != true || observation["state"] != "RESUME_RUNNING" || next["action"] != "POLL" || next["tool"] != "ouf.wait" {
		t.Fatal("wait failed to observe resumed ingestion and continue with the delta poll", body)
	}
	for _, tc := range []struct {
		name                       string
		mode                       int32
		state, action, publication string
	}{
		{"replay or ACK before page confirmation", 2, "RESUME_RUNNING", "POLL", "bundle:approved"},
		{"confirmed page after revision", 3, "DELTA_COMPLETE", "DONE", "bundle:approved"},
		{"confirmed page after schema returned", 4, "DELTA_COMPLETE", "DONE", "bundle:original"},
		{"conversation response with notice still open", 9, "RESUME_RUNNING", "POLL", "bundle:approved"},
		{"conversation response after durable page confirmation", 10, "DELTA_COMPLETE", "DONE", "bundle:approved"},
		{"retention expired", 5, "POSITION_LOST", "BLOCKED", ""},
		{"epoch changed", 6, "POSITION_LOST", "BLOCKED", ""},
	} {
		mode.Store(tc.mode)
		body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
		if body["state"] != tc.state || next["action"] != tc.action || tc.publication != "" && body["publicationRef"] != tc.publication {
			t.Errorf("%s: unexpected delta result %v", tc.name, body)
			continue
		}
		if tc.action == "POLL" && (next["tool"] != "ouf.wait" || next["arguments"].(railObject)["waitRef"] == nil || next["deadline"] == nil || body["definitive"] != false) {
			t.Errorf("%s: unbound or unbounded resume poll %v", tc.name, body)
		}
		if tc.action == "BLOCKED" && (next["actor"] != "HUMAN_THS" || body["noticeStatus"] != "OPEN" || body["gapToCheckpointRef"] == nil) {
			t.Errorf("%s: missing governed recovery %v", tc.name, body)
		}
	}
}

func TestSchemaChangeDeltaOpenNoticeWithoutIncidentKey(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Arguments railObject }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Arguments) != 1 || req.Arguments["sourceId"] != "edicole" {
			t.Error("expected only the sourceId selector", req.Arguments, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(railObject{
			"schema": sourceAPIConversation, "state": "DELTA_COMPLETE", "sourceId": "edicole", "collection": "edicole",
			"noticeStatus": "OPEN", "definitive": true, "confirmedCheckpointRef": testFrozenCheckpoint,
		})
	}))
	defer upstream.Close()

	client := schemaChangeSession(t, upstream.URL, upstream.Client(), analysisSDKAuth{})
	body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", railObject{"sourceId": "edicole"})
	if body["state"] != "RESUME_RUNNING" || body["definitive"] != false || next["action"] != "POLL" || next["deadline"] == nil {
		t.Fatal("expected a bounded poll while the notice is open", body)
	}
}

type schemaChangeAuth func(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error)

func (auth schemaChangeAuth) Authorize(ctx context.Context, req orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return auth(ctx, req)
}

func schemaChangeSession(t *testing.T, gatewayURL string, httpClient *http.Client, auth orchestration.AuthorizationPort) *mcp.ClientSession {
	t.Helper()
	gateway, err := httpclient.NewGateway(gatewayURL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = httpClient
	store := &apiRailStore{attemptKeys: map[uuid.UUID]string{}, intents: map[string]orchestration.SourceAPIIntent{}, reads: map[string]*orchestration.SourceAPIReadBudget{}}
	service := &orchestration.Service{Admission: store, Auth: auth, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := NewGovernedHTTPHandler(slog.Default(), service)
	if err != nil {
		t.Fatal(err)
	}
	return governedTestSession(t, handler, "ouf.onboarding.schema-notices.read ingestion.operations.read ouf.managed-source.onboarding.read ouf.onboarding.revision.prepare")
}

func callSchemaChangeTool(t *testing.T, session *mcp.ClientSession, tool string, args railObject) (railObject, railObject) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil || result.IsError {
		t.Fatalf("%s: %v %v", tool, result, err)
	}
	body := result.StructuredContent.(railObject)
	next := body["next"].(railObject)
	if err := nextContract(t).Validate(next); err != nil {
		t.Fatal(err)
	}
	return body, next
}

func TestSchemaChangeRejectsAmbiguousEvidence(t *testing.T) {
	t.Run("repeated notice cursor", func(t *testing.T) {
		row := railObject{"noticeId": "notice-one", "sourceId": "edicole", "collection": "edicole", "frozenCheckpointRef": testFrozenCheckpoint}
		raw := railObject{"notices": []any{row}, "hasMore": true, "next": "opaque_cursor"}
		if out := projectSourceNotices(raw, railObject{}, time.Now()); out["nextCursor"] != "opaque_cursor" {
			t.Fatal("missing opaque continuation", out)
		}
		if projectSourceNotices(raw, railObject{"after": "opaque_cursor"}, time.Now()) != nil {
			t.Fatal("repeated cursor produced a continuation")
		}
	})
	for _, tc := range []struct {
		name      string
		incidents []string
	}{
		{"different incident", []string{"ingestion:tenant-a:edicole:issue-two"}},
		{"duplicate rows", []string{testSchemaIncident, testSchemaIncident}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := railObject{"sourceId": "edicole", "collection": "edicole", "incidentKey": testSchemaIncident}
			rows := make([]any, 0, len(tc.incidents))
			for _, incident := range tc.incidents {
				rows = append(rows, railObject{"sourceId": "edicole", "collection": "edicole", "incidentKey": incident, "reasonCode": "SOURCE_API_DELTA_COMPLETE"})
			}
			if nativeAPIIngestion("ouf.ingestion.delta.read", args, railObject{"items": rows}, time.Now(), 60) != nil {
				t.Fatal("unproven delta scope produced an observation")
			}
		})
	}
}
