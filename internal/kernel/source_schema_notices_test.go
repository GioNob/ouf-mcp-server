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
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const testSchemaIncident = "ingestion:tenant-a:edicole:issue-one"
const testFrozenCheckpoint = "api-position:scope/7"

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
				"incidentKey": testSchemaIncident, "previousCheckpointRef": testFrozenCheckpoint,
				"since": "2026-11-20T08:00:00Z", "positionExpiresAt": "2026-11-30T08:00:00Z",
				"noticeStatus": "OPEN", "observationPolls": 2, "endpoint": "foreign-owner-payload",
				"differences": []railObject{{"field": "categoria", "change": "NULLABILITY_CHANGED", "detail": "foreign-owner-payload"}},
			})
		}
		_ = json.NewEncoder(w).Encode(railObject{"notices": notices, "hasMore": false, "next": nil})
	}))
	defer upstream.Close()
	client := schemaChangeSession(t, upstream)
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
		if len(rows) != 1 || notice["noticeStatus"] != "OPEN" || notice["frozenCheckpointRef"] != testFrozenCheckpoint ||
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
	client := schemaChangeSession(t, upstream)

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
	revision, _ := next["arguments"].(railObject)
	if next["action"] != "CALL_TOOL" || next["tool"] != "source.onboarding.revision.prepare" || revision["incidentKey"] != incidentKey {
		t.Fatal("expected the full incident key in the revision continuation", next)
	}
}

func TestSchemaChangeDeltaContinuation(t *testing.T) {
	const parentID = "00000000-0000-4000-8000-000000000001"
	const profileID = "00000000-0000-4000-8000-000000000002"
	const observedRef = "schema:observed"
	const configurationHash = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	var mode atomic.Int32
	var revisionCalls atomic.Int32
	profile := railObject{"profileId": profileID, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": configurationHash}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Arguments railObject }
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		args := req.Arguments
		out := railObject{"sourceId": "edicole", "collection": "edicole", "incidentKey": testSchemaIncident, "frozenCheckpointRef": testFrozenCheckpoint}
		switch r.URL.Path {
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
				out["parentVersionId"], out["observedSchemaRef"], out["unitProfileRef"] = parentID, observedRef, profile
				out["configurationHash"], out["expectedVersion"] = configurationHash, 7
				out["observationVersion"] = "poll-1"
				if mode.Load() == 1 {
					out["observationVersion"] = "poll-2"
				}
				if mode.Load() == 7 {
					out["observedSchemaRef"] = "schema:changed-again"
				}
				if mode.Load() == 8 {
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
			if mode.Load() == 9 || mode.Load() == 10 {
				out["schema"], out["state"] = sourceAPIConversation, "DELTA_COMPLETE"
			} else {
				out = railObject{"items": []railObject{out, {"sourceId": "edicole", "collection": "cantieri", "incidentKey": "other"}}}
			}
		case "/source.revision/prepare":
			revisionCalls.Add(1)
			if args["parentVersionId"] != parentID || args["observedSchemaRef"] != observedRef || args["incidentKey"] != testSchemaIncident ||
				args["configurationHash"] != configurationHash || args["expectedVersion"] != float64(7) || args["commandKey"] == nil ||
				args["unitProfileRef"].(railObject)["unitRef"] != "collection:0" || r.Header.Get("If-Match") != `W/"ov:7"` {
				t.Error("revision selectors not forwarded", args)
			}
			out["schema"], out["state"] = sourceAPIConversation, "REVISION_PENDING"
			out["parentVersionId"], out["observedSchemaRef"], out["unitProfileRef"] = parentID, observedRef, profile
			out["reviewUrl"], out["expiresAt"], out["observationVersion"] = "https://"+r.Host+"/review/fixture", time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "review-one"
			out = railObject{"sourceAPI": out}
		default:
			t.Error("unexpected dispatch", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer upstream.Close()
	client := schemaChangeSession(t, upstream)
	delta := railObject{"sourceId": "edicole", "collection": "edicole", "incidentKey": testSchemaIncident}
	body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	if body["blockCode"] != "SCHEMA_CHANGED" || body["frozenCheckpointRef"] != testFrozenCheckpoint || body["positionExpiresAt"] == nil || next["tool"] != "source.onboarding.revision.prepare" {
		t.Fatal("incomplete delta block", body)
	}
	revision := next["arguments"].(railObject)
	mode.Store(1)
	_, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	if revision["commandKey"] != next["arguments"].(railObject)["commandKey"] {
		t.Fatal("observational poll changed identity of the same revision command")
	}
	mode.Store(7)
	_, next = callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
	updated := next["arguments"].(railObject)
	if updated["observedSchemaRef"] != "schema:changed-again" || updated["commandKey"] == revision["commandKey"] {
		t.Fatal("new comparison reused the original revision command", updated)
	}
	_, next = callSchemaChangeTool(t, client, "source.onboarding.revision.prepare", revision)
	if next["action"] != "WAIT_FOR_HUMAN" || next["tool"] != "ouf.wait" || revisionCalls.Load() != 1 {
		t.Fatal("expected native THS wait", next)
	}
	mode.Store(8)
	_, next = callSchemaChangeTool(t, client, "ouf.wait", next["arguments"].(railObject))
	if next["action"] != "POLL" || next["tool"] != "ouf.ingestion.delta.read" {
		t.Fatal("wait failed to continue with the delta poll", next)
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
		t.Run(tc.name, func(t *testing.T) {
			mode.Store(tc.mode)
			body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", delta)
			if body["state"] != tc.state || next["action"] != tc.action || tc.publication != "" && body["publicationRef"] != tc.publication {
				t.Fatal("unexpected delta result", body)
			}
			if tc.action == "POLL" && (next["arguments"].(railObject)["incidentKey"] != testSchemaIncident || next["deadline"] == nil || body["definitive"] != false) {
				t.Fatal("unbound or unbounded resume poll", body)
			}
			if tc.action == "BLOCKED" && (next["actor"] != "HUMAN_THS" || body["noticeStatus"] != "OPEN" || body["gapToCheckpointRef"] == nil) {
				t.Fatal("missing governed recovery", body)
			}
		})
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

	client := schemaChangeSession(t, upstream)
	body, next := callSchemaChangeTool(t, client, "ouf.ingestion.delta.read", railObject{"sourceId": "edicole"})
	if body["state"] != "RESUME_RUNNING" || body["definitive"] != false || next["action"] != "POLL" || next["deadline"] == nil {
		t.Fatal("expected a bounded poll while the notice is open", body)
	}
}

func schemaChangeSession(t *testing.T, upstream *httptest.Server) *mcp.ClientSession {
	t.Helper()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for i, c := range snapshot.Capabilities {
		if c.ToolName == sourceNoticesTool || c.ToolName == "ouf.ingestion.delta.read" {
			snapshot.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
	store := &apiRailStore{attemptKeys: map[uuid.UUID]string{}, intents: map[string]orchestration.SourceAPIIntent{}, reads: map[string]*orchestration.SourceAPIReadBudget{}}
	service := &orchestration.Service{Admission: store, Auth: analysisSDKAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := handlerWithManifest(slog.Default(), service, nil, false, "", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return governedTestSession(t, handler, "ouf.onboarding.schema-notices.read ingestion.operations.read ouf.onboarding.revision.prepare")
}

func callSchemaChangeTool(t *testing.T, session *mcp.ClientSession, tool string, args railObject) (railObject, railObject) {
	t.Helper()
	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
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
