package kernel

import (
	"bytes"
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

func TestD109CredentialBoundarySDK(t *testing.T) {
	for _, setting := range []string{"false", "true"} {
		t.Run(setting, func(t *testing.T) {
			enableCodelist255(t)
			t.Setenv(manifest.CodelistSetting, setting)
			checkCredentialBoundarySDK(t)
		})
	}
}

func checkCredentialBoundarySDK(t *testing.T) {
	ctx := context.Background()
	const read, registration, selectTool = "source.api.read", "source.api.registration.prepare", "source.api.collections.select"
	const practice, binding = "practice-a", "gateway://sources/d109-fixture"
	secret := uuid.NewString()
	endpoint := "https://" + strings.Join([]string{"d109", "example"}, ".")
	var commands, before, reads atomic.Int32
	ths := httptest.NewTLSServer(nil)
	defer ths.Close()
	var logs bytes.Buffer
	csrf := time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
	credentialState := func() railObject {
		return railObject{"schema": sourceAPIConversation, "state": "CREDENTIAL_REQUIRED", "practiceRef": practice,
			"observationVersion": "credential-v1", "reviewUrl": ths.URL, "expiresAt": csrf, "credentialRef": secret, "endpoint": endpoint,
			"next": railObject{"credential": secret}}
	}
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req orchestration.GatewayRequest
		var args railObject
		if json.NewDecoder(r.Body).Decode(&req) != nil || json.Unmarshal(req.Arguments, &args) != nil || strings.Contains(string(req.Arguments), secret) || r.Header.Get("X-OUF-Delegation") == "" {
			t.Error("invalid or sensitive dispatch")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/source.api/read":
			reads.Add(1)
			if args["principalId"] != nil || args["tenantId"] != nil {
				t.Error("identity accepted as a tool argument")
			}
			if args["practiceRef"] == practice {
				if before.Load() == 0 {
					_ = json.NewEncoder(w).Encode(credentialState())
				} else {
					_ = json.NewEncoder(w).Encode(railObject{"schema": sourceAPIConversation, "state": "BINDING_AVAILABLE", "practiceRef": practice, "bindingRef": binding, "observationVersion": "bound-v2"})
				}
				return
			}
			if args["commandKey"] != nil {
				state := credentialState()
				state["commandKey"] = args["commandKey"]
				_ = json.NewEncoder(w).Encode(state)
				return
			}
			_ = json.NewEncoder(w).Encode(railObject{"schema": sourceAPIConversation, "state": "EMPTY"})
		case "/source.api/registration/prepare":
			commands.Add(1)
			if args["endpoint"] != endpoint || req.IdempotencyKey != args["commandKey"] {
				t.Error("registration lost the original endpoint or key")
			}
			// The intermediary loses the successful owner's reply.
			w.WriteHeader(502)
			_ = json.NewEncoder(w).Encode(railObject{"code": "GATEWAY_TIMEOUT", "detail": secret})
		default:
			t.Error("unexpected upstream dispatch", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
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
		if c.NextPolicy == "sourceAPI" {
			snapshot.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
	store := &apiRailStore{attemptKeys: map[uuid.UUID]string{}, intents: map[string]orchestration.SourceAPIIntent{}, reads: map[string]*orchestration.SourceAPIReadBudget{}}
	service := &orchestration.Service{Admission: store, Auth: analysisSDKAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := handlerWithManifest(slog.New(slog.NewTextHandler(&logs, nil)), service, nil, false, "", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	session := governedTestSession(t, handler, "ouf.source.api.read ouf.source.api.registration.prepare ouf.source.api.collections.read ouf.source.api.collections.select")
	contract := nextContract(t)
	call := func(tool string, args railObject, failed bool) (railObject, railObject) {
		t.Helper()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || result.IsError != failed {
			t.Fatalf("%s: %v %v", tool, result, err)
		}
		wire, _ := json.Marshal(result)
		if bytes.Contains(wire, []byte(secret)) || bytes.Contains(wire, []byte(endpoint)) || bytes.Contains(logs.Bytes(), []byte(secret)) {
			t.Fatal("sensitive data escaped the boundary")
		}
		return ownerObject(result), checkNext(t, contract, result)
	}
	opened, next := call(read, railObject{"view": "OPEN"}, false)
	if next["reasonCode"] != "SOURCE_API_ENDPOINT_REQUIRED" || opened["nextCommandKey"] == nil {
		t.Fatal(next)
	}
	original := opened["nextCommandKey"].(string)
	_, next = call(registration, railObject{"endpoint": endpoint + "?api_key=" + secret, "commandKey": original}, true)
	if next["reasonCode"] != sourceAPIPlaintext || commands.Load() != 0 || reads.Load() != 1 {
		t.Fatal(next)
	}
	_, next = call(selectTool, railObject{"practiceRef": practice, "password": secret}, true)
	if next["reasonCode"] != sourceAPIPlaintext || next["action"] != "WAIT_FOR_HUMAN" || commands.Load() != 0 {
		t.Fatal(next)
	}
	_, next = call(registration, railObject{"endpoint": endpoint, "commandKey": original}, true)
	if next["reasonCode"] != "SOURCE_API_RECEIPT_REQUIRED" || next["tool"] != read || next["arguments"].(railObject)["commandKey"] != original {
		t.Fatal(next)
	}
	_, next = call(read, next["arguments"].(railObject), false)
	if next["reasonCode"] != "SOURCE_API_CREDENTIAL_REQUIRED" || next["tool"] != "ouf.wait" || commands.Load() != 1 {
		t.Fatal(next)
	}
	before.Store(1) // the simulated THS stores the credential out of band.
	_, next = call("ouf.wait", next["arguments"].(railObject), false)
	if next["reasonCode"] != "SOURCE_API_BINDING_AVAILABLE" || next["tool"] != "source.api.collections.read" || commands.Load() != 1 {
		t.Fatal(next)
	}
}

func TestAPIQuarantineProjection(t *testing.T) {
	for _, key := range []string{"quarantinedRows", "unidentifiedRows"} {
		for _, v := range []any{nil, "1", true, -1.0, 1.5, float64(1 << 53), json.Number("9007199254740991.1"), 0.0, json.Number("9007199254740991")} {
			out := projectAPIConversation(railObject{"schema": sourceAPIConversation, "state": "DELTA_COMPLETE", key: v, "message": "private", "heldRows": "private"})
			_, present := out[key]
			if out == nil || present != (v == 0.0 || v == json.Number("9007199254740991")) || out["message"] != nil || out["heldRows"] != nil {
				t.Errorf("%s %v: %v", key, v, out)
			}
		}
	}
}

func TestD109NativeIngestionProjection(t *testing.T) {
	now := time.Now().UTC()
	deadline := now.Add(time.Minute).Format(time.RFC3339Nano)
	const source, publication, run = "edicole", "bundle-fixture", "run-fixture"
	args := railObject{"sourceId": source, "publicationRef": publication, "runId": run, "practiceRef": "practice-a", "canonicalType": "fixture-type", "pollDeadline": deadline}
	row := railObject{"sourceId": source, "publicationRef": publication, "runId": run, "reasonCode": "SOURCE_API_TIME_ZERO_RUNNING", "nextAction": "POLL", "pollAfterSeconds": 10.0}
	body := railObject{"items": []any{row}, "partial": false}
	obs := nativeAPIIngestion("ouf.ingestion.status", args, body, now, 3600)
	if obs["state"] != "TIME_ZERO_RUNNING" || obs["deadline"] != deadline || !apiConversationMatches(args, obs) {
		t.Fatal(obs)
	}
	row["reasonCode"], row["nextAction"] = "SOURCE_API_TIME_ZERO_COMPLETE", "CALL_TOOL"
	row["confirmedCheckpointRef"], row["udpHandoffConfirmed"] = "api-position:scope/3", true
	obs = nativeAPIIngestion("ouf.ingestion.status", args, body, now, 3600)
	if obs["positionConfirmed"] != true || obs["udpHandoffConfirmed"] != true || obs["canonicalType"] != "fixture-type" {
		t.Fatal(obs)
	}
	args["runId"] = "another-run"
	if apiConversationMatches(args, obs) {
		t.Fatal("completion can be associated with another run")
	}
	body["partial"] = true
	if nativeAPIIngestion("ouf.ingestion.status", args, body, now, 3600) != nil {
		t.Fatal("partial results advance the conversation")
	}
	body["partial"] = false
	row["reasonCode"], row["nextAction"], row["incidentKey"] = "POSITION_LOST", "BLOCKED", "notice-a"
	obs = nativeAPIIngestion("ouf.ingestion.delta.read", railObject{"sourceId": source}, body, now, 3600)
	if obs["state"] != "POSITION_LOST" || obs["incidentKey"] != "notice-a" {
		t.Fatal(obs)
	}
}

func TestD109TimeZeroStatusDispatchesExactSelectors(t *testing.T) {
	const tool, source, publication, run = "ouf.ingestion.status", "fixture-source", "publication-a", "run-a"
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req orchestration.GatewayRequest
		var selectors railObject
		if json.NewDecoder(r.Body).Decode(&req) != nil || json.Unmarshal(req.Arguments, &selectors) != nil {
			t.Error("invalid status request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.CapabilityID != tool || selectors["sourceId"] != source || selectors["publicationRef"] != publication || selectors["runId"] != run && selectors["runId"] != "run-b" {
			t.Errorf("unexpected status selectors: %v", selectors)
		}
		// A source-only read returns another run. The second case also
		// exercises rejection when the owner returns a mismatched run.
		selected := run
		if selectors["publicationRef"] != publication || selectors["runId"] == nil {
			selected = "other-run"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(railObject{"items": []any{railObject{
			"sourceId": source, "publicationRef": publication, "runId": selected,
			"reasonCode": "SOURCE_API_TIME_ZERO_RUNNING", "nextAction": "POLL", "pollAfterSeconds": 17,
		}}, "partial": false})
	}))
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	service := &orchestration.Service{Admission: &statusAdmission{}, Auth: analysisSDKAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := NewGovernedHTTPHandler(slog.Default(), service)
	if err != nil {
		t.Fatal(err)
	}
	session := governedTestSession(t, handler, "ingestion.operations.read")
	contract := nextContract(t)
	for _, requested := range []string{run, "run-b"} {
		t.Run(requested, func(t *testing.T) {
			args := railObject{"sourceId": source, "publicationRef": publication, "runId": requested}
			result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			out := ownerObject(result)
			if requested != run {
				if !result.IsError || out["code"] != "OWNER_RESULT_INVALID" {
					t.Fatal(out)
				}
				return
			}
			if result.IsError || out["runId"] != run || out["publicationRef"] != publication {
				t.Fatal(out)
			}
			next := checkNext(t, contract, result)
			if next["action"] != "POLL" || next["tool"] != "ouf.wait" || next["pollAfterSeconds"] != 17.0 {
				t.Fatal(next)
			}
		})
	}
}
