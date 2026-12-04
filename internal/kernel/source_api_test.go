package kernel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (*analysisSDKStore) AnalysisProfile(context.Context, analysis.Scope, string, string) (analysis.Profile, error) {
	return analysis.Profile{}, nil
}

func (s *analysisSDKStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	a, err := s.statusAdmission.Reserve(ctx, in)
	if orchestration.IsSourceAPIRead(in.CapabilityID) {
		a.SourceAPIRead = &orchestration.SourceAPIReadBudget{Attempts: 1, Deadline: time.Now().Add(24 * time.Hour)}
	}
	return a, err
}

type apiRailStore struct {
	analysisSDKStore
	mu            sync.Mutex
	intents       map[string]orchestration.SourceAPIIntent
	reads         map[string]*orchestration.SourceAPIReadBudget
	attemptKeys   map[uuid.UUID]string
	failAdmission bool
}

func (s *apiRailStore) SourceAPIIntent(_ context.Context, _ orchestration.Identity, key string, body json.RawMessage) (orchestration.SourceAPIIntent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.intents[key]
	if value.AdmissionKey != "" && body != nil && string(value.Arguments) != string(body) {
		return value, orchestration.ErrIdempotencyConflict
	}
	if value.AdmissionKey == "" && body != nil {
		value = orchestration.SourceAPIIntent{Arguments: body, AdmissionKey: key, Deadline: time.Now().Add(time.Hour)}
		s.intents[key] = value
	}
	return value, nil
}

func (s *apiRailStore) AdvanceSourceAPI(_ context.Context, _ orchestration.Identity, key, previous string, after time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.intents[key]
	if value.AdmissionKey != previous || !value.Recoverable {
		return orchestration.ErrSourceAPIBudget
	}
	value.AdmissionKey, value.NotBefore = uuid.NewString(), after
	value.HasAttempt, value.Recoverable = false, false
	s.intents[key] = value
	return nil
}

func (s *apiRailStore) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failAdmission {
		// Interrupt before recording the attempt, after admission has been requested.
		return orchestration.AdmissionDecision{}, errors.New("simulated interruption at admission")
	}
	a, err := s.analysisSDKStore.Reserve(ctx, in)
	if in.CapabilityID == "ouf.source.api.prepare" {
		for key, intent := range s.intents {
			if intent.AdmissionKey == in.IdempotencyKey {
				a.Replay = intent.HasAttempt
				if !a.Replay {
					s.attemptKeys[a.AttemptID] = key
				}
				intent.HasAttempt = true
				s.intents[key] = intent
			}
		}
	}
	if in.OperationClass == "READ" && strings.HasPrefix(in.CapabilityID, "ouf.source.api.") {
		b := s.reads[in.SourceAPIReadKey]
		if b != nil && (b.Exhausted || time.Now().Before(b.NotBefore)) {
			return orchestration.AdmissionDecision{}, b
		}
		budget := orchestration.SourceAPIReadBudget{Deadline: time.Now().Add(24 * time.Hour)}
		if b != nil {
			budget = *b
		}
		budget.Attempts++
		s.attemptKeys[a.AttemptID] = in.SourceAPIReadKey
		a.SourceAPIRead = &budget
	}
	return a, err
}

func (s *apiRailStore) Reconcile(_ context.Context, id uuid.UUID, _ orchestration.Cost, outcome orchestration.AttemptOutcome) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := s.attemptKeys[id]
	if outcome.SourceAPIRead != nil {
		b := *outcome.SourceAPIRead
		s.reads[key] = &b
	} else {
		delete(s.reads, key)
	}
	return nil
}

func (s *apiRailStore) SourceAPIDispatchReturned(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key, ok := s.attemptKeys[id]; ok {
		intent := s.intents[key]
		intent.Recoverable = true
		s.intents[key] = intent
	}
	return nil
}

type apiFixture struct {
	mu       sync.Mutex
	t        *testing.T
	receipts map[string]railObject
	lost     map[string]int
	polls    int
	prepares int
	origins  map[string]railObject
	revoked  string
}

func apiArguments(binding, name string) railObject {
	return railObject{"bindingRef": binding, "collection": name, "sourceId": name, "name": "Fixture " + name, "owner": "fixture-owner"}
}

func (f *apiFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var request orchestration.GatewayRequest
	var args railObject
	if r.Header.Get("X-OUF-Delegation") == "" || json.NewDecoder(r.Body).Decode(&request) != nil || json.Unmarshal(request.Arguments, &args) != nil {
		f.t.Error("invalid delegated request")
		w.WriteHeader(400)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	send := func(status int, v any) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	const prefix = "gateway://sources/"
	key, _ := args["commandKey"].(string)
	binding, _ := args["bindingRef"].(string)
	col, _ := args["collection"].(string)
	switch r.URL.Path {
	case "/source.api/bindings":
		if request.CapabilityID != "ouf.source.api.bindings.read" || args["limit"] != float64(4) {
			f.t.Error("wrong bindings envelope", request.CapabilityID, args)
		}
		names := []string{"single", "bound", "catalog", "reject"}
		more := args["after"] == nil
		switch args["after"] {
		case "empty":
			names = nil
		case "last":
			names = []string{"lost"}
		}
		rows := []railObject{}
		for _, name := range names {
			rows = append(rows, railObject{"bindingRef": prefix + name, "title": name, "contract": "ouf.vertical-source.v1", "status": "ACTIVE", "origin": "discard-fixture"})
		}
		page := railObject{"bindings": rows, "hasMore": more, "nextCursor": "last"}
		if args["after"] == "malformed-root" {
			page["bindingRef"] = railObject{"ownerOnly": "discard-fixture"}
		}
		send(200, page)
	case "/source.api/collections":
		if request.CapabilityID != "ouf.source.api.collections.read" || args["limit"] != float64(4) {
			f.t.Error("wrong collections envelope", request.CapabilityID, args)
		}
		name := strings.TrimPrefix(binding, prefix)
		names := []string{name}
		more := false
		if name == "catalog" && args["after"] == nil {
			names, more = []string{"one", "two", "three", "four"}, true
		}
		rows := []railObject{}
		for _, name := range names {
			row := railObject{"collection": name, "title": name, "prepareArguments": apiArguments(binding, name)}
			if name == "bound" {
				row = railObject{"collection": name, "bound": true, "boundSourceId": "visible"}
				rows = append(rows, railObject{"collection": "hidden", "bound": true})
			}
			rows = append(rows, row)
		}
		if name == "temporary" {
			f.polls++
			if f.polls == 1 {
				w.Header().Set("Retry-After", "23")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		if name == "malformed" {
			rows[0]["title"] = railObject{"unexpected": "discard-fixture"}
		}
		send(200, railObject{"bindingRef": binding, "collections": rows, "hasMore": more, "nextCursor": "remaining"})
	case "/source.api/prepare":
		f.prepares++
		id, err := uuid.Parse(key)
		if request.CapabilityID != "ouf.source.api.prepare" || request.IdempotencyKey != key || err != nil || id.Version() != 4 {
			f.t.Error("invalid command dispatch", args)
		}
		readiness := railObject{"status": "READY", "findings": []any{}}
		if col == "reject" && args["extraction"] == nil {
			correct := apiArguments(binding, col)
			correct["extraction"] = railObject{"mode": "CURSOR"}
			readiness = railObject{"status": "REJECTED", "findings": []railObject{{"code": "ONB_API_MODE_NOT_OFFERED", "path": "/extraction/mode"}},
				"rejectionScope": "EXTRACTION", "correctedArguments": correct}
		}
		if col == "revoked" {
			send(403, railObject{"code": "OWNER_AUTHORIZATION_DENIED"})
			return
		}
		if col == "unreadable" {
			send(502, railObject{"code": "ONB_API_SCHEMA_UNREADABLE"})
			return
		}
		if col == "permanent" {
			readiness = railObject{"status": "REJECTED", "rejectionScope": "SOURCE"}
		}
		ref := fixtureUnit("collection:0")
		ref.ProfileID = uuid.NewString()
		f.origins[ref.ProfileID] = railObject{"bindingRef": binding, "collection": col}
		body := railObject{"schema": "ouf.source-api-registration.v1", "bindingRef": binding, "collection": col, "sourceId": col,
			"readiness": readiness, "unitProfileRef": ref, "columnCount": 1}
		if col == "lost" || col == "lost-committed" {
			f.lost[key]++
			if f.lost[key] == 1 {
				if col == "lost-committed" {
					f.receipts[key] = body
				}
				send(502, railObject{"code": "GATEWAY_TIMEOUT"})
				return
			}
		}
		f.receipts[key] = body
		send(200, body)
	case "/source.api/read":
		if request.CapabilityID != "ouf.source.api.read" || args["assetId"] != nil {
			f.t.Error("wrong owner read", args)
		}
		if args["view"] == "UNIT" {
			profile := args["profileId"].(string)
			if profile == f.revoked {
				send(403, railObject{"code": "OWNER_AUTHORIZATION_DENIED"})
				return
			}
			if f.origins[profile] == nil || args["unitRef"] != "collection:0" {
				f.t.Error("wrong pin", args)
			}
			out := railObject{"schema": "ouf.source-unit-profile.v1", "sourceKind": "API", "unitKind": "COLLECTION", "view": "UNIT", "status": "READY",
				"origin": f.origins[profile], "unitRef": "collection:0", "profileId": profile,
				"profileVersion": 2, "schemaHash": structuralHash, "columnCount": 1, "hasMore": false, "offset": 0,
				"columns": []railObject{{"ordinal": 0, "name": "id", "sample": "discard-fixture"}}}
			if args["practiceRef"] != nil {
				out["practiceRef"] = args["practiceRef"]
			}
			send(200, out)
		} else if source, ok := args["sourceId"].(string); ok {
			for _, receipt := range f.receipts {
				if receipt["sourceId"] == source {
					send(200, receipt)
					return
				}
			}
			send(404, railObject{"code": "ONB_API_SOURCE_NOT_FOUND"})
		} else if receipt := f.receipts[key]; receipt != nil {
			send(200, receipt)
		} else {
			send(404, railObject{"code": "ONB_API_COMMAND_NOT_FOUND"})
		}
	case "/managed.file/review-read":
		if args["sourceId"] != "visible" || args["view"] != "LATEST" {
			f.t.Error("wrong bound source", args)
		}
		send(200, railObject{"sourceId": "visible"})
	default:
		f.t.Error("unexpected route", r.URL.Path)
		w.WriteHeader(404)
	}
}

// Exercise the published descriptors through the SDK with a policy bundle
// that declares their scopes but grants none of them to the principal.
func TestSourceAPIActivationAuthorization(t *testing.T) {
	const commandKey = "00000000-0000-4000-8000-000000000001"
	const binding = "gateway://sources/fixture"
	const privateValue = "private-owner-fixture"
	var dispatches atomic.Int32
	upstream := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dispatches.Add(1)
		_ = json.NewEncoder(w).Encode(railObject{"notices": []any{railObject{"sourceId": privateValue}}})
	}))
	httpClient := upstream.Client()
	endpoint := "https:" + strings.TrimPrefix(upstream.URL, "http:")
	prepare := apiArguments(binding, "fixture")
	prepare["commandKey"] = commandKey
	cases := []struct {
		tool, grant, operation string
		args                   railObject
	}{
		{"source.api.bindings.read", "ouf.source.api.bindings.read", "READ", railObject{}},
		{"source.api.collections.read", "ouf.source.api.collections.read", "READ", railObject{"bindingRef": binding}},
		{"source.api.prepare", "ouf.source.api.prepare", "COMMAND", prepare},
		{"source.api.read", "ouf.source.api.read", "READ", railObject{"view": "OPEN"}},
		{"source.api.registration.prepare", "ouf.source.api.registration.prepare", "COMMAND", railObject{"endpoint": endpoint, "commandKey": commandKey}},
		{"source.api.collections.select", "ouf.source.api.collections.select", "COMMAND", railObject{
			"practiceRef": "fixture", "bindingRef": binding, "collections": []string{"fixture"}, "expectedVersion": 1, "commandKey": commandKey,
		}},
		{"source.api.cadence.set", "ouf.source.api.cadence.set", "COMMAND", railObject{
			"practiceRef": "fixture", "collection": "fixture", "sourceId": "fixture", "onboardingVersionId": commandKey,
			"expectedVersion": 1, "pollInterval": "PT1H", "commandKey": commandKey,
		}},
		{"ouf.ingestion.delta.read", "ingestion.operations.read", "READ", railObject{"sourceId": "fixture"}},
		{sourceNoticesTool, "ouf.onboarding.schema-notices.read", "READ", railObject{}},
	}
	now := time.Now().UTC()
	bundle := authorization.PolicyBundle{BundleID: "source-api-activation", Version: 1, PublishedAt: now}
	scopes := []string{"mcp.connect"}
	for _, tc := range cases {
		scopes = append(scopes, tc.grant)
		bundle.Capabilities = append(bundle.Capabilities, authorization.CapabilityDescriptor{
			CapabilityID: tc.grant, Operation: tc.operation, RequiredScope: tc.grant, AllowedActors: []string{"HUMAN"},
		})
		bundle.Grants = append(bundle.Grants, authorization.Grant{
			GrantID: tc.grant, CapabilityID: tc.grant, TenantID: "tenant-a", SubjectID: "another-user",
			ValidFrom: now.Add(-time.Minute), ValidUntil: now.Add(time.Hour),
		})
	}
	cache := authorization.NewCache(statusBundle{authorization.ActivePolicyBundle{
		BundleID: bundle.BundleID, BundleVersion: bundle.Version, ActivatedAt: now, Bundle: bundle,
	}})
	if err := cache.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	gateway, err := httpclient.NewGateway(endpoint, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = httpClient
	store := &apiRailStore{intents: make(map[string]orchestration.SourceAPIIntent)}
	service := &orchestration.Service{RequireDelegation: true, Auth: cache, Admission: store, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), service)
	if err != nil {
		t.Fatal(err)
	}
	human := governedTestSession(t, handler, strings.Join(scopes, " "))
	catalogue, err := human.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	listed := make(map[string]bool)
	for _, tool := range catalogue.Tools {
		listed[tool.Name] = true
	}
	identity := analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}
	serviceActor := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set("X-OUF-Actor-Type", "SERVICE")
			next.ServeHTTP(w, r)
		})
	}
	server := httptest.NewTestServer(t, governedTestHandler(handler, identity, strings.Join(scopes, " "), serviceActor))
	serviceSession := connectRevisionSession(t, server.URL, server.Client())
	expectDenial := func(t *testing.T, session *mcp.ClientSession, tool string, args railObject, reason, grant string) {
		t.Helper()
		result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || !result.IsError {
			t.Fatalf("expected typed denial, got %v %v", result, err)
		}
		wire, err := json.Marshal(result)
		if err != nil || strings.Contains(string(wire), privateValue) || strings.Contains(string(wire), `"notices"`) {
			t.Fatal("authorization denial exposes owner data", err)
		}
		var denial acquisitionDenial
		if err := json.Unmarshal([]byte(result.Content[0].(*mcp.TextContent).Text), &denial); err != nil ||
			denial.Code != orchestration.ErrUnauthorized.Error() || denial.Retryable ||
			denial.AuthorizationPhase != "MCP_PRE_ADMISSION" || denial.ReasonCode != reason || denial.RequiredCapability != grant {
			t.Fatalf("unexpected denial: %+v (%v)", denial, err)
		}
	}
	for _, tc := range cases {
		t.Run(tc.tool, func(t *testing.T) {
			if !listed[tc.tool] {
				t.Fatal("published tool missing from the catalogue of a principal without the grant")
			}
			expectDenial(t, human, tc.tool, tc.args, "NO_APPLICABLE_GRANT", tc.grant)
			expectDenial(t, serviceSession, tc.tool, tc.args, "ACTOR_NOT_ALLOWED", "")
		})
	}
	if dispatches.Load() != 0 || store.calls.Load() != 0 || len(store.intents) != 0 {
		t.Fatal("denied calls accessed the Gateway or changed admission state")
	}
}

func TestSourceAPIRail(t *testing.T) {
	fixture := &apiFixture{t: t, receipts: map[string]railObject{}, lost: map[string]int{}, origins: map[string]railObject{}}
	upstream := httptest.NewTLSServer(fixture)
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	store := &apiRailStore{attemptKeys: map[uuid.UUID]string{}, intents: map[string]orchestration.SourceAPIIntent{}, reads: map[string]*orchestration.SourceAPIReadBudget{}}
	service := &orchestration.Service{Admission: store, Auth: analysisSDKAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), service)
	if err != nil {
		t.Fatal(err)
	}
	session := governedTestSession(t, handler, "ouf.source.api.bindings.read ouf.source.api.collections.read ouf.source.api.prepare ouf.source.api.read ouf.managed-source.onboarding.read")
	contract := nextContract(t)
	run := func(name string, args railObject, failed bool) railObject {
		t.Helper()
		r, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil || r.IsError != failed {
			t.Fatalf("%s %v: %v %v", name, args, r, err)
		}
		wire, _ := json.Marshal(r)
		if strings.Contains(string(wire), "discard-fixture") {
			t.Fatal("unprojected owner data", name)
		}
		return checkNext(t, contract, r)
	}
	follow := func(next railObject, target string, failed bool) railObject {
		t.Helper()
		if next["tool"] != target {
			t.Fatalf("want %s, got %v", target, next)
		}
		return run(target, next["arguments"].(railObject), failed)
	}
	alts := func(next railObject, count int) []any {
		t.Helper()
		a := next["alternatives"].([]any)
		if len(a) != count {
			t.Fatalf("want %d choices, got %v", count, next)
		}
		return a
	}
	const bindings, collections, prepare, read, plan = "source.api.bindings.read", "source.api.collections.read", "source.api.prepare", "source.api.read", "source.analysis.plan"
	t.Run("binding reference is scoped to each row", func(t *testing.T) {
		r, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: bindings, Arguments: railObject{"after": "malformed-root"}})
		if err != nil || r.IsError {
			t.Fatalf("bindings call: %v %v", r, err)
		}
		for channel, body := range map[string]railObject{
			"structuredContent": ownerObject(r),
			"text":              ownerObject(&mcp.CallToolResult{Content: r.Content}),
		} {
			if _, exists := body["bindingRef"]; exists {
				t.Errorf("%s exposes an out-of-contract root bindingRef", channel)
			}
			rows, _ := body["bindings"].([]any)
			if len(rows) != 4 || rows[0].(railObject)["bindingRef"] != "gateway://sources/single" {
				t.Errorf("%s lost the binding rows: %v", channel, rows)
			}
		}
	})
	empty := run(bindings, railObject{"after": "empty"}, false)
	if empty["reasonCode"] != "SOURCE_API_NO_BINDING" || empty["actor"] != "OPERATOR" {
		t.Fatal(empty)
	}
	alts(empty, 0)
	choices := alts(run(bindings, railObject{}, false), 5)
	ready := follow(follow(choices[0].(railObject), collections, false), prepare, false)
	follow(ready, plan, false)
	follow(run(read, railObject{"sourceId": "single"}, false), plan, false)
	bound := follow(choices[1].(railObject), collections, false)
	if bound["reasonCode"] != "SOURCE_API_ALL_BOUND" {
		t.Fatal(bound)
	}
	follow(alts(bound, 1)[0].(railObject), "source.onboarding.read", false)
	catalog := alts(follow(choices[2].(railObject), collections, false), 5)
	for _, choice := range catalog[:4] {
		follow(follow(choice.(railObject), prepare, false), plan, false)
	}
	follow(follow(follow(catalog[4].(railObject), collections, false), prepare, false), plan, false)
	first := follow(choices[3].(railObject), collections, false)
	rejected := follow(first, prepare, false)
	correct := alts(rejected, 1)[0].(railObject)
	a, b := first["arguments"].(railObject), correct["arguments"].(railObject)
	if a["commandKey"] == b["commandKey"] || b["extraction"].(railObject)["mode"] != "CURSOR" {
		t.Fatal("incorrect extraction retry", correct)
	}
	again := follow(choices[3].(railObject), collections, false)
	if !reflect.DeepEqual(first["arguments"], again["arguments"]) {
		t.Fatal("catalogue reprojection changed the command key")
	}
	for _, receipt := range []railObject{{"commandKey": a["commandKey"]}, {"sourceId": a["sourceId"]}} {
		repeated := alts(run(read, receipt, false), 1)[0].(railObject)
		if !reflect.DeepEqual(b, repeated["arguments"]) {
			t.Fatal("receipt reprojection changed the correction")
		}
	}
	follow(follow(correct, prepare, false), plan, false)
	b["name"] = "changed"
	if conflict := run(prepare, b, true); conflict["reasonCode"] != "ONB_COMMAND_KEY_CONFLICT" || conflict["action"] != "BLOCKED" {
		t.Fatal("conflicting command permitted", conflict)
	}
	last := follow(choices[4].(railObject), bindings, false)
	lost := follow(last, collections, false)
	lookup := follow(lost, prepare, true)
	retry := follow(lookup, read, true)
	if !reflect.DeepEqual(lost["arguments"], retry["arguments"]) {
		t.Fatal("reconciliation changed command", retry)
	}
	follow(follow(retry, prepare, false), plan, false)
	for _, name := range []string{"lost-committed", "permanent", "temporary"} {
		args := railObject{"bindingRef": "gateway://sources/" + name}
		next := run(collections, args, name == "temporary")
		if name == "temporary" {
			wait, _ := next["arguments"].(railObject)
			if next["action"] != "POLL" || next["tool"] != "ouf.wait" || wait["waitRef"] == nil ||
				next["pollAfterSeconds"].(float64) < 23 || next["deadline"] == nil {
				t.Fatal(next)
			}
			// A repeated direct call still hits the durable budget while the
			// signed wait is pending. Advance the fixture past Retry-After.
			early := run(collections, args, true)
			smaller := run(collections, railObject{"bindingRef": args["bindingRef"], "limit": 1}, true)
			polls, _, _ := fixture.counts()
			if smaller["action"] != "POLL" || early["action"] != "POLL" || polls != 1 {
				t.Fatal("poll reached Gateway during Retry-After", early, polls)
			}
			store.mu.Lock()
			for _, budget := range store.reads {
				budget.NotBefore = time.Now().Add(-time.Second)
			}
			store.mu.Unlock()
			next = run(collections, args, false)
		}
		prepared := follow(next, prepare, name == "lost-committed")
		switch name {
		case "lost-committed":
			follow(follow(prepared, read, false), plan, false)
		case "permanent":
			if prepared["actor"] != "OPERATOR" {
				t.Fatal(prepared)
			}
		default:
			follow(prepared, plan, false)
		}
	}
	revoked := follow(run(collections, railObject{"bindingRef": "gateway://sources/revoked"}, false), prepare, true)
	if revoked["action"] != "BLOCKED" || revoked["reasonCode"] != "OWNER_AUTHORIZATION_DENIED" {
		t.Fatal("revocation permitted a retry", revoked)
	}
	failed := follow(run(collections, railObject{"bindingRef": "gateway://sources/unreadable"}, false), prepare, true)
	if failed["actor"] != "OPERATOR" || failed["reasonCode"] != "ONB_API_SCHEMA_UNREADABLE" {
		t.Fatal(failed)
	}
	badRow := run(collections, railObject{"bindingRef": "gateway://sources/malformed"}, true)
	if badRow["reasonCode"] != "OWNER_RESULT_INVALID" {
		t.Fatal("malformed owner row projected", badRow)
	}
	interrupted := apiArguments("gateway://sources/interrupted", "interrupted")
	interrupted["commandKey"] = uuid.NewString()
	store.mu.Lock()
	store.failAdmission = true
	store.mu.Unlock()
	run(prepare, interrupted, true)
	store.mu.Lock()
	store.failAdmission = false
	store.mu.Unlock()
	resume := run(read, railObject{"commandKey": interrupted["commandKey"]}, true)
	if !reflect.DeepEqual(interrupted, resume["arguments"]) {
		t.Fatal("lost original intent across admission interruption", resume)
	}
	follow(resume, prepare, false)
	for _, field := range strings.Fields("url origin endpoint credential token password headers") {
		bad := apiArguments("gateway://sources/schema", "schema")
		bad["commandKey"], bad["extraction"] = uuid.NewString(), railObject{field: "forbidden"}
		next := run(prepare, bad, true)
		if credentialField(field) {
			if next["reasonCode"] != sourceAPIPlaintext || next["actor"] != "HUMAN_THS" {
				t.Fatalf("credential field %s: %v", field, next)
			}
			continue
		}
		if next["reasonCode"] != "INVALID_TOOL_ARGUMENTS" {
			t.Fatalf("accepted %s: %v", field, next)
		}
		follow(next, bindings, false)
	}
}

func (f *apiFixture) counts() (int, int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.polls, f.prepares, len(f.origins)
}

func (f *apiFixture) revoke(profile string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revoked = profile
}

type apiOnlyAuth struct{}

func (apiOnlyAuth) Authorize(_ context.Context, req orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{Allowed: req.CapabilityID == "ouf.source.api.read", DecisionRef: "fixture"}, nil
}

func TestSourceAPIPracticeStartsGovernedBatch(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	const read, plan, granted = "source.api.read", "source.analysis.plan", "ouf.source.api.read"
	for i, c := range snapshot.Capabilities {
		if c.ToolName == read {
			snapshot.Capabilities[i].PublicationState = "ACTIVE"
		}
	}
	profile := uuid.NewString()
	fixture := &apiFixture{t: t, origins: map[string]railObject{profile: {"bindingRef": "gateway://sources/fixture", "collection": "fixture"}}}
	upstream := httptest.NewTLSServer(fixture)
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	store := &batchSDKStore{}
	service := &orchestration.Service{Admission: store, Auth: mandateTestAuth{apiOnlyAuth{}}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	handler, err := handlerWithManifest(slog.Default(), service, nil, false, "", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}
	server := httptest.NewTestServer(t, governedTestHandler(handler, scope, granted, mandateTestIngress(t, &mandateTestIssuer{}, scope, granted)))
	session := connectRevisionSession(t, server.URL, server.Client())
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: read, Arguments: railObject{
		"view": "UNIT", "practiceRef": "practice-a", "profileId": profile, "unitRef": "collection:0",
	}})
	if err != nil || result.IsError {
		t.Fatalf("read: %v %v", result, err)
	}
	next := checkNext(t, nextContract(t), result)
	args, _ := next["arguments"].(railObject)
	if next["tool"] != plan || next["reasonCode"] != "PLAN_COLUMN_DISCOVERY" || args["mode"] != analysis.BatchMode || len(args) != 3 {
		t.Fatal("expected a batch continuation without caller-authored work", next)
	}
	result, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: plan, Arguments: args})
	if err != nil || result.IsError {
		t.Fatalf("plan: %v %v", result, err)
	}
	if body := ownerObject(result); body["mode"] != analysis.BatchMode || body["phase"] != "RUNNING" {
		t.Fatal("expected a governed batch", body)
	}
	store.mu.Lock()
	start := store.start
	store.mu.Unlock()
	if start.Mandate.State != "ACTIVE" || start.Profile.ProfileID != profile ||
		start.Profile.UnitRef != "collection:0" || start.Profile.AssetID != "" || store.plans != 0 {
		t.Fatal("collection did not start a batch pinned to the owner profile", start)
	}
}

// Pause the first worker on each side of its committed dispatch transition.
type observedSourceDispatch struct {
	*postgres.Store
	observe func(string)
}

func (s observedSourceDispatch) Dispatch(ctx context.Context, id uuid.UUID, backend string, lease time.Duration, version int64) error {
	s.observe("ADMITTED")
	if err := s.Store.Dispatch(ctx, id, backend, lease, version); err != nil {
		return err
	}
	s.observe("RUNNING")
	return nil
}

func TestSourceAPICollectionPlanPostgres(t *testing.T) { // MCP-61K-05
	dsn := os.Getenv("MCP_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MCP_TEST_DATABASE_URL required")
	}
	ctx := context.Background()
	db, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := postgres.Migrate(ctx, db.Pool()); err != nil {
		t.Fatal(err)
	}
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sum, _ := m.Checksum()
	payload, _ := m.CanonicalPayload()
	if err := db.EnsureManifest(ctx, sum, m.Version, "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	ref := fixtureUnit("collection:0")
	ref.ProfileID = uuid.NewString()
	fixture := &apiFixture{t: t, receipts: map[string]railObject{}, origins: map[string]railObject{ref.ProfileID: {"bindingRef": "gateway://sources/fixture", "collection": "one"}}}
	upstream := httptest.NewTLSServer(fixture)
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	service := &orchestration.Service{Admission: db, Auth: apiOnlyAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	c := analysis.Coordinator{Store: db, Manifest: m, Service: service}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: uuid.NewString(), TenantID: uuid.NewString(), ActorType: "HUMAN", Delegation: "fixture"}
	work := []analysis.Work{{Tool: "semantic.search", Columns: []int{0}, Arguments: json.RawMessage(`{"q":"id"}`)}}
	v, err := c.PlanUnit(ctx, i, ref, 0, work)
	if err != nil || v.Profile.AssetID != "" || v.Profile.UnitRef != ref.UnitRef || v.Profile.SchemaHash != ref.SchemaHash {
		t.Fatal("collection plan", v, err)
	}
	t.Run("predecessor cannot read a collection plan", func(t *testing.T) {
		previous := manifest.AnalysisPredecessor(sum)
		if previous == "" {
			t.Fatal("missing predecessor for the active API manifest")
		}
		saved, err := db.ReadAnalysis(ctx, analysis.IdentityScope(i), v.ID, previous, 0, 1)
		if !errors.Is(err, analysis.ErrScope) {
			t.Fatal("predecessor accepted a collection plan", saved, err)
		}
	})
	other, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	t.Run("one dispatch across two workers", func(t *testing.T) {
		first, second := *service, *service
		first.Auth, second.Auth = analysisSDKAuth{}, analysisSDKAuth{}
		second.Admission = other
		identity := requestIdentity{Identity: i}
		identity.TenantID = uuid.NewString()
		prepare, _ := analysis.Find(m, "source.api.prepare")
		read, _ := analysis.Find(m, "source.api.read")
		key := uuid.NewString()
		args := apiArguments("gateway://sources/once", "once")
		args["commandKey"] = key
		_, callsBefore, profilesBefore := fixture.counts()
		first.Admission = observedSourceDispatch{db, func(state string) {
			intent, err := other.SourceAPIIntent(ctx, identity.Identity, key, nil)
			var saved railObject
			if err != nil || json.Unmarshal(intent.Arguments, &saved) != nil || !reflect.DeepEqual(args, saved) || !intent.HasAttempt {
				t.Fatal("admission lost its command", state, err)
			}
			lookup := callSourceAPI(ctx, read, sum, identity, railObject{"commandKey": key}, &second)
			if ownerObject(lookup)["code"] != "SOURCE_API_RECOVERY_PAUSED" {
				t.Fatal("negative lookup advanced while worker active", state, ownerObject(lookup))
			}
			duplicate := callSourceAPI(ctx, prepare, sum, identity, args, &second)
			if ownerObject(duplicate)["code"] != "SOURCE_API_RECEIPT_REQUIRED" {
				t.Fatal("duplicate admission", state, ownerObject(duplicate))
			}
		}}
		res := callSourceAPI(ctx, prepare, sum, identity, args, &first)
		if res.IsError {
			t.Fatal(ownerObject(res))
		}
		var reservations int
		err := other.Pool().QueryRow(ctx, `select count(*) from ouf_mcp.budget_reservation
			join ouf_mcp.tool_attempt using(attempt_id) where tenant_id=$1 and capability_id='ouf.source.api.prepare'`, identity.TenantID).Scan(&reservations)
		_, calls, profiles := fixture.counts()
		if err != nil || reservations != 1 || calls-callsBefore != 1 || profiles-profilesBefore != 1 {
			t.Fatal("unexpected reservations, dispatches or owner snapshots", reservations, calls-callsBefore, profiles-profilesBefore, err)
		}
	})
	c.Store, service.Admission = other, other
	recovered, err := c.Read(ctx, i, v.ID, 0, 1)
	if err != nil || recovered.Profile != v.Profile || recovered.Revision != v.Revision {
		t.Fatal("lost plan or required file authorization", recovered, err)
	}
	ref.Version++
	if _, err := c.PlanUnit(ctx, i, ref, 0, work); analysis.SafeError(err) != "ONB_UNIT_PROFILE_CHANGED" {
		t.Fatal("accepted stale profile version", err)
	}
	fixture.revoke(ref.ProfileID)
	_, err = c.Read(ctx, i, v.ID, 0, 1)
	var denial *analysis.OwnerDenial
	if !errors.As(err, &denial) || denial.CapabilityID != "ouf.source.api.read" {
		t.Fatal("revoked collection remained visible", err)
	}
}

func TestSourceAPIRejectsMalformedNestedFields(t *testing.T) {
	const profile = "22222222-2222-4222-8222-222222222222"
	origin := railObject{"bindingRef": "gateway://sources/example", "collection": "one"}
	unit := railObject{"profileId": profile, "unitRef": "collection:0", "origin": origin, "columns": []any{railObject{"ordinal": 0, "name": "id"}}, "hasMore": false}
	registration := railObject{"schema": "ouf.source-api-registration.v1", "sourceId": "one", "bindingRef": origin["bindingRef"], "collection": "one",
		"unitProfileRef": railObject{"profileId": profile, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": structuralHash},
		"readiness":      railObject{"status": "READY"}}
	hidden := railObject{"private": "discard-fixture"}
	for _, tc := range []struct {
		unit  bool
		field string
		value any
	}{
		{true, "columns", []any{railObject{"ordinal": 0, "name": "id", "role": hidden}}},
		{true, "keys", railObject{"declared": []any{[]any{hidden}}}},
		{true, "keys", railObject{"candidates": []any{hidden}}},
		{true, "geometry", railObject{"sourceCrs": hidden}},
		{true, "readParameters", railObject{"api": railObject{"deltaMode": hidden}}},
		{false, "readiness", railObject{"status": "READY", "findings": []any{railObject{"code": "INVALID", "path": hidden}}}},
		{false, "readiness", railObject{"status": "REJECTED", "correctedArguments": hidden}},
		{false, "extraction", railObject{"pageSize": hidden}},
	} {
		owner := registration
		if tc.unit {
			owner = unit
		}
		if !validSourceAPIOutput("source.api.read", tc.unit, owner) {
			t.Fatal("invalid baseline", tc.field)
		}
		old, exists := owner[tc.field]
		owner[tc.field] = tc.value
		if validSourceAPIOutput("source.api.read", tc.unit, owner) {
			t.Fatal("accepted malformed field", tc.field)
		}
		if exists {
			owner[tc.field] = old
		} else {
			delete(owner, tc.field)
		}
	}
}

type collectionEvidenceStore struct {
	analysisSDKStore
	view analysis.View
}

func (s *collectionEvidenceStore) AnalysisProfile(context.Context, analysis.Scope, string, string) (analysis.Profile, error) {
	return s.view.Profile, nil
}

func (s *collectionEvidenceStore) ReadAnalysis(context.Context, analysis.Scope, string, string, int, int) (analysis.View, error) {
	return s.view, nil
}

func TestCollectionEvidenceRequiresCurrentOwnerVisibility(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for n, cap := range m.Capabilities {
		if cap.ToolName == "source.api.read" {
			m.Capabilities[n].PublicationState = "ACTIVE"
		}
	}
	ref := fixtureUnit("collection:0")
	p := analysis.Profile{ProfileID: ref.ProfileID, UnitRef: ref.UnitRef, Version: ref.Version, SchemaHash: ref.SchemaHash, ColumnCount: 1}
	fixture := &apiFixture{t: t, origins: map[string]railObject{ref.ProfileID: {"bindingRef": "gateway://sources/example", "collection": "one"}}}
	upstream := httptest.NewTLSServer(fixture)
	defer upstream.Close()
	gateway, err := httpclient.NewGateway(upstream.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	gateway.Client = upstream.Client()
	store := &collectionEvidenceStore{view: analysis.View{Profile: p}}
	c := analysis.Coordinator{Store: store, Manifest: m, Service: &orchestration.Service{Admission: store, Auth: apiOnlyAuth{}, Gateway: gateway, FingerprintKey: make([]byte, 32)}}
	i := orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: "tenant", ActorType: "HUMAN", Delegation: "fixture"}
	id := analysis.AnalysisID(analysis.IdentityScope(i), p)
	if _, _, err := c.SummaryAccess(context.Background(), i, id); err != nil {
		t.Fatal(err)
	}
	fixture.revoke(ref.ProfileID)
	ctx := context.Background()
	v, readErr := c.Read(ctx, i, id, 0, 1)
	_, _, summaryErr := c.SummaryAccess(ctx, i, id)
	_, stepErr := c.Step(ctx, i, id, strings.Repeat("a", 64))
	if v.Profile.ProfileID != "" {
		t.Fatal("returned revoked evidence")
	}
	for _, err := range []error{readErr, summaryErr, stepErr} {
		var denial *analysis.OwnerDenial
		if !errors.As(err, &denial) {
			t.Fatal("missing owner visibility check", err)
		}
	}
}
