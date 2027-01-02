package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type batchSDKStore struct {
	analysisSDKStore
	mu     sync.Mutex
	scope  analysis.Scope
	start  analysis.BatchStart
	key    string
	digest string
	legacy analysis.View
}

func (s *batchSDKStore) ReadAnalysis(_ context.Context, _ analysis.Scope, id, _ string, _, _ int) (analysis.View, error) {
	if id == s.legacy.ID {
		return s.legacy, nil
	}
	return analysis.View{}, analysis.ErrScope
}

func (s *batchSDKStore) ReadBatchStart(_ context.Context, scope analysis.Scope, id, _ string) (analysis.BatchStart, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope != s.scope || id != s.start.ID {
		return analysis.BatchStart{}, analysis.ErrScope
	}
	return s.start, nil
}

func (s *batchSDKStore) LookupBatchStartCommand(_ context.Context, scope analysis.Scope, _, key, digest string) (analysis.BatchStart, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope != s.scope || key != s.key {
		return analysis.BatchStart{}, false, nil
	}
	if digest != s.digest {
		return analysis.BatchStart{}, true, analysis.ErrKeyReuse
	}
	return s.start, true, nil
}

func (s *batchSDKStore) SaveBatchStart(_ context.Context, scope analysis.Scope, _, key, digest string, start analysis.BatchStart) (analysis.BatchStart, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start.Seeded = !start.ReaderOpening
	start.CreatedAt = time.Now()
	s.scope, s.key, s.digest, s.start = scope, key, digest, start
	return start, nil
}

func (s *batchSDKStore) SaveBatchMandateStart(ctx context.Context, scope analysis.Scope, sum, key, digest string, start analysis.BatchStart, pending analysis.BatchMandate) (analysis.BatchStart, error) {
	start.Mandate = pending
	return s.SaveBatchStart(ctx, scope, sum, key, digest, start)
}

func (s *batchSDKStore) CommitBatchMandate(_ context.Context, _ string, _ analysis.BatchMandate, view analysis.BatchMandateView, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.start.Mandate.Ref, s.start.Mandate.Binding = view.Ref, view.MandateBinding
	s.start.Mandate.State = view.State
	return nil
}

func (*batchSDKStore) ReserveBatchMandateReceipt(context.Context, analysis.BatchMandateControl) error {
	return analysis.ErrFenced
}

func (*batchSDKStore) FinishBatchMandateControl(context.Context, analysis.BatchMandateControl, orchestration.Decision) error {
	return nil
}

func (*batchSDKStore) ClaimPendingMandate(context.Context, analysis.BatchStart, time.Time, string) (analysis.BatchMandateControl, error) {
	return analysis.BatchMandateControl{}, analysis.ErrFenced
}

func (*batchSDKStore) BatchPreviewProgress(context.Context, analysis.Scope, string, string, string) (analysis.Profile, int, error) {
	return analysis.Profile{}, 0, nil
}

func (*batchSDKStore) SaveBatchPreviewPage(context.Context, analysis.Scope, string, string, string, analysis.Profile, int, []analysis.BatchPreviewColumn) error {
	return nil
}

func (s *batchSDKStore) ReadBatch(ctx context.Context, scope analysis.Scope, id, checksum string, _ func(analysis.BatchOffer) ([]analysis.BatchOfferItem, error)) (analysis.BatchRead, error) {
	start, err := s.ReadBatchStart(ctx, scope, id, checksum)
	count := start.Profile.ColumnCount
	return analysis.BatchRead{BatchStart: start, Phase: "RUNNING", Reason: nextstep.AnalysisRunning, Counts: analysis.Counts{Total: count, Pending: count}}, err
}

func (*batchSDKStore) ReadBatchColumn(context.Context, analysis.Scope, string, string, string, int, int) (analysis.BatchOffer, analysis.BatchOfferItem, error) {
	return analysis.BatchOffer{}, analysis.BatchOfferItem{}, analysis.ErrScope
}

func TestBatchPreviewStartAndLegacyWire(t *testing.T) {
	const asset = "11111111-1111-4111-8111-111111111111"
	const profile = "22222222-2222-4222-8222-222222222222"
	const granted = "ouf.managed-source.preview"
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "user-a", Tenant: "tenant-a"}
	owner := analysisSDKProfile(asset, profile)
	pin := owner.Pin
	legacyID := analysis.AnalysisID(scope, pin)
	store := &batchSDKStore{legacy: analysis.View{ID: legacyID, Profile: pin, Budget: analysis.Budget{PlannedCalls: 1}, Tasks: []analysis.Task{}}}
	service := &orchestration.Service{RequireDelegation: true, Auth: mandateTestAuth{analysisSDKAuth{}}, Admission: store,
		FingerprintKey: make([]byte, 32), Gateway: &analysisSDKGateway{preview: owner}}
	session := revisionSessionForScope(t, service, scope, granted, mandateTestIngress(t, &mandateTestIssuer{}, scope, granted))
	contract := nextContract(t)
	call := func(session *mcp.ClientSession, tool string, args nextstep.Object) *mcp.CallToolResult {
		t.Helper()
		result, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	preview := call(session, "source.file.preview", nextstep.Object{"mode": analysis.BatchMode, "assetId": asset, "profileId": profile})
	body := assertBatchWire(t, contract, preview)
	next := body["next"].(nextstep.Object)
	args := next["arguments"].(nextstep.Object)
	if preview.IsError || body["columnCount"] != json.Number("1024") || body["columns"] != nil ||
		next["action"] != "CALL_TOOL" || next["reasonCode"] != "PLAN_COLUMN_DISCOVERY" || next["tool"] != "source.analysis.plan" ||
		next["alternatives"] != nil || len(args) != 5 || args["mode"] != analysis.BatchMode || args["schemaHash"] != strings.TrimPrefix(pin.SchemaHash, "sha256:") {
		t.Fatal("batch preview did not emit a single verified start", body)
	}
	plan := call(session, "source.analysis.plan", args)
	body = assertBatchWire(t, contract, plan)
	id := analysis.BatchAnalysisID(scope, pin, mandateTestEpoch)
	if plan.IsError || body["revisionScope"] != "ANALYSIS" || id == legacyID || body["analysisId"] != id || body["phase"] != "RUNNING" || body["mode"] != analysis.BatchMode {
		t.Fatal("batch start was not retained independently", body)
	}
	planWire, _ := json.Marshal(plan)
	replayWire, _ := json.Marshal(call(session, "source.analysis.plan", args))
	if !bytes.Equal(planWire, replayWire) {
		t.Fatal("same-key batch start changed its result")
	}
	status, _ := json.Marshal(call(revisionSessionForScope(t, service, scope, granted), "source.analysis.read", nextstep.Object{"analysisId": id}))
	if !bytes.Equal(status, planWire) {
		t.Fatal("failed to resume the batch shape with analysisId only")
	}
	wait := call(session, "source.analysis.read", nextstep.Object{"analysisId": id, "view": "BATCH"})
	if body := assertBatchWire(t, contract, wait); wait.IsError || body["phase"] != "RUNNING" || body["analysisId"] != id {
		t.Fatal(body)
	}
	summary := call(session, "source.analysis.read", nextstep.Object{"analysisId": id, "view": "SUMMARY"})
	if body := assertBatchWire(t, contract, summary); !summary.IsError || body["code"] != nextstep.BatchUnavailable || body["analysisId"] != id {
		t.Fatal(body)
	}
	decision := nextstep.Object{"analysisId": id, "batchId": profile, "commandKey": asset, "expectedRevision": 0,
		"decisions": []any{nextstep.Object{"ordinal": 0, "action": "EXCLUDE", "reason": "Fuori dal mapping"}}}
	reply := call(session, "source.analysis.decide", decision)
	if body := assertBatchWire(t, contract, reply); !reply.IsError || body["code"] != nextstep.BatchUnavailable {
		t.Fatal(body)
	}
	decision["decisions"] = append(decision["decisions"].([]any), nextstep.Object{"ordinal": 0, "action": "REFORMULATE", "intent": "via"})
	reply = call(session, "source.analysis.decide", decision)
	if body := assertBatchWire(t, contract, reply); !reply.IsError || body["code"] != "INVALID_TOOL_ARGUMENTS" {
		t.Fatal("duplicate ordinal was accepted", body)
	}
	predecessor := predecessorLegacyAnalysisSession(t, service, scope)
	for _, compared := range []*mcp.ClientSession{session, predecessor} {
		if init := compared.InitializeResult(); init == nil || init.ProtocolVersion != "2026-07-28" {
			t.Fatalf("unexpected MCP negotiation: %#v", init)
		}
	}
	read := nextstep.Object{"analysisId": legacyID}
	legacyWire := func(compared *mcp.ClientSession) []byte {
		t.Helper()
		result := call(compared, "source.analysis.read", read)
		wire, err := json.Marshal(result)
		if err != nil || result.IsError {
			t.Fatalf("legacy read failed: %s (%v)", wire, err)
		}
		return wire
	}
	got, want := legacyWire(session), legacyWire(predecessor)
	if !bytes.Equal(got, want) {
		t.Fatalf("legacy wire changed\ngot  %s\nwant %s", got, want)
	}
}

// Reproduce the successful (analysisId) path of origin/main at 753d99f:
// profile_analysis.go reads and marshals the owner view; workflow.go decorates,
// validates next and returns *mcp.CallToolResult directly. The read and its
// legacy projection use the same implementations and policy for this fixture.
// A separate SDK server applies the predecessor's completion and metadata framing.
func predecessorLegacyAnalysisSession(t *testing.T, service *orchestration.Service, scope analysis.Scope) *mcp.ClientSession {
	t.Helper()
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	workflow, err := newWorkflowServer(nil, snapshot, service.FingerprintKey)
	if err != nil {
		t.Fatal(err)
	}
	const tool = "source.analysis.read"
	capability, ok := analysis.Find(snapshot, tool)
	if !ok {
		t.Fatal("missing analysis read capability")
	}
	registered := registeredTool{capability: capability, limit: 1 << 20}
	coordinator := analysis.Coordinator{Service: service, Store: service.Admission.(analysis.Store), Manifest: snapshot}
	identity := requestIdentity{Identity: orchestration.Identity{
		ServicePrincipalID: scope.Service, PrincipalID: scope.Principal, TenantID: scope.Tenant, ActorType: "HUMAN", Delegation: "human-proof",
	}}
	sdk := mcp.NewServer(&mcp.Implementation{Name: "ouf-mcp-server", Version: "0.1.0"}, nil)
	sdk.AddTool(&mcp.Tool{Name: tool, InputSchema: capability.InputSchema}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		ctx = context.WithValue(ctx, identityKey{}, identity)
		var args nextstep.Object
		if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
			return nil, err
		}
		id, _ := args["analysisId"].(string)
		view, err := coordinator.Read(ctx, identity.Identity, id, 0, 128)
		if err != nil {
			return nil, err
		}
		body, err := json.Marshal(view)
		if err != nil {
			return nil, err
		}
		result := workflow.decorate(ctx, registered, args, ownerContent(body, ""))
		return workflow.validateNext(tool, result), nil
	})
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	server, err := sdk.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	client := mcp.NewClient(&mcp.Implementation{Name: "source-revision", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func assertBatchWire(t *testing.T, contract *jsonschema.Resolved, result *mcp.CallToolResult) nextstep.Object {
	t.Helper()
	wire, err := json.Marshal(result)
	if err != nil || len(wire) > analysis.BatchMaxResultBytes || result.Meta[batchResultMeta] != nil || len(result.Content) != 1 {
		t.Fatalf("invalid batch wire size=%d error=%v", len(wire), err)
	}
	var envelope struct {
		StructuredContent struct{ Next nextstep.Object } `json:"structuredContent"`
	}
	if err := json.Unmarshal(wire, &envelope); err != nil {
		t.Fatal("invalid batch JSON", err)
	}
	if err := contract.Validate(envelope.StructuredContent.Next); err != nil {
		t.Fatal("invalid next", err)
	}
	if text, ok := result.Content[0].(*mcp.TextContent); !ok || !result.IsError && text.Text != batchResultText {
		t.Fatal("batch result contained an unfixed text projection")
	}
	return ownerObject(result)
}

func TestBatchTextDetailChatProjection(t *testing.T) {
	enableCodelist255(t)
	text := strings.Repeat("<>&è🌍", 1000)
	const candidateID = "33333333-3333-4333-8333-333333333333"
	for kind, field := range map[int]string{
		batchNameDetail: "name", batchIntentDetail: "intent", batchLabelDetail: "label", batchTermDetail: "term",
		batchPageLabelDetail: "label", batchPageTermDetail: "term",
	} {
		candidate := analysis.BatchCandidate{ID: candidateID, Label: text, Term: "urn:fixture"}
		if field == "term" {
			candidate.Term = text
		}
		item := analysis.BatchItem{Name: text, Intent: text, Candidates: []analysis.BatchCandidate{candidate}}
		pos := batchColumnPosition{kind: kind}
		var got strings.Builder
		offset := 0
		for more := true; more; {
			body := nextstep.Object{"view": "CANDIDATES", "mode": analysis.BatchMode}
			_, err := batchDetailPage(body, item, analysis.BatchItem{}, pos, func(p batchColumnPosition, again bool) nextstep.Object {
				pos, more = p, again
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			result := localBatchResult(body, nil)
			projectCachedChat(result)
			page := ownerObject(result)
			// The observation and the final structured reply are both projected.
			projectChatPage(page, false)
			projectChatPage(page, false)
			wire, err := json.Marshal(page)
			var reply struct{ Detail batchTextDetail }
			if err != nil || json.Unmarshal(wire, &reply) != nil || reply.Detail.Field != field ||
				reply.Detail.Offset != offset || reply.Detail.Text == "" ||
				(kind >= batchLabelDetail && reply.Detail.CandidateID != candidateID) {
				t.Fatalf("invalid %s fragment at %d", field, offset)
			}
			offset += len([]rune(reply.Detail.Text))
			got.WriteString(reply.Detail.Text)
			if offset > len([]rune(text)) {
				t.Fatal("repeated fragment", field)
			}
			// Decoded JSON cannot attest to the origin of a fragment.
			var cached nextstep.Object
			if json.Unmarshal(wire, &cached) != nil {
				t.Fatal("invalid wire")
			}
			chatProjection(cached)
			if cached["detail"] != nil {
				t.Fatal("untrusted detail survived")
			}
		}
		if got.String() != text {
			t.Fatal("changed text", field)
		}
	}
}

func TestPackBatchOfferWithoutVocabularyDropsHistoricalExamples(t *testing.T) {
	s := &workflowServer{key: make([]byte, 32)}
	engine := nextstep.Engine{}
	scope := analysis.Scope{Service: "test", Principal: "user", Tenant: "tenant"}
	expires := time.Now().Add(time.Minute).Unix()
	first := json.RawMessage(`"via Roma 1"`)
	second, err := json.Marshal(strings.Repeat("<", 256))
	if err != nil {
		t.Fatal(err)
	}
	label := strings.Repeat("x", 5800)
	full := analysis.BatchOffer{
		ID: "11111111-1111-4111-8111-111111111111", AnalysisID: strings.Repeat("a", 64),
		Items: []analysis.BatchOfferItem{{Item: analysis.BatchItem{
			Name: "Address", Intent: "address", Attempt: 1, RemainingAttempts: 7,
			RequestID: "22222222-2222-4222-8222-222222222222", CandidateCount: 1,
			BatchColumnMetadata: analysis.BatchColumnMetadata{
				DataType: "string",
				Examples: []json.RawMessage{first, second},
			},
			Candidates: []analysis.BatchCandidate{{
				ID: "33333333-3333-4333-8333-333333333333", Label: label, Term: "urn:example:address", Score: 0.9,
			}},
			Allowed: []string{"ADOPT", "REFORMULATE", "EXCLUDE", "PROPOSE"},
		}}},
	}
	wireSize := func(offer analysis.BatchOffer) int {
		t.Helper()
		body, next := s.batchOfferBody(engine, scope, offer, expires)
		body["next"] = next
		wire, err := json.Marshal(nextstep.Object{
			"_meta":             mcp.Meta{mcp.MetaKeyServerInfo: &mcp.Implementation{Name: "ouf-mcp-server", Version: "0.1.0"}},
			"content":           []mcp.Content{&mcp.TextContent{Text: batchResultText}},
			"structuredContent": body,
			"resultType":        "complete",
		})
		if err != nil {
			t.Fatal(err)
		}
		return len(wire)
	}
	if size := wireSize(full); size > analysis.BatchMaxResultBytes {
		t.Fatalf("historical samples consumed the wire budget: %d bytes", size)
	}
	packed, err := s.packBatchOffer(engine, scope, full, expires)
	if err != nil || len(packed) != 1 {
		t.Fatalf("pack batch offer: items=%d err=%v", len(packed), err)
	}
	item := packed[0].Item
	if len(item.Examples) != 0 || item.Candidates[0].Label != label {
		t.Fatalf("unexpected packed examples or candidate label: examples=%d labelBytes=%d", len(item.Examples), len(item.Candidates[0].Label))
	}
	if pos, more := batchColumnStart(item); more && pos.kind == batchExampleDetail {
		t.Fatalf("continuation points to an example: %+v", pos)
	}
	full.Items = packed
	if size := wireSize(full); size > analysis.BatchMaxResultBytes {
		t.Fatalf("packed result exceeds the batch budget: %d bytes", size)
	}
}

func TestBatchOfferHistoricalCursorDoesNotChangeProjection(t *testing.T) {
	server := &workflowServer{key: make([]byte, 32)}
	scope := analysis.Scope{Service: "s", Principal: "p", Tenant: "t"}
	expires := time.Now().Add(time.Hour).Unix()
	engine := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string {
		return "11111111-1111-4111-8111-111111111111"
	}}
	long, _ := json.Marshal(strings.Repeat("&", 40))
	offer := analysis.BatchOffer{AnalysisID: strings.Repeat("a", 64), ID: "22222222-2222-4222-8222-222222222222",
		Items: []analysis.BatchOfferItem{{Item: analysis.BatchItem{
			Name: "Address", Intent: "address", Attempt: 1, RemainingAttempts: 7,
			RequestID: "33333333-3333-4333-8333-333333333333", CandidateCount: 1,
			Allowed:             []string{"ADOPT", "REFORMULATE", "EXCLUDE", "PROPOSE"},
			BatchColumnMetadata: analysis.BatchColumnMetadata{DataType: "string", Examples: []json.RawMessage{long, json.RawMessage(`"ok"`)}},
			Candidates:          []analysis.BatchCandidate{{ID: "44444444-4444-4444-8444-444444444444", Label: "label", Term: "urn:item", Score: 0.8}},
		}}}}
	item := &offer.Items[0].Item
	body, next := server.batchOfferBody(engine, scope, offer, expires)
	before, _ := json.Marshal([]any{body, next})
	item.TruncatedFields = []string{"examples"}
	item.CandidateCursor = "SENT_900"
	item.Examples = nil
	body, next = server.batchOfferBody(engine, scope, offer, expires)
	after, _ := json.Marshal([]any{body, next})
	if !bytes.Equal(before, after) || bytes.Contains(after, []byte("SENT_900")) {
		t.Fatal("historical example cursor changed the public offer")
	}
}
func TestPackBatchOfferOmitsAllExamples(t *testing.T) {
	enableCodelist255(t)
	s := &workflowServer{key: make([]byte, 32)}
	engine := nextstep.Engine{}
	scope := analysis.Scope{Service: "test", Principal: "user", Tenant: "tenant"}
	expires := time.Now().Add(time.Minute).Unix()
	first := json.RawMessage(`"via Roma 1"`)
	second, err := json.Marshal(strings.Repeat("<", 256))
	if err != nil {
		t.Fatal(err)
	}
	label := strings.Repeat("x", 5800)
	full := analysis.BatchOffer{
		ID: "11111111-1111-4111-8111-111111111111", AnalysisID: strings.Repeat("a", 64),
		Items: []analysis.BatchOfferItem{{Item: analysis.BatchItem{
			Name: "Address", Intent: "address", Attempt: 1, RemainingAttempts: 7,
			RequestID: "22222222-2222-4222-8222-222222222222", CandidateCount: 1,
			BatchColumnMetadata: analysis.BatchColumnMetadata{
				DataType: "string",
				Examples: []json.RawMessage{first, second},
			},
			Candidates: []analysis.BatchCandidate{{
				ID: "33333333-3333-4333-8333-333333333333", Label: label, Term: "urn:example:address", Score: 0.9,
			}},
			Allowed: []string{"ADOPT", "REFORMULATE", "EXCLUDE", "PROPOSE"},
		}}},
	}
	wireSize := func(offer analysis.BatchOffer) int {
		t.Helper()
		body, next := s.batchOfferBody(engine, scope, offer, expires)
		body["next"] = next
		wire, err := json.Marshal(nextstep.Object{
			"_meta":             mcp.Meta{mcp.MetaKeyServerInfo: &mcp.Implementation{Name: "ouf-mcp-server", Version: "0.1.0"}},
			"content":           []mcp.Content{&mcp.TextContent{Text: batchResultText}},
			"structuredContent": body,
			"resultType":        "complete",
		})
		if err != nil {
			t.Fatal(err)
		}
		return len(wire)
	}

	packed, err := s.packBatchOffer(engine, scope, full, expires)
	if err != nil || len(packed) != 1 {
		t.Fatalf("pack batch offer: items=%d err=%v", len(packed), err)
	}
	item := packed[0].Item
	if len(item.Examples) != 0 || item.Candidates[0].Label != label {
		t.Fatalf("unexpected packed examples or candidate label: examples=%d labelBytes=%d", len(item.Examples), len(item.Candidates[0].Label))
	}
	if pos, more := batchColumnStart(item); more && pos.kind == batchExampleDetail {
		t.Fatalf("continuation did not point to the omitted example: %+v, %t", pos, more)
	}
	full.Items = packed
	if size := wireSize(full); size > analysis.BatchMaxResultBytes {
		t.Fatalf("packed result exceeds the batch budget: %d bytes", size)
	}
}

func TestBatchNoHistoricalExampleCursor(t *testing.T) {
	enableCodelist255(t)
	item := analysis.BatchItem{TruncatedFields: []string{"examples"}}
	if _, more := batchColumnStart(item); more {
		t.Fatal("example cursor")
	}
	if _, err := batchDetailPage(nextstep.Object{}, item, item, batchColumnPosition{kind: batchExampleDetail}, nil); err != analysis.ErrCursor {
		t.Fatal(err)
	}
}

func TestBatchResultBudgetCountsEscapingAndWaitEnvelope(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sdk := mcp.NewServer(&mcp.Implementation{Name: "batch-budget", Version: "1"}, nil)
	s, err := newWorkflowServer(sdk, snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("b", 64)
	const reason = nextstep.AnalysisRunning
	const escaped = "<>&\u2028\u2029\x01"
	identity := requestIdentity{Identity: orchestration.Identity{
		PrincipalID: "user", ServicePrincipalID: "test", TenantID: "tenant", Delegation: "fixture", ActorType: "HUMAN",
	}}
	selectors := nextstep.Object{"analysisId": id, "view": "BATCH"}
	next := s.waits.signer.Postpone(waitBinding(context.WithValue(context.Background(), identityKey{}, identity)),
		nextstep.WaitRef{Read: "source.analysis.read", Args: selectors, Terminal: []string{"COMPLETE"}, Reason: reason},
		time.Now(), time.Now().Add(time.Hour))
	raw := func(padding string) *mcp.CallToolResult {
		return &mcp.CallToolResult{StructuredContent: nextstep.Object{"analysisId": id, "name": padding, "next": next}}
	}
	var waitPadding string
	for _, capability := range snapshot.ToolEligible() {
		switch capability.ToolName {
		case "ouf.wait":
			s.registerWait(capability)
		case "source.analysis.read":
			var schema jsonschema.Schema
			if err := json.Unmarshal(capability.InputSchema, &schema); err != nil {
				t.Fatal(err)
			}
			s.register(&mcp.Tool{Name: capability.ToolName, InputSchema: &schema}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return raw(waitPadding), nil
			})
		}
	}
	contract := nextContract(t)
	base, _ := json.Marshal(s.finalizeBatch("source.analysis.read", raw("")))
	room := analysis.BatchMaxResultBytes - len(base)
	padding := strings.Repeat(escaped, room/(6*len([]rune(escaped)))) + strings.Repeat("x", room%(6*len([]rune(escaped))))
	result := s.finalizeBatch("source.analysis.read", raw(padding))
	wire, _ := json.Marshal(result)
	if len(wire) != analysis.BatchMaxResultBytes || result.IsError {
		t.Fatalf("exact limit: bytes=%d error=%t", len(wire), result.IsError)
	}
	result = s.finalizeBatch("source.analysis.read", raw(padding+"x"))
	if body := assertBatchWire(t, contract, result); !result.IsError || body["code"] != nextstep.BatchResultLimit {
		t.Fatal("oversize batch read was emitted", body)
	}
	result = s.finalizeBatch("semantic.approval.request", workflowError(nextstep.Object{
		"analysisId": id, "code": "SEM_REVIEW_BATCH_ITEMS_NOT_READY",
		"next": nextstep.BatchBlock(nextstep.ReviewBatchItemsNotReady), "item": strings.Repeat(escaped, 256),
	}))
	if body := assertBatchWire(t, contract, result); body["code"] != nextstep.BatchResultLimit || body["item"] != nil {
		t.Fatal("oversize application error was emitted", body)
	}
	waitEnvelope := func(padding string) *mcp.CallToolResult {
		observation := nextstep.Observation("source.analysis.read", selectors, ownerObject(raw(padding)))
		result := waitResult(true, observation, next)
		projectCachedChat(result)
		result.StructuredContent.(nextstep.Object)["analysisId"] = id
		return s.finalizeBatch("ouf.wait", result)
	}
	waitBase, _ := json.Marshal(waitEnvelope(""))
	waitPadding = strings.Repeat("x", analysis.BatchMaxResultBytes-len(waitBase))
	preSDK := waitEnvelope(waitPadding)
	if wire, err := json.Marshal(preSDK); err != nil || len(wire) != analysis.BatchMaxResultBytes || preSDK.IsError {
		t.Fatalf("wait fixture before SDK framing: bytes=%d isError=%t marshalErr=%v", len(wire), preSDK.IsError, err)
	}

	stream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return sdk }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stream.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityKey{}, identity)))
	}))
	defer httpServer.Close()
	ctx := context.Background()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "batch-budget", Version: "1"}, nil).Connect(ctx, &mcp.StreamableClientTransport{Endpoint: httpServer.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]})
	if err != nil {
		t.Fatal(err)
	}
	body := assertBatchWire(t, contract, result)
	if !result.IsError || body["analysisId"] != id || body["changed"] != false || body["observation"] != nil || body["code"] != nextstep.BatchResultLimit {
		t.Fatal("ouf.wait did not fail closed on its final batch envelope", body)
	}
}
