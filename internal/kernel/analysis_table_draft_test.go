package kernel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/onboarding"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestTableDraftCanonicalNextAcrossPagesAndByteLimit(t *testing.T) {
	t.Setenv(analysis.TableReviewSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.example.test")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range snapshot.ToolEligible() {
		if cap.ToolName == "ouf.wait" {
			server.registerWait(cap)
		}
		if cap.ToolName == "source.analysis.read" {
			registerAnalysisTool(server, cap, snapshot, nil)
		}
		if cap.ToolName == analysis.TableAssess {
			registerTableAssess(server, cap, snapshot, nil)
		}
	}
	identity := orchestration.Identity{ServicePrincipalID: "client", PrincipalID: "person", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: identity})
	id, reviewID := strings.Repeat("d", 64), uuid.NewString()
	m := analysis.BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	record, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{
		analysis.BatchMandateView{Ref: m.Ref, Generation: 1, Version: 1, AnalysisID: id, State: "ACTIVE", ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}, m.StartRef})
	m.Binding = base64.RawURLEncoding.EncodeToString(record) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	draft := analysis.TableDraft{AnalysisID: id, ReviewID: reviewID, ReviewOrigin: analysis.TableReviewOrigin(), Revision: 8, Phase: "DRAFT", Counts: analysis.TableCounts{Total: 32}, Start: analysis.BatchStart{Mandate: m}}
	scope := analysis.IdentityScope(identity)
	t.Setenv(analysis.TableReviewSetting, "")
	if disabled := server.tableNext(ctx, draft); disabled["human"] != nil || disabled["reasonCode"] != "TABLE_REVIEW_DISABLED" {
		t.Fatal(disabled)
	}
	t.Setenv(analysis.TableReviewSetting, "true")
	pending := draft
	authorities := new(analysis.BatchDecisionAuthorities)
	server.analysisService = &orchestration.Service{HasTableReviewProof: authorities.HasProof}
	pending.Phase, pending.SemanticReviewRequired, pending.Due = "SUBMITTED", true, time.Now().Add(time.Minute)
	if step := server.tableNext(ctx, pending); step["actor"] != "HUMAN_THS" || !strings.Contains(step["userMessage"].(string), "Riapri") {
		t.Fatal(step["action"], step["reasonCode"])
	}
	server.analysisService = nil
	var reference nextstep.Object
	for first := 0; first < 32; {
		page := draft
		for n := first; n < min(first+9, 32); n++ {
			name := "Classe"
			if n > 7 {
				name = strings.Repeat("<&\u2028", 525)
			}
			page.Items = append(page.Items, analysis.TableItem{Ordinal: n, Name: name, Disposition: analysis.TableDisposition{Kind: "OPEN"}})
		}
		next := server.tableNext(ctx, page)
		if reference == nil {
			reference = next
		}
		if !reflect.DeepEqual(next, reference) {
			t.Fatal("next changed across pages", next, reference)
		}
		link, _ := url.Parse(next["human"].(nextstep.Object)["reviewUrl"].(string))
		if next["action"] != "WAIT_FOR_HUMAN" || next["actor"] != "HUMAN_THS" || next["reasonCode"] != analysis.TableReviewRequired ||
			link.Path != "/trusted-human/table-review/" || link.RawQuery != "tableReviewId="+reviewID {
			t.Fatal(next)
		}
		packed, err := server.packTablePage(page, 8, func(last int) string {
			return server.tableCursor(scope, id, "", tableDraftView, draft.Revision, last, 8)
		}, func(p analysis.TableDraft) bool { return batchFits(tableBody(p), next) })
		if err != nil || len(packed.Items) == 0 || len(packed.Items) > 8 {
			t.Fatal(err, len(packed.Items))
		}
		body := tableBody(packed)
		body["next"] = next
		result := server.finalizeBatch("source.analysis.read", &mcp.CallToolResult{StructuredContent: body})
		wire, err := json.Marshal(boundedBatchWire{CallToolResult: result, tool: "source.analysis.read"})
		if err != nil || result.IsError || len(wire) > 8192 {
			t.Fatal(len(wire), err, string(wire))
		}
		first += len(packed.Items)
		if packed.NextCursor != "" {
			pos, err := analysis.OpenPosition(packed.NextCursor, server.key, scope, tableDraftBinding(id, tableDraftView), time.Now())
			if err != nil || pos.Last != first-1 || pos.Seq != draft.Revision {
				t.Fatal(pos, err)
			}
			if _, err := analysis.OpenPosition(packed.NextCursor, server.key, scope, tableDraftBinding(id, "BATCH"), time.Now()); err == nil {
				t.Fatal("cross-view cursor")
			}
		} else if first != 32 {
			t.Fatal("missing continuation", first)
		}
	}
	t.Run("page switched off after signed wait", func(t *testing.T) {
		t.Setenv(analysis.TableReviewSetting, "false")
		raw, _ := json.Marshal(reference["arguments"])
		reply, err := server.tools["ouf.wait"].invoke(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
		if err != nil || reply.IsError {
			t.Fatal(err)
		}
		step := ownerObject(reply)["next"].(nextstep.Object)
		wire, _ := json.Marshal(reply)
		if step["reasonCode"] != "TABLE_REVIEW_DISABLED" || strings.Contains(string(wire), "/trusted-human/table-review/") {
			t.Fatal(step)
		}
	})
	draft.Reason, draft.SemanticReviewRequired = analysis.TableBatchDisabled, true
	blocked := server.tableNext(ctx, draft)
	if blocked["action"] != "BLOCKED" || blocked["actor"] != "OPERATOR" || blocked["reasonCode"] != analysis.TableBatchDisabled || blocked["human"] != nil {
		t.Fatal(blocked)
	}
	draft.Phase, draft.Reason = "SUBMITTED", analysis.TableAssessBindingStale
	draft.StaleAssessment = &analysis.TableAssessInput{AnalysisID: id, ExpectedRevision: draft.Revision,
		Candidate: analysis.TableCandidateRef{TermRef: "urn:property"},
		Target: analysis.TableTarget{Ordinal: 13, SubjectRef: "urn:class", Path: []string{"urn:property"},
			Transform: analysis.TableTransform{ID: "identity", Version: 1, Args: json.RawMessage(`{}`)}}}
	next := server.tableNext(ctx, draft)
	args, _ := next["arguments"].(nextstep.Object)
	target, _ := args["target"].(map[string]any)
	if next["action"] != "CALL_TOOL" || next["tool"] != "semantic.discovery.assess" ||
		next["reasonCode"] != analysis.TableAssessBindingStale || target["ordinal"] != float64(13) ||
		target["targetRef"] != draft.StaleAssessment.RecoveryInput().Target.TargetRef || len(target) != 2 || args["candidate"] != nil {
		t.Fatal(next)
	}
}

func TestTableDraftStatusFitsWithLongAssessmentTarget(t *testing.T) {
	t.Setenv(analysis.TableReviewSetting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range snapshot.ToolEligible() {
		if cap.ToolName == analysis.TableAssess {
			registerTableAssess(server, cap, snapshot, nil)
		}
	}
	id := strings.Repeat("a", 64)
	longRef := "urn:" + strings.Repeat("x", 2044)
	input := analysis.TableAssessInput{AnalysisID: id, ExpectedRevision: 9, Candidate: analysis.TableCandidateRef{TermRef: longRef},
		Target: analysis.TableTarget{Ordinal: 13, SubjectRef: longRef, Path: []string{longRef, longRef, longRef, longRef},
			Transform: analysis.TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)}}}
	if raw, err := json.Marshal(input); err != nil || len(raw) <= analysis.BatchMaxResultBytes || !input.Valid() {
		t.Fatal("invalid large target fixture", len(raw), err)
	}
	draft := analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 9, Phase: "SUBMITTED",
		Reason: analysis.TableAssessBindingStale, StaleAssessment: &input,
		Start: analysis.BatchStart{Mandate: analysis.BatchMandate{State: "PENDING"}}}
	identity := orchestration.Identity{ServicePrincipalID: "client", PrincipalID: "person", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: identity})
	result := server.readTableMCP(ctx, analysis.Coordinator{Store: tableReadFixture{draft: draft}}, identity, id, "STATUS", "")
	if result.IsError {
		t.Fatal(ownerObject(result))
	}
	next := result.Meta[batchNextMeta].(nextstep.Object)
	result.StructuredContent.(nextstep.Object)["next"] = next
	result = server.finalizeBatch("source.analysis.read", result)
	wire, err := json.Marshal(boundedBatchWire{CallToolResult: result, tool: "source.analysis.read"})
	next, _ = ownerObject(result)["next"].(nextstep.Object)
	if err != nil || result.IsError || len(wire) > analysis.BatchMaxResultBytes ||
		next["action"] != "CALL_TOOL" || next["tool"] != analysis.TableAssess || next["reasonCode"] != analysis.TableAssessBindingStale {
		t.Fatal(len(wire), err, next)
	}
	raw, err := json.Marshal(next["arguments"])
	var compact analysis.TableAssessInput
	if err != nil || json.Unmarshal(raw, &compact) != nil || !compact.Valid() ||
		compact.Target.Ordinal != input.Target.Ordinal || compact.Target.TargetRef != input.RecoveryInput().Target.TargetRef ||
		strings.Contains(string(raw), longRef) {
		t.Fatal(string(raw), err)
	}
}

func TestTableReviewAbstentionIncludesRecommendationInAlternatives(t *testing.T) {
	const ref = "urn:recommended"
	row := projectTableClass(analysis.TableRowClass{State: "ABSTAIN", RecommendedRef: ref,
		Candidates: []analysis.TableClassCandidate{{ClassRef: ref}}})
	if row.Status != "ABSTAIN" || row.Preferred == nil || row.Preferred.ClassRef != ref ||
		len(row.Alternatives) != 1 || row.Alternatives[0].ClassRef != ref {
		t.Fatal(row)
	}
}

func TestTableReviewCompactionKeepsLastAlternative(t *testing.T) {
	var server workflowServer
	selected := "urn:a:" + strings.Repeat("a", 2042)
	alternative := "urn:b:" + strings.Repeat("b", 2042)
	definition, err := json.Marshal(strings.Repeat("definizione ", 300))
	if err != nil {
		t.Fatal(err)
	}
	draft := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 5, Phase: "DRAFT",
		Counts: analysis.TableCounts{Total: 2}, RowClass: analysis.TableRowClass{State: "SELECT", ClassRef: selected, RecommendedRef: selected,
			Candidates: []analysis.TableClassCandidate{{ClassRef: selected, Definition: definition}, {ClassRef: alternative, Definition: definition}}}}
	for ordinal := range 2 {
		page := draft
		page.Items = []analysis.TableItem{{Ordinal: ordinal, Name: strings.Repeat("è", 2048), Disposition: analysis.TableDisposition{Kind: "OPEN"}}}
		fits := func(d analysis.TableDraft) bool {
			wire, err := json.Marshal(projectTableDraft(d))
			return err == nil && len(wire)+1 <= analysis.BatchMaxResultBytes
		}
		packed, err := server.packTablePage(page, 1, func(int) string { return "cursor" }, fits)
		if err != nil || !packed.Truncated || !fits(packed) || len(packed.Items) != 1 {
			t.Fatal(packed.Truncated, err)
		}
		row := projectTableClass(packed.RowClass)
		if row.ClassRef != selected || len(row.Alternatives) != 1 || row.Alternatives[0].ClassRef != alternative ||
			len(row.Alternatives[0].Definition) == 0 || len(row.Alternatives[0].Definition) >= len(definition) {
			t.Fatal("compaction lost the selectable reference or failed to abbreviate its text")
		}
	}
}

func TestTableReviewProjectionMatchesTHS(t *testing.T) {
	draft := analysis.TableDraft{ReviewID: uuid.NewString(), RowClass: analysis.TableRowClass{
		ClassRef: "urn:school", State: "SELECT",
		Candidates: []analysis.TableClassCandidate{{ClassRef: "urn:school"}, {ClassRef: "urn:site"}},
	}}
	raw, err := json.Marshal(projectTableDraft(draft))
	if err != nil {
		t.Fatal(err)
	}
	var card struct {
		ReviewID string `json:"tableReviewId"`
		RowClass struct {
			Preferred    analysis.TableClassCandidate
			Alternatives []analysis.TableClassCandidate
			Candidates   json.RawMessage
		}
	}
	if err := json.Unmarshal(raw, &card); err != nil || card.ReviewID != draft.ReviewID ||
		card.RowClass.Preferred.ClassRef != "urn:school" || len(card.RowClass.Alternatives) != 1 ||
		card.RowClass.Alternatives[0].ClassRef != "urn:site" || card.RowClass.Candidates != nil {
		t.Fatal(string(raw), err)
	}
	want := "https://ths.example.test/trusted-human/table-review/?tableReviewId=" + draft.ReviewID
	if got := tableReviewURL("https://ths.example.test", draft.ReviewID); got != want {
		t.Fatal(got, want)
	}
}

func TestTableDraftStatusFitsWithMaximumClassRefs(t *testing.T) {
	t.Setenv(analysis.TableReviewSetting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range snapshot.ToolEligible() {
		if cap.ToolName == "source.analysis.decide" || cap.ToolName == "source.analysis.read" {
			registerAnalysisTool(server, cap, snapshot, nil)
		}
	}
	id := strings.Repeat("a", 64)
	draft := analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 9, Phase: "CLASS_CHOICE",
		Start: analysis.BatchStart{Mandate: analysis.BatchMandate{State: "PENDING"}}}
	for n := range 5 {
		ref := fmt.Sprintf("urn:%d:%s", n, strings.Repeat("x", 2042))
		if !analysis.ValidTableReference(ref) || len(ref) != 2048 {
			t.Fatal("invalid fixture ref")
		}
		draft.RowClass.Candidates = append(draft.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: ref})
	}
	scope := orchestration.Identity{ServicePrincipalID: "client", PrincipalID: "human", TenantID: "tenant"}
	store := tableReadFixture{draft: draft}
	c := analysis.Coordinator{Store: store}
	ctx := t.Context()
	status := server.readTableMCP(ctx, c, scope, id, "STATUS", "")
	status.StructuredContent.(nextstep.Object)["next"] = status.Meta[batchNextMeta]
	status = server.finalizeBatch("source.analysis.read", status)
	wire, err := json.Marshal(boundedBatchWire{CallToolResult: status, tool: "source.analysis.read"})
	body := ownerObject(status)
	if err != nil || status.IsError || len(wire) > analysis.BatchMaxResultBytes || body["phase"] != draft.Phase ||
		body["tableDraft"].(nextstep.Object)["truncated"] != true {
		t.Fatal(len(wire), err, status.IsError, body)
	}
	draft.Start.CSV = &analysis.CSVBinding{}
	store.draft = draft
	c.Store = store
	var full strings.Builder
	for cursor := ""; ; {
		result := server.readTableDetail(ctx, c, scope, id, -1, cursor)
		projectCachedChat(result)
		body := ownerObject(result)
		step := result.Meta[batchNextMeta].(nextstep.Object)
		if result.IsError {
			t.Fatal(body)
		}
		if body["nextCursor"] != nil {
			args, _ := step["arguments"].(nextstep.Object)
			if step["tool"] != "source.analysis.read" || args["view"] != tableDetailView || args["cursor"] != body["nextCursor"] || args["ordinal"] != nil {
				t.Error("wrong fragment continuation")
				break
			}
		} else if !reflect.DeepEqual(step, server.tableNext(ctx, draft)) {
			t.Fatal(step)
		}
		full.WriteString(body["tableDetail"].(nextstep.Object)["text"].(string))
		cursor, _ = body["nextCursor"].(string)
		if cursor == "" {
			break
		}
	}
	for _, phase := range []string{"CLASS_CHOICE", "DRAFT"} {
		draft.Phase = phase
		draft.RowClass.ClassRef = "urn:record"
		draft.Items = []analysis.TableItem{{Name: "field", Disposition: analysis.TableDisposition{
			Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:fixture:field", SemanticVersion: "1", RevisionID: uuid.NewString()},
		}}}
		next := server.tableNext(ctx, draft)
		opts, _ := next["alternatives"].([]nextstep.Object)
		if len(opts) == 0 {
			t.Fatal("no continuation", phase)
		}
		if phase == "CLASS_CHOICE" {
			if next["reasonCode"] != "CSV_CLASS_UNAVAILABLE" || opts[0]["action"] != "WAIT_FOR_HUMAN" {
				t.Fatal("unpublished candidates", next)
			}
		} else if opts[0]["tool"] != "source.analysis.decide" || opts[0]["arguments"].(nextstep.Object)["analysisId"] != id || opts[0]["arguments"].(nextstep.Object)["commandKey"] != server.engine(ctx).CSVPlanKey(draft) {
			t.Error("draft binding", next)
		}
	}
	var row tableClassProjection
	if err := json.Unmarshal([]byte(full.String()), &row); err != nil || !reflect.DeepEqual(row.Alternatives, draft.RowClass.Candidates) {
		t.Fatal("full class references did not survive pagination", err, len(row.Alternatives))
	}
}

type tableReadFixture struct {
	analysis.Store
	analysis.TableStore
	draft analysis.TableDraft
}

func (s tableReadFixture) ReadTableDraft(_ context.Context, _ analysis.Scope, id, _, _ string, _, _ int, revision int64) (analysis.TableDraft, error) {
	if id != s.draft.AnalysisID {
		return analysis.TableDraft{}, errors.New("unexpected analysis")
	}
	if revision != 0 && revision != s.draft.Revision {
		return analysis.TableDraft{}, analysis.ErrExpired
	}
	return s.draft, nil
}

func TestTableDraftPostgresPlanAndReplayRecordUsage(t *testing.T) {
	t.Setenv(analysis.TableReviewSetting, "true")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	t.Setenv(analysis.TableCatalogSetting, strings.Repeat("f", 64))
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.example.test")
	db, _ := summaryTestStore(t, isolatedSummaryTestDSN(t))
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "table-plan", Tenant: "fixture"}
	preview := onboarding.Table(uuid.NewString(), uuid.NewString(), 1, ",", onboarding.Names(32, func(i int) string { return fmt.Sprintf("col%d", i) }))
	pin := preview.Pin
	gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var args struct{ Offset, Limit int }
		if r.CapabilityID != "ouf.managed-source.preview" || json.Unmarshal(r.Arguments, &args) != nil {
			return orchestration.GatewayResponse{}, fmt.Errorf("unexpected profile request")
		}
		return batchDecisionOwnerReply(preview.Page(args.Offset, args.Limit))
	})
	service := &orchestration.Service{RequireDelegation: true, Auth: mandateTestAuth{&batchProfileAuth{}},
		Admission: db, Gateway: gateway, FingerprintKey: make([]byte, 32)}
	session := revisionSessionForScope(t, service, scope, batchWorkerScopes,
		mandateTestIngress(t, &mandateTestIssuer{}, scope, batchWorkerScopes, true))
	args := nextstep.Object{"mode": analysis.BatchMode, "tableDiscoveryVersion": 1, "commandKey": uuid.NewString(),
		"assetId": pin.AssetID, "profileId": pin.ProfileID, "schemaHash": strings.TrimPrefix(pin.SchemaHash, "sha256:"),
		"unitProfileRef": analysis.UnitProfileRef{ProfileID: pin.ProfileID, Version: pin.Version, UnitRef: pin.UnitRef, SchemaHash: pin.SchemaHash}}
	id := analysis.BatchIDForVersion(scope, pin, mandateTestEpoch, 1)
	for range 2 {
		body := callBatchDecisionFixture(t, session, "source.analysis.plan", args, false)
		if body["analysisId"] != id || body["phase"] != "ROW_CLASSES" || body["tableDraft"] == nil || body["revisionScope"] != "TABLE_DRAFT" {
			t.Fatal(body)
		}
	}
	var calls int
	err := db.Pool().QueryRow(t.Context(), `select plan_calls from ouf_mcp.analysis_batch_usage where analysis_id=$1`, id).Scan(&calls)
	if err != nil || calls != 2 {
		t.Fatal(calls, err)
	}
	callBatchDecisionFixture(t, session, "source.analysis.read", nextstep.Object{"analysisId": id, "view": "STATUS"}, false)
	if err := db.Pool().QueryRow(t.Context(), `select read_calls from ouf_mcp.analysis_batch_usage where analysis_id=$1`, id).Scan(&calls); err != nil || calls != 1 {
		t.Fatal(calls, err)
	}
	t.Run("context-only ADD from another client", func(t *testing.T) {
		alternate := scope
		alternate.Service = "ouf-ths"
		other := revisionSessionForScope(t, service, alternate, decisionScopes)
		input := nextstep.Object{"batchAction": "ADD", "reviewContextRef": id, "commandKey": uuid.NewString(),
			"item": nextstep.Object{"revisionId": uuid.NewString(), "validationRunId": uuid.NewString(), "expectedRowVersion": 0}}
		body := callBatchDecisionFixture(t, other, "semantic.approval.request", input, true)
		if body["code"] != analysis.SafeError(analysis.ErrScope) {
			t.Fatal(body)
		}
	})
}

func TestTableDecisionEnvelopeExcludesSecondFormAndLegacyPair(t *testing.T) {
	id := strings.Repeat("b", 64)
	batch, key := uuid.NewString(), uuid.NewString()
	input := nextstep.Object{"analysisId": id, "batchId": batch, "commandKey": key, "expectedRevision": float64(4),
		"rowClassChoice": map[string]any{"action": "SELECT", "classRef": "urn:school"}}
	check := func(want bool) {
		t.Helper()
		raw, _ := json.Marshal(input)
		if got := validBatchDecisionEnvelope(input, raw); got != want {
			t.Fatal(got, string(raw))
		}
	}
	check(true)
	items := []any{map[string]any{"ordinal": 13, "action": "ADOPT", "assessRef": "urn:assess:13"}}
	input["decisions"] = items
	check(false)
	delete(input, "rowClassChoice")
	check(true)
	items[0].(map[string]any)["requestId"] = uuid.NewString()
	check(false)
}
