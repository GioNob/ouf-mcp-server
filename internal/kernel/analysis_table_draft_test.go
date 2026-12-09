package kernel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestTableDraftCanonicalNextAcrossPagesAndByteLimit(t *testing.T) {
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
			link.Path != "/trusted-human/table-review/"+reviewID {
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
		next["reasonCode"] != analysis.TableAssessBindingStale || target["ordinal"] != float64(13) {
		t.Fatal(next)
	}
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
