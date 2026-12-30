package kernel

import (
	"context"
	"encoding/json"
	"maps"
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

func TestPrivateReviewRenewal(t *testing.T) {
	body := nextstep.Object{"reviewRenewal": nextstep.Object{"requestId": "private"}}
	if !projectMeaningReview(body) || body["reviewRenewal"] != nil {
		t.Fatal("renewal visible in chat")
	}
}

func TestUploadKeyBounds(t *testing.T) {
	seen := map[string]bool{}
	for n := 1; n <= 128; n++ {
		id := "file_" + strings.Repeat("x", n)
		k := uploadKey(id)
		if k == "" || len(k) > 128 || seen[k] || k != uploadKey(id) || n <= 116 && k != "upload:"+id {
			t.Fatalf("suffix %d, key length %d", n, len(k))
		}
		seen[k] = true
	}
}

type practiceAdmission struct {
	statusAdmission
	reserved, lease time.Duration
}

func (a *practiceAdmission) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	a.reserved = in.AttemptTimeout
	return a.statusAdmission.Reserve(ctx, in)
}

func (a *practiceAdmission) Dispatch(_ context.Context, _ uuid.UUID, _ string, lease time.Duration, _ int64) error {
	a.lease = lease
	return nil
}

func TestPracticeReadBudgetThroughChat(t *testing.T) {
	const read = "ouf.managed-source.onboarding.read"
	a := &practiceAdmission{}
	service := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: a, FingerprintKey: make([]byte, 32)}
	var called bool
	service.Gateway = deadlineGateway(func(ctx context.Context, r orchestration.GatewayRequest, timeout time.Duration) orchestration.GatewayResponse {
		called = true
		deadline, ok := ctx.Deadline()
		if r.CapabilityID != read || timeout != 40*time.Second || a.reserved != timeout || a.lease <= timeout || !ok || time.Until(deadline) > timeout || time.Until(deadline) < 39*time.Second {
			t.Errorf("budget %v reservation %v lease %v remaining %v", timeout, a.reserved, a.lease, time.Until(deadline))
		}
		return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "SOURCE_UNAVAILABLE", RetryAfter: "20"}}
	})
	session := revisionSessionInProcess(t, service, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, read)
	defer session.Close()
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.onboarding.read", Arguments: nextstep.Object{"sourceId": "s-1", "onboardingVersionId": uuid.NewString()}})
	if err != nil || !called {
		t.Fatal("missing practice read", err, res)
	}
	if n := checkNext(t, nextContract(t), res); n["action"] != "POLL" {
		t.Fatal(n)
	}
}

type deadlineGateway func(context.Context, orchestration.GatewayRequest, time.Duration) orchestration.GatewayResponse

func (g deadlineGateway) Execute(ctx context.Context, r orchestration.GatewayRequest, d time.Duration) (orchestration.GatewayResponse, error) {
	return g(ctx, r, d), nil
}

func TestOwnerPageThroughChat(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CSVPublicLinksSetting, "true")
	id := uuid.NewString()
	for _, tc := range []struct {
		tool         string
		args         nextstep.Object
		field, token string
		page, last   nextstep.Object
		timeout      time.Duration
	}{
		{"urban.object.search", nextstep.Object{"type": "TEATRO", "pageSize": 2, "practiceRef": id, "publicationRef": "pub"}, "cursor", strings.Repeat("x", 59), nextstep.Object{"items": []any{}, "partial": true, "outcome": "PARTIAL"}, nextstep.Object{"items": []any{nextstep.Object{"urbanObjectId": id}}, "partial": false, "outcome": "COMPLETE", "publicationRef": "pub"}, 20 * time.Second},
		{"urban.object.related_search", nextstep.Object{"anchorObjectId": id, "anchorTypeCode": "A", "direction": "OUTBOUND", "relationIri": "urn:test:r", "targetTypeCodes": []string{"B"}, "limit": 2, "applicationSessionRef": "session"}, "continuation", "_-" + strings.Repeat("x", 254), nextstep.Object{"hits": []any{}, "partial": true}, nextstep.Object{"hits": []any{}, "partial": false}, 20 * time.Second},
		{"urban.object.search", nextstep.Object{"type": "TEATRO", "pageSize": 2}, "cursor", strings.Repeat("x", 59), nextstep.Object{"items": []any{}, "partial": true}, nextstep.Object{"items": []any{}, "partial": false}, 20 * time.Second},
		{"urban.acquisition.read", nextstep.Object{"runId": id, "sourceId": "s-1", "limit": 2}, "afterHandoffId", strings.Repeat("x", 200), nextstep.Object{"outcome": "PARTIAL"}, nextstep.Object{"outcome": "COMPLETE"}, 30 * time.Second},
		{"ouf.ingestion.acquisition.read", nextstep.Object{"runId": id, "sourceId": "s-1", "limit": 2}, "afterLineageId", uuid.NewString(), nextstep.Object{}, nextstep.Object{}, 30 * time.Second},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			key := map[string]string{"afterHandoffId": "nextHandoffId", "afterLineageId": "nextLineageId"}[tc.field]
			if key == "" {
				key = "nextCursor"
			}
			tc.page[key] = tc.token
			calls := 0
			svc := &orchestration.Service{RequireDelegation: true, Auth: analysisSDKAuth{}, Admission: &statusAdmission{}, FingerprintKey: make([]byte, 32)}
			svc.Gateway = deadlineGateway(func(_ context.Context, r orchestration.GatewayRequest, d time.Duration) orchestration.GatewayResponse {
				calls++
				if d != tc.timeout {
					t.Errorf("timeout %s, want %s", d, tc.timeout)
				}
				var got nextstep.Object
				expected := maps.Clone(tc.args)
				delete(expected, "practiceRef") // local chat context, never sent to UDP
				if json.Unmarshal(r.Arguments, &got) != nil || analysis.Digest(got) != analysis.Digest(expected) {
					t.Errorf("changed selector %s", r.Arguments)
				}
				body := tc.page
				if calls == 2 {
					body = tc.last
				}
				raw, _ := json.Marshal(body)
				return orchestration.GatewayResponse{Status: 200, Body: raw}
			})
			session := revisionSessionInProcess(t, svc, analysis.Scope{Principal: "user-a", Tenant: "tenant-a", Service: "ouf-chatgpt"}, map[string]string{"afterHandoffId": "lineage.object.read", "afterLineageId": "ingestion.lineage.read", "cursor": tc.tool, "continuation": tc.tool}[tc.field])
			defer session.Close()
			contract := nextContract(t)
			call := func(args any) nextstep.Object {
				res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.tool, Arguments: args})
				if err != nil {
					t.Fatal(err)
				}
				return checkNext(t, contract, res)
			}
			next := call(tc.args)
			tc.args[tc.field] = tc.token
			if next["action"] != "CALL_TOOL" || next["tool"] != tc.tool || analysis.Digest(next["arguments"]) != analysis.Digest(tc.args) {
				t.Fatal(next)
			}
			if last := call(next["arguments"]); calls != 2 || last["action"] == "CALL_TOOL" {
				t.Fatal(calls, last)
			}
			if tc.args["publicationRef"] != nil {
				for _, bad := range []nextstep.Object{
					{"items": []any{}, "partial": true, "nextCursor": "more", "publicationRef": "different"},
					{"items": []any{}, "partial": true, "nextCursor": "more", "publicationRef": nil},
					{"items": []any{nextstep.Object{"urbanObjectId": id}}, "partial": true, "nextCursor": "more"},
					{"items": []any{}, "partial": false, "nextCursor": "more"},
					{"items": []any{}, "partial": true, "nextCursor": tc.token},
					{"items": []any{}, "partial": true},
					{"partial": true, "nextCursor": "more"},
				} {
					tc.page = bad
					if rejected := call(tc.args); rejected["action"] != "BLOCKED" || rejected["reasonCode"] != "OWNER_RESULT_INVALID" {
						t.Errorf("bad publication page accepted: %v", rejected)
					}
				}
			}
			if tc.field == "continuation" {
				for _, bad := range []string{"", "x.y", "x=", "a b", tc.token + "x"} {
					tc.args[tc.field] = bad
					res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.tool, Arguments: tc.args})
					if calls != 2 || err == nil && !res.IsError {
						t.Fatal("admitted invalid cursor")
					}
				}
			}
		})
	}
}
