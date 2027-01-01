package kernel

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/httpclient"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// In-memory links of one practice, visible only to its owner.
type practiceLinks struct {
	statusAdmission
	mu    sync.Mutex
	owner analysis.Scope
	id    string
	keys  []string
}

func (p *practiceLinks) LinkProposal(_ context.Context, s analysis.Scope, id, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s == p.owner && id == p.id && !slices.Contains(p.keys, key) {
		p.keys = append(p.keys, key)
	}
	return nil
}

func (p *practiceLinks) PracticeProposals(_ context.Context, s analysis.Scope, id string, offset, limit int) ([]string, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s != p.owner || id != p.id {
		return nil, false, analysis.ErrScope
	}
	keys := slices.Clone(p.keys[min(offset, len(p.keys)):])
	if len(keys) > limit {
		return keys[:limit], true, nil
	}
	return keys, false, nil
}

// Voce 110: semantic.propose records the proposal under the practice; a new
// chat lists the practice's proposals with their state from analysisId only,
// and only the owner of the practice can do so.
func TestPracticeProposalsAreRecordedAndListedForTheOwner(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	now := time.Now().UTC()
	id := strings.Repeat("a", 64)
	capability := func(name, op, actor string) authorization.CapabilityDescriptor {
		return authorization.CapabilityDescriptor{CapabilityID: name, Operation: op, RequiredScope: name, AllowedActors: []string{actor}}
	}
	grant := func(name string) authorization.Grant {
		return authorization.Grant{GrantID: name, CapabilityID: name, TenantID: "tenant-a", SubjectID: "agent", ValidFrom: now.Add(-time.Minute), ValidUntil: now.Add(time.Hour),
			Constraints: &authorization.GrantConstraints{Effect: "ALLOW", ResourceType: "semantic.proposalcommand", ResourceAttributes: map[string]string{"module": "SEMANTIC"}}}
	}
	source := statusBundle{authorization.ActivePolicyBundle{BundleID: "semantic", BundleVersion: 1, ActivatedAt: now, Bundle: authorization.PolicyBundle{BundleID: "semantic", Version: 1, PublishedAt: now,
		Capabilities: []authorization.CapabilityDescriptor{capability("ouf.semantic.propose", "COMMAND", "AI_AGENT"), capability("ouf.semantic.proposal.read", "READ", "HUMAN")},
		Grants:       []authorization.Grant{grant("ouf.semantic.propose"), grant("ouf.semantic.proposal.read")}}}}
	cache := authorization.NewCache(source)
	if err := cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var reads []map[string]any
	states := map[string]string{"draft-1": "APPROVED", "refused": "REJECTED", "active": "ACTIVE"}
	gateway := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in orchestration.GatewayRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
			return
		}
		var args map[string]any
		_ = json.Unmarshal(in.Arguments, &args)
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/read") {
			mu.Lock()
			reads = append(reads, args)
			mu.Unlock()
			if _, local := args["analysisId"]; local || args["commandKey"] == nil {
				t.Error("the practice list reached the owner", args)
			}
			actions := ""
			if args["commandKey"] == "refused" {
				actions = `"allowedActions":["REVISE_PROPOSAL"],`
			}
			io.WriteString(w, `{`+actions+`"commandKey":"`+args["commandKey"].(string)+`","state":"`+states[args["commandKey"].(string)]+`","revisionId":"11111111-1111-4111-8111-111111111111","semanticId":"urn:test:Place","artifactType":"CLASS"}`)
			return
		}
		io.WriteString(w, `{"status":"OWNER_RECEIPT_ONLY"}`)
	}))
	defer gateway.Close()
	u, _ := url.Parse(gateway.URL + "/internal/capabilities/v1/execute")
	links := &practiceLinks{owner: analysis.Scope{Service: "ouf-chatgpt", Principal: "agent", Tenant: "tenant-a"}, id: id}
	service := &orchestration.Service{RequireDelegation: true, Auth: cache, Admission: links, Gateway: &httpclient.GatewayClient{Endpoint: u, Client: gateway.Client(), TokenSource: httpclient.StaticTokenSource("workload")}, FingerprintKey: make([]byte, 32)}
	handler, err := NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), service)
	if err != nil {
		t.Fatal(err)
	}
	connect := func(actor, principal, scope string) *mcp.ClientSession {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for k, v := range map[string]string{"X-OUF-Delegation": "opaque-proof", "X-OUF-Gateway-Verified": "true", "X-OUF-Service-Principal": "ouf-chatgpt", "X-OUF-Principal-ID": principal, "X-OUF-Tenant-ID": "tenant-a", "X-OUF-Actor-Type": actor, "X-OUF-Authentication-Context-Ref": "1", "X-OUF-Token-Issuer": "issuer", "X-OUF-Token-Audience": "gateway", "X-OUF-Granted-Scopes": scope + " mcp.connect ouf.semantic.read"} {
				r.Header.Set(k, v)
			}
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		session, err := mcp.NewClient(&mcp.Implementation{Name: "practice-test", Version: "1"}, nil).Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { session.Close() })
		return session
	}
	agent := connect("AI_AGENT", "agent", "ouf.semantic.propose")
	propose := map[string]any{"commandKey": "draft-1", "analysisId": id, "semanticId": "urn:test:Place", "artifactType": "CLASS", "namespace": "urn:test:", "localName": "Place", "ownerRef": "owner", "authorityRef": "authority", "semanticVersion": "1.0.0", "labels": map[string]any{"it": "Luogo"}, "definition": map[string]any{}}
	res, err := agent.CallTool(context.Background(), &mcp.CallToolParams{Name: "semantic.propose", Arguments: propose})
	if err != nil || res.IsError {
		t.Fatal("proposal failed", err, res)
	}
	if !slices.Equal(links.keys, []string{"draft-1"}) {
		t.Fatal("the proposal was not recorded under the practice", links.keys)
	}

	owner := connect("HUMAN", "agent", "ouf.semantic.proposal.read")
	res, err = owner.CallTool(context.Background(), &mcp.CallToolParams{Name: "semantic.proposal.read", Arguments: map[string]any{"analysisId": id}})
	if err != nil || res.IsError {
		t.Fatal("practice list failed", err, res)
	}
	body := res.StructuredContent.(map[string]any)
	items, _ := body["proposals"].([]any)
	if len(items) != 1 || len(reads) != 1 {
		t.Fatal("one proposal with its state expected", body, reads)
	}
	item := items[0].(map[string]any)
	next, _ := body["next"].(map[string]any)
	// Without a THS link service the person is still the next actor (voce 115).
	human := next["reasonCode"] == manifest.PracticeProposalPublication || next["actor"] == "HUMAN_THS"
	if item["commandKey"] != "draft-1" || item["state"] != "APPROVED" || !human {
		t.Fatal("practice list content", body)
	}

	// A refused proposal, listed first, does not cover the one under way. It is
	// told when nothing else is, also before what is already active.
	for _, c := range []struct {
		keys    []string
		refused bool
	}{{[]string{"refused", "draft-1"}, false}, {[]string{"active", "refused"}, true}} {
		links.keys, reads = c.keys, nil
		res, err = owner.CallTool(context.Background(), &mcp.CallToolParams{Name: "semantic.proposal.read", Arguments: map[string]any{"analysisId": id}})
		if err != nil || res.IsError || len(reads) != 2 {
			t.Fatal("practice list failed", err, res, reads)
		}
		body := res.StructuredContent.(map[string]any)
		step, _ := body["next"].(map[string]any)
		if c.refused != (step["reasonCode"] == "REVISE_PROPOSAL") || !c.refused && step["actor"] != next["actor"] || len(body["proposals"].([]any)) != 2 {
			t.Fatal("wrong proposal followed", c.keys, step)
		}
	}
	links.keys, reads = []string{"active", "active2", "active3", "active4", "active5", "draft-1"}, nil
	for _, key := range links.keys[:5] {
		states[key] = "ACTIVE"
	}
	args := map[string]any{"analysisId": id}
	for page := range 2 {
		res, err = owner.CallTool(t.Context(), &mcp.CallToolParams{Name: "semantic.proposal.read", Arguments: args})
		if err != nil || res.IsError {
			t.Fatal(err, res)
		}
		step := res.StructuredContent.(map[string]any)["next"].(map[string]any)
		if page == 0 {
			if len(reads) != 5 || step["tool"] != "semantic.proposal.read" {
				t.Fatal("premature conclusion", step)
			}
			args = step["arguments"].(map[string]any)
		} else if len(reads) != 6 || step["actor"] != next["actor"] {
			t.Fatal("missing sixth proposal", step)
		}
	}
	links.keys, reads = []string{"draft-1"}, []map[string]any{nil}

	other := connect("HUMAN", "someone-else", "ouf.semantic.proposal.read")
	res, err = other.CallTool(context.Background(), &mcp.CallToolParams{Name: "semantic.proposal.read", Arguments: map[string]any{"analysisId": id}})
	if err != nil || !res.IsError || len(reads) != 1 {
		t.Fatal("another person read the practice proposals", res)
	}
}
