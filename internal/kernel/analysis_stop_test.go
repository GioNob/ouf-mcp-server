package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type recoveryTestGateway struct {
	*mandateTestIssuer
	f *recoveryFixture
}
type recoveryFixture struct {
	journeyStore

	calls, reads               int
	finished, deliver, missing bool
	second                     *analysis.BatchStart
	many                       []analysis.BatchStart
}

func (f *recoveryFixture) RecoveryWork(_ context.Context, scope analysis.Scope, sum, ref, id string) (analysis.RecoveryWork, error) {
	for _, start := range f.many {
		if f.scope == scope && (id == start.ID || ref == start.Mandate.Ref) {
			return analysis.RecoveryWork{BatchStart: start, Progress: "Bozza"}, nil
		}
	}
	if f.scope == scope && f.second != nil && (id == f.second.ID || ref == f.second.Mandate.Ref) {
		return analysis.RecoveryWork{BatchStart: *f.second, Progress: "Apertura"}, nil
	}
	if f.scope != scope || ref != "" && ref != f.start.Mandate.Ref || id != "" && id != f.start.ID {
		return analysis.RecoveryWork{}, analysis.ErrScope
	}
	return analysis.RecoveryWork{BatchStart: f.start, Progress: "Bozza", Finished: f.finished}, nil
}

func (f *recoveryFixture) CommitBatchMandate(_ context.Context, id string, m analysis.BatchMandate, v analysis.BatchMandateView, _ time.Time) error {
	if id != f.start.ID || m.Ref != f.start.Mandate.Ref || v.State != "REVOKED" {
		return analysis.ErrConflict
	}
	f.start.Mandate.State = v.State
	return nil
}

func (g recoveryTestGateway) Mine(_ context.Context, b string, c analysis.MineCursor) (analysis.MinePage, error) {
	f := g.f
	if b != "Bearer fixture" {
		return analysis.MinePage{}, analysis.ErrScope
	}
	if f.missing {
		return analysis.MinePage{Items: []analysis.MineItem{}}, nil
	}
	if f.many != nil {
		p := analysis.MinePage{Items: []analysis.MineItem{}}
		found := c.After == ""
		for _, start := range f.many {
			v := start.Mandate.BoundView()
			if found {
				p.Items = append(p.Items, analysis.MineItem{ID: v.Ref, Generation: v.Generation, Version: v.Version, AssetID: start.Profile.AssetID, ProfileID: start.Profile.ProfileID, ExpiresAtMs: v.ExpiresAtMs})
			}
			found = found || v.Ref == c.After
		}
		return p, nil
	}
	v := f.start.Mandate.BoundView()
	p := analysis.MinePage{Items: []analysis.MineItem{{ID: v.Ref, Generation: v.Generation, Version: v.Version, AssetID: f.start.Profile.AssetID, ProfileID: f.start.Profile.ProfileID, ExpiresAtMs: v.ExpiresAtMs}}}
	if f.second != nil {
		other := f.second.Mandate.BoundView()
		p.Items = append(p.Items, analysis.MineItem{ID: other.Ref, Generation: other.Generation, Version: other.Version, AssetID: f.second.Profile.AssetID, ProfileID: f.second.Profile.ProfileID, ExpiresAtMs: other.ExpiresAtMs})
	}
	return p, nil
}

func (g recoveryTestGateway) Revoke(_ context.Context, b string, v analysis.BatchMandateView) (analysis.BatchMandateView, error) {
	f := g.f
	f.calls++
	if b != "Bearer fixture" || v != f.start.Mandate.BoundView() {
		panic("wrong target")
	}
	if f.deliver {
		v.Version++
		v.State = "REVOKED"
		return v, nil
	}
	return analysis.BatchMandateView{}, analysis.ErrUnavailable
}

func (g recoveryTestGateway) Read(_ context.Context, k analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	f := g.f
	f.reads++
	if k != f.start.Mandate.Key() {
		return analysis.BatchMandateView{}, analysis.ErrScope
	}
	v := f.start.Mandate.BoundView()
	v.Version++
	v.State = "REVOKED"
	return v, nil
}

// Every number of open analyses must be listed. Five on the last page broke the
// next-step contract, which reserves a fifth alternative for the source API.
func TestMineListsAnyNumber(t *testing.T) {
	epochSettings(t)
	j := newJourney(t, "tutti", 1)
	f := &recoveryFixture{journeyStore: j.store}
	j.svc.Admission = f
	h, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), j.svc, "https://picker.invalid/trusted-human/managed-files/")
	if err != nil {
		t.Fatal(err)
	}
	granted := strings.Join(j.scopes, " ")
	handler := governedTestHandler(h, j.scope, granted, mandateTestIngress(t, recoveryTestGateway{&mandateTestIssuer{}, f}, j.scope, granted, true), func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Header.Set(analysis.RecoveryHeader, "Bearer fixture")
			next.ServeHTTP(w, r)
		})
	})
	session := connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
	defer session.Close()
	defer func() { journeyFile = "" }()
	for n := 1; n <= 11; n++ {
		journeyFile = fmt.Sprintf("11111111-1111-4111-8111-%012d", n)
		f.many = append(f.many, newJourney(t, "tutti", 1).store.start)
		seen := map[string]bool{}
		args := map[string]any{"view": "MINE"}
		for pages := 0; ; pages++ {
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: args})
			if err != nil || pages > n {
				t.Fatal(n, pages, err)
			}
			body := ownerObject(res)
			if res.IsError || body["outcome"] != "LIST" && body["outcome"] != "MORE" {
				t.Fatalf("%d open analyses, page %d: %v", n, pages, body)
			}
			for _, item := range body["items"].([]any) {
				seen[item.(map[string]any)["analysisId"].(string)] = true
			}
			if body["outcome"] == "LIST" {
				break
			}
			args = body["next"].(map[string]any)["arguments"].(map[string]any)
		}
		if len(seen) != n {
			t.Fatalf("%d open analyses, %d listed", n, len(seen))
		}
	}
}

func TestNewChatAnalysisStop(t *testing.T) {
	epochSettings(t)
	j := newJourney(t, "tutti", 1)
	f := &recoveryFixture{journeyStore: j.store}
	j.svc.Admission = f
	type obj = map[string]any
	h, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), j.svc, "https://picker.invalid/trusted-human/managed-files/")
	if err != nil {
		t.Fatal(err)
	}
	granted := strings.Join(j.scopes, " ")
	connect := func(scope analysis.Scope) *mcp.ClientSession {
		handler := governedTestHandler(h, scope, granted, mandateTestIngress(t, recoveryTestGateway{&mandateTestIssuer{}, f}, scope, granted, true), func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				r.Header.Set(analysis.RecoveryHeader, "Bearer fixture")
				next.ServeHTTP(w, r)
			})
		})
		return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
	}
	session := connect(j.scope)
	defer session.Close()
	call := func(args obj, want string) obj {
		t.Helper()
		name := "source.analysis.read"
		if args["stopConfirmed"] != nil {
			name = "source.analysis.decide"
		}
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		body := ownerObject(res)
		raw, _ := json.Marshal(res)
		if res.IsError || body["outcome"] != want || strings.Contains(string(raw), f.start.Mandate.Ref) || strings.Contains(string(raw), "Bearer fixture") {
			t.Fatalf("want %s, got %s", want, raw)
		}
		return body
	}
	list := call(obj{"view": "MINE"}, "LIST")
	if !strings.Contains(list["items"].([]any)[0].(obj)["name"].(string), "CSV") {
		t.Fatal(list)
	}
	if list["next"].(obj)["action"] != "CALL_TOOL" {
		t.Fatal(list)
	}
	journeyFile = "11111111-1111-4111-8111-111111111111"
	defer func() { journeyFile = "" }()
	second := newJourney(t, "tutti", 1)
	f.second = &second.store.start
	many := call(obj{"view": "MINE"}, "LIST")
	next := many["next"].(obj)
	if next["action"] != "BLOCKED" || len(next["alternatives"].([]any)) != 2 || many["confirmation"] != nil {
		t.Fatal(many)
	}
	chosen := call(obj{"view": "MINE", "analysisId": f.start.ID}, "CONFIRM")
	option := chosen["next"].(obj)["alternatives"].([]any)[0].(obj)
	if option["action"] != "WAIT_FOR_HUMAN" || option["tool"] != "source.analysis.decide" {
		t.Fatal(chosen)
	}
	cmd := option["arguments"].(obj)
	cmd["analysisId"] = f.second.ID
	cmd["stopConfirmed"] = true
	call(cmd, "STALE")
	cmd["analysisId"] = f.start.ID
	key := cmd["commandKey"]
	cmd["commandKey"] = f.start.Mandate.Ref
	call(cmd, "STALE")
	cmd["commandKey"] = key
	f.finished = true
	call(cmd, "FINISHED")
	f.finished = false
	other := j.scope
	other.Principal = "other"
	stranger := connect(other)
	defer stranger.Close()
	session = stranger
	call(obj{"view": "MINE"}, "EMPTY")
	call(cmd, "UNAVAILABLE")
	session = connect(j.scope)
	defer session.Close()
	if f.calls != 0 {
		t.Fatal("premature revoke")
	}
	call(cmd, "ALREADY_REVOKED")
	call(cmd, "ALREADY_REVOKED")
	if f.calls != 1 || f.reads != 1 {
		t.Fatal(f.calls, f.reads)
	}
	// Simulate another replica with the old active checkpoint after a lost reply.
	f.start.Mandate.State = "ACTIVE"
	f.missing = true
	call(obj{"view": "MINE", "analysisId": f.start.ID}, "ALREADY_REVOKED")
	if f.calls != 1 || f.reads != 2 {
		t.Fatal("missing entry was not reconciled")
	}
	f.start.Mandate.State = "ACTIVE"
	f.missing = false
	f.deliver = true
	call(cmd, "REVOKED")
	if f.calls != 2 || f.reads != 2 {
		t.Fatal("unnecessary replay")
	}
}
