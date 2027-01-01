package kernel

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type waitStartAdmission struct {
	statusAdmission
	starts map[[32]byte]time.Time
	fault  error
}

func (a *waitStartAdmission) FirstWaitStart(_ context.Context, id [32]byte, now time.Time) (time.Time, error) {
	if a.fault != nil {
		return time.Time{}, a.fault
	}
	if _, ok := a.starts[id]; !ok {
		a.starts[id] = now
	}
	return a.starts[id], nil
}

func TestWaitFirstObservation(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	store := &waitStartAdmission{starts: make(map[[32]byte]time.Time)}
	now := time.Now().UTC().Truncate(time.Microsecond)
	start := now
	engine := func(tenant string) nextstep.Engine {
		s, err := newWorkflowServer(nil, snapshot, make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		s.analysisService = &orchestration.Service{Admission: store}
		ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{PrincipalID: "reader", TenantID: tenant, Delegation: "test"}})
		e := s.engine(ctx)
		e.Valid = func(string, nextstep.Object) bool { return true }
		e.Now = func() time.Time { return now }
		return e
	}
	e := engine("one")
	const id = "undated"
	args := nextstep.Object{"commandKey": "same"}
	obs := nextstep.Object{"replay": true, "readTool": "semantic.proposal.read", "readArguments": args, "notBefore": now.Add(time.Hour).Format(time.RFC3339Nano)}
	replay := func(e nextstep.Engine) nextstep.Object {
		return e.Evaluate(manifest.Capability{ToolName: "semantic.approval.request"}, manifest.Policy{Read: "semantic.proposal.read"}, args, obs, false)
	}
	token := func(step nextstep.Object) string {
		a, _ := step["arguments"].(nextstep.Object)
		token, _ := a["waitRef"].(string)
		if token == "" {
			t.Fatal(step)
		}
		return token
	}
	original := token(replay(e))
	if e.WithAnalysisStart(id, time.Time{}).WaitStarted != start {
		t.Fatal("first start")
	}
	now = now.Add(time.Minute)
	for i := range 4097 {
		e.WithAnalysisStart(strconv.Itoa(i), time.Time{})
	}
	for _, tc := range []struct {
		name string
		e    nextstep.Engine
	}{{"eviction", e}, {"restart", engine("one")}} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.e.WithAnalysisStart(id, time.Time{}).WaitStarted; !got.Equal(start) {
				t.Error("lost analysis start", got)
			}
			if token(replay(tc.e)) != original {
				t.Error("command wait reset")
			}
			ref, err := tc.e.Signer.Open(original, tc.e.Binding)
			if err != nil || ref.Since != start.UnixMilli() {
				t.Error("lost signed wait", err)
			}
		})
	}
	if other := engine("two"); !other.WithAnalysisStart(id, time.Time{}).WaitStarted.Equal(now) {
		t.Error("tenant collision")
	}
	obs["replayMetadata"] = "different"
	if ref, err := e.Signer.Open(token(replay(e)), e.Binding); err != nil || ref.Since != start.UnixMilli() {
		t.Error("incidental metadata reset the same command")
	}
	concurrent := engine("concurrent")
	concurrent.FirstWaitStart = func(_ [32]byte, before time.Time) (time.Time, error) {
		now = before.Add(2 * time.Millisecond)
		return before.Add(time.Millisecond), nil
	}
	token(replay(concurrent))
	store.fault = errors.New("private")
	if step := replay(engine("one")); step["action"] != "BLOCKED" || step["reasonCode"] != "WAIT_START_UNAVAILABLE" {
		t.Errorf("unavailable store silently reset the wait: %v", step["reasonCode"])
	}
}
