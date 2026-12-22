package kernel

import (
	"fmt"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestUpdateContinuousFailure(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	var read, prepare manifest.Capability
	for _, c := range m.Capabilities {
		switch c.ToolName {
		case updateRead:
			read = c
		case updatePrepare:
			prepare = c
		}
	}
	signer, err := nextstep.NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	row := nextstep.Object{"noticeId": "n", "revision": float64(1), "state": "READY_FOR_REVIEW"}
	now := time.Now().Truncate(time.Second)
	var saved orchestration.OwnerObservation
	session := func() nextstep.Engine {
		return nextstep.Engine{
			Signer: signer, Binding: []byte("admin"),
			Now:   func() time.Time { return now },
			Valid: func(string, nextstep.Object) bool { return true },
			Issue: func(r manifest.Rule, _, _ nextstep.Object) nextstep.Object {
				return nextstep.Object{"action": r.Action, "reasonCode": r.Reason}
			},
			SavedObservation: func(tool string, args nextstep.Object) (orchestration.OwnerObservation, error) {
				if tool == updatePrepare && args["expectedRevision"] == float64(1) {
					return saved, nil
				}
				return orchestration.OwnerObservation{}, nil
			},
		}
	}
	e := session()
	retry := func() nextstep.Object { return e.Evaluate(read, m.NextPolicies[read.NextPolicy], nil, row, false) }
	offer := func(t *testing.T) nextstep.Object {
		t.Helper()
		n := retry()
		if n["tool"] != updatePrepare {
			t.Fatal(n)
		}
		return n["arguments"].(nextstep.Object)
	}
	fail := func(args nextstep.Object) nextstep.Object {
		engine := e
		engine.Observed = saved
		return engine.Evaluate(prepare, m.NextPolicies[prepare.NextPolicy], args, nil, true)
	}
	succeed := func(t *testing.T, args nextstep.Object) {
		t.Helper()
		result := nextstep.Object{
			"noticeId": "n", "revision": float64(1), "state": "IN_REVIEW",
			"challengeId": "c", "expiresAt": now.Add(time.Hour).UTC().Format(time.RFC3339),
		}
		if n := e.Evaluate(prepare, m.NextPolicies[prepare.NextPolicy], args, result, false); n["action"] != "WAIT_FOR_HUMAN" {
			t.Fatal(n)
		}
	}
	for _, tc := range []struct {
		name          string
		seconds, wait int
		restart       bool
	}{
		{"recovered", 30, 300, false},
		{"new conversation", 30, 300, true},
		{"longer retryAfter", 420, 420, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved = orchestration.OwnerObservation{}
			args := offer(t)
			for count := 1; count <= 3; count++ {
				delay, wait := 30, 30
				if count == 3 {
					delay, wait = tc.seconds, tc.wait
				}
				body := fmt.Sprintf(`{"retryAfterSeconds":%d}`, delay)
				saved = orchestration.ObserveOwner(orchestration.GatewayResponse{Status: 503, Body: []byte(body)}, nil, now)
				saved.Failures = count
				n := fail(args)
				if n["action"] != "POLL" || n["pollAfterSeconds"] != wait {
					t.Fatal(count, n)
				}
				if count == 3 {
					if tc.restart {
						e = session()
					}
					row["revision"] = float64(2)
					other := retry()
					row["revision"] = float64(1)
					if other["tool"] != updatePrepare {
						t.Fatal(other)
					}
				}
				now = now.Add(10 * time.Second)
				if n := retry(); n["action"] != "POLL" || n["pollAfterSeconds"] != wait-10 {
					t.Fatal(count, n)
				}
				now = saved.At.Add(time.Duration(wait) * time.Second)
				next := offer(t)
				if next["commandKey"] == args["commandKey"] {
					t.Fatal("replayed failed prepare")
				}
				args = next
			}
			succeed(t, args)
		})
	}
	t.Run("permission restored after repeated refusals", func(t *testing.T) {
		saved = orchestration.OwnerObservation{}
		for i := 0; i < 2; i++ {
			args := offer(t)
			saved = orchestration.OwnerObservation{Status: 403, At: now}
			n := fail(args)
			if n["action"] != "BLOCKED" || n["reasonCode"] != "UPDATE_REFUSED" || n["tool"] != nil {
				t.Fatal(n)
			}
			e = session()
		}
		succeed(t, offer(t))
	})
}
