package kernel

import (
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
	for count := 1; count <= 3; count++ {
		saved := orchestration.OwnerObservation{Status: 503, Failures: count, Reason: "TRANSIENT_OWNER_WAIT", Due: time.Now().Add(30 * time.Second)}
		e := nextstep.Engine{Signer: signer, Binding: []byte("admin"), Observed: saved, Valid: func(string, nextstep.Object) bool { return true },
			SavedObservation: func(tool string, args nextstep.Object) (orchestration.OwnerObservation, error) {
				if tool == updatePrepare && args["expectedRevision"] == float64(1) {
					return saved, nil
				}
				return orchestration.OwnerObservation{}, nil
			}}
		n := e.Evaluate(prepare, m.NextPolicies[prepare.NextPolicy], nextstep.Object{"noticeId": "n", "expectedRevision": float64(1)}, nil, true)
		e.Observed = orchestration.OwnerObservation{}
		retry := func() nextstep.Object { return e.Evaluate(read, m.NextPolicies[read.NextPolicy], nil, row, false) }
		early := retry()
		saved.Due = time.Now().Add(-time.Second)
		later := retry()
		if count < 3 {
			if n["action"] != "POLL" || early["action"] != "POLL" || later["tool"] != updatePrepare {
				t.Fatal(count, n, early, later)
			}
		} else {
			for _, step := range []nextstep.Object{n, early, later} {
				if step["reasonCode"] != "UPDATE_RETRIES_EXHAUSTED" || step["action"] != "BLOCKED" {
					t.Fatal(step)
				}
			}
			row["revision"] = float64(2)
			if retry()["tool"] != updatePrepare {
				t.Fatal("new revision blocked")
			}
		}
	}
}
