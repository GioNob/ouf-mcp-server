package kernel

import (
	"context"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type fileReplayStore struct{ statusAdmission }

func (*fileReplayStore) Reserve(_ context.Context, a orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	return orchestration.AdmissionDecision{AttemptID: a.AttemptID, AttemptState: "FAILED", Replay: true, Observation: orchestration.OwnerObservation{At: time.Now(), Status: 422, Code: sentinel, Reason: "OWNER_OBSERVATION"}}, nil
}

func TestFileLegacyReplay935(t *testing.T) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sum, _ := snapshot.Checksum()
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}, IdempotencyKey: uuid.NewString()})
	service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: &fileReplayStore{}, FingerprintKey: make([]byte, 32)}
	t.Run("destinations", func(t *testing.T) {
		r, err := service.Call(ctx, orchestration.Invocation{CapabilityID: "ouf.managed-source.onboarding.read", Owner: "onboarding", OperationClass: "READ", RowOperation: orchestration.RowDestinations, Identity: ctx.Value(identityKey{}).(requestIdentity).Identity, ManifestChecksum: sum, Arguments: []byte("{}"), GatewayBindingRef: "test", IdempotencyKey: uuid.NewString(), Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: time.Second, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 65536}})
		if err != nil || !r.Replay || r.Observation.Code != "OWNER_REQUEST_FAILED" {
			t.Fatal("unfiltered destination replay", r.Observation.Code, err)
		}
	})
	for _, c := range snapshot.Capabilities {
		if !isSourceRevisionCapability(c.CapabilityID) {
			continue
		}
		t.Run(c.ToolName, func(t *testing.T) {
			for range 2 {
				result, extra, e := invoke(ctx, c, sum, []byte(`{"sourceId":"demo","parentVersionId":"`+unitProfile+`","commandKey":"rev"}`), service, 1, 65536)
				if e != nil || ownerObject(result)["replay"] != true {
					t.Fatal("not a replay", result, e)
				}
				checkFileWire(t, result)
				checkFileWire(t, extra)
			}
		})
	}
}
