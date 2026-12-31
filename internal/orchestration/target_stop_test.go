package orchestration

import (
	"encoding/json"
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestClosedTargetStop(t *testing.T) {
	id := uuid.NewString()
	in := Invocation{Resource: ResourceContext{ResourceType: "source", ResourceID: "s", Attributes: map[string]string{"onboardingVersionId": id}}}
	fields := map[string]any{"practiceRef": id, "analysisId": uuid.NewString(), "batchId": strings.Repeat("a", 64), "expectedVersion": 5, "commandKey": uuid.NewString(), "originRevision": 1, "originBasisHash": strings.Repeat("b", 64), "targetStop": "INCOMPATIBLE"}
	check := func(want bool) {
		t.Helper()
		in.Arguments, _ = json.Marshal(fields)
		if validProposalVariant(in, "ouf.row-model.v2") != want {
			t.Fatal("wrong variant")
		}
	}
	check(true)
	for key, value := range map[string]any{"basis": map[string]string{"contract": "ouf.row-model.v2"}, "meaningOffers": []any{}, "sample": "PRIVATE", "practiceRef": uuid.NewString(), "expectedVersion": 0, "originBasisHash": strings.Repeat("A", 64), "targetStop": "ANALYSIS_PROFILE_CHANGED"} {
		old, ok := fields[key]
		fields[key] = value
		check(false)
		if !ok {
			delete(fields, key)
		} else {
			fields[key] = old
		}
	}
}

func TestPrivateDiscoveryAdmission(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_LIVE_CATALOGS_ENABLED", "true")
	t.Setenv("OUF_CSV_EXTERNAL_DISCOVERY_V2_ENABLED", "true")
	in := Invocation{Resource: ResourceContext{ResourceType: "source", ResourceID: "s", Attributes: map[string]string{"onboardingVersionId": "p"}}}
	in.Arguments = []byte(`{"practiceRef":"p","analysisId":"a","batchId":"b","expectedVersion":2,"commandKey":"c","discoveryUpdate":{"contract":"ouf.csv.discovery-update.v1"}}`)
	if !PrivateProposal(in.Arguments) || validBoundProposal(t.Context(), in, "") {
		t.Fatal("unbound update")
	}
	ctx := WithDiscoveryUpdate(t.Context(), in.Arguments)
	in.Arguments = append(in.Arguments[:len(in.Arguments)-1], []byte(`,"basis":{"contract":"ouf.row-model.v2"}}`)...)
	if validBoundProposal(ctx, in, "ouf.row-model.v2") || validBoundProposal(WithDiscoveryUpdate(t.Context(), in.Arguments), in, "ouf.row-model.v2") {
		t.Fatal("mixed update")
	}
}
