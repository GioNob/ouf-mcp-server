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
