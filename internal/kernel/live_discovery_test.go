package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestD2PrivateProjection(t *testing.T) {
	id := "00000000-0000-4000-8000-000000000032"
	candidate := "00000000-0000-4000-8000-000000000036"
	for _, state := range []string{"RUNNING", "SUCCEEDED"} {
		doc := nextstep.Object{"requestId": id, "state": state, "sampleValues": []string{"PRIVATE"}, "searchDiagnostics": "PRIVATE", "description": "PRIVATE", "catalogWaits": nextstep.Object{"catalog-a": "PRIVATE"}, "adoptableCandidateIds": []string{candidate}, "candidates": []any{nextstep.Object{"candidateId": candidate, "providerId": "catalog-a", "providerTrust": "HIGH", "state": "AVAILABLE", "scoreReason": "PRIVATE", "label": "PRIVATE"}}}
		doc["catalogStates"] = nextstep.Object{"catalog-a": "WAITING", "catalog-b": "ANSWERED"}
		doc["missingProviderIds"] = []any{"catalog-a"}
		doc["allowedActions"] = []any{"POLL_DISCOVERY", "LIST_CANDIDATES", "PRIVATE"}
		raw, _ := json.Marshal(doc)
		safe, ok := discoveryForChat(raw, id)
		if !ok || strings.Contains(string(safe), "PRIVATE") || !strings.Contains(string(safe), "HIGH") {
			t.Fatal("projection")
		}
		var obs nextstep.Object
		if json.Unmarshal(safe, &obs) != nil || (len(obs["adoptableCandidateIds"].([]any)) > 0) != (state == "SUCCEEDED") {
			t.Fatal("early adoption")
		}
		if obs["catalogStates"] == nil || obs["missingProviderIds"] == nil || obs["allowedActions"] == nil {
			t.Fatal("provider status lost")
		}
		if _, ok := discoveryForChat(raw, candidate); ok {
			t.Fatal("request binding")
		}
	}
}
