package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestOwnerCallBounds(t *testing.T) {
	t.Setenv(manifest.CodelistDoubtsSetting, "true")
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range m.Capabilities {
		if c.Owner == "mcp" {
			continue
		}
		var cost struct{ HardMaxElapsedMs int }
		if json.Unmarshal(c.BaseCostEnvelope, &cost) != nil {
			t.Fatal(c.CapabilityID)
		}
		want := 20000
		switch c.CapabilityID {
		case "ouf.source.api.prepare":
			want = 250000
		case "ouf.source.api.collections.read", "ouf.source.api.registration.prepare",
			"ouf.managed-source.file.handoff-issue", "ouf.managed-source.file.upload", "ouf.managed-source.onboarding.read", "ouf.managed-source.onboarding.review.prepare":
			want = 40000
		case "ouf.ingestion.acquisition.read", "urban.acquisition.read":
			want = 30000
		case "ouf.semantic.discovery.assess":
			want = 55000
		}
		if c.OwnerTimeout() != time.Duration(want)*time.Millisecond || cost.HardMaxElapsedMs != want {
			t.Errorf("%s: timeout %s, declared %d ms, want %d ms", c.CapabilityID, c.OwnerTimeout(), cost.HardMaxElapsedMs, want)
		}
	}
	for _, id := range []string{pinRead, csvOpen, csvRead, csvReview, "ouf.source.api.read", "ouf.source.api.prepare"} {
		if manifest.OwnerTimeout(id, true) != 40*time.Second {
			t.Error(id)
		}
	}
	if batchCallTime < 20*time.Second || BatchLease <= batchCallTime || TableAssessmentLease <= 55*time.Second || csvDispatchLease <= 40*time.Second {
		t.Error("short worker budget", batchCallTime, BatchLease)
	}
}
