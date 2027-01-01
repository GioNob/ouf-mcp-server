package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Only codes from the embedded manifest or private server routes may leave MCP.
var admissionCapabilities = sync.OnceValue(func() map[string]bool {
	known := map[string]bool{
		"ouf.wait": true, "ouf.onboarding.row-model.pin.read": true,
		orchestration.HandoffIssueCapability: true,
	}
	if snapshot, err := manifest.Load(); err == nil {
		for _, c := range snapshot.Capabilities {
			known[c.CapabilityID] = true
		}
	}
	return known
})

type admissionRefusal struct {
	reason, dimension string
	// -1 denotes a clock/lock refusal before the counters could be read.
	reserved, consumed, maximum, requested, debt int64
	blocking                                     int
}

// Suppress repeats across worker turns on this store. Keep only digests for
// the current minute. Correlation and admission keys change on every poll.
type refusalLog struct {
	sync.Mutex
	until time.Time
	seen  map[[32]byte]bool
}

func (s *Store) logRefusal(ctx context.Context, in orchestration.AdmissionRequest, now, end time.Time, r admissionRefusal) {
	capability, profile, origin := in.CapabilityID, in.BudgetProfile, "AGENT"
	if !admissionCapabilities()[capability] {
		capability = "UNKNOWN"
	}
	switch profile {
	case "":
		profile = "ORDINARY"
	case orchestration.CSVControlBudgetProfile, orchestration.SemanticReadBudgetProfile,
		orchestration.SemanticAssessmentBudgetProfile, orchestration.ReviewBatchReadBudgetProfile,
		orchestration.DiscoveryBudgetProfile, orchestration.OperationalControlBudgetProfile,
		orchestration.ManagedSchemaBudgetProfile, orchestration.BatchSummaryBudgetProfile:
	default:
		profile = "UNKNOWN"
	}
	if in.InternalControl || in.ServerCheck || in.InternalWaitRead || in.BatchDiscovery || in.RowOperation != 0 {
		origin = "INTERNAL"
	}
	group := ""
	if r.dimension == "EQUIVALENT_ATTEMPTS" {
		group = in.SemanticFingerprint
	}
	data, _ := json.Marshal([]string{in.Identity.ServicePrincipalID, in.Identity.PrincipalID, in.Identity.TenantID,
		in.ManifestChecksum, capability, profile, origin, r.reason, r.dimension, group})
	key := sha256.Sum256(data)
	log := &s.refusals
	log.Lock()
	if log.seen == nil || !now.Before(log.until) {
		log.until = now.Truncate(time.Minute).Add(time.Minute)
		log.seen = make(map[[32]byte]bool)
	}
	seen := log.seen[key]
	log.seen[key] = true
	log.Unlock()
	if !seen {
		slog.WarnContext(ctx, "ADMISSION_REFUSED", "capability", capability, "profile", profile,
			"origin", origin, "reason", r.reason, "dimension", r.dimension, "reserved", r.reserved,
			"consumed", r.consumed, "requested", r.requested, "debt", r.debt, "blocking", r.blocking,
			"maximum", r.maximum, "windowEnd", end.UTC())
	}
}
