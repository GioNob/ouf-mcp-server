package manifest

import "time"

// Caller budgets include five seconds beyond the Gateway read deadline.
// A parent context and the signed authority can only shorten a call.
const (
	GatewayTimeout    = 250 * time.Second
	StandardTimeout   = 20 * time.Second
	PracticeTimeout   = 40 * time.Second
	AssessmentTimeout = 55 * time.Second
)

// OwnerTimeout covers the public and internal dispatch catalogue. The CSV
// workflow uses the practice route for creation and the row API as well.
// Unknown bindings have no budget.
func OwnerTimeout(id string, practice bool) time.Duration {
	switch id {
	case "ouf.source.api.prepare":
		if practice {
			return PracticeTimeout
		}
		return GatewayTimeout
	case "ouf.managed-source.onboarding.create", "ouf.source.api.read":
		if practice {
			return PracticeTimeout
		}
		return StandardTimeout
	case "ouf.source.api.collections.read", "ouf.source.api.registration.prepare",
		"ouf.managed-source.file.upload", "ouf.managed-source.file.handoff-issue",
		"ouf.onboarding.row-model.pin.read", "ouf.managed-source.onboarding.read", "ouf.managed-source.onboarding.review.prepare":
		return PracticeTimeout
	case "ouf.semantic.discovery.assess":
		return AssessmentTimeout
	case "ouf.ingestion.acquisition.read", "urban.acquisition.read":
		return 30 * time.Second
	case "ouf.managed-source.file.profile", "ouf.managed-source.preview",
		"ouf.onboarding.revision.prepare", "ouf.onboarding.revision.read",
		"ouf.semantic.search", "ouf.semantic.search.batch", "ouf.semantic.consultation.read",
		"ouf.semantic.discovery", "ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates", "ouf.semantic.discovery.row-classes",
		"ouf.semantic.discovery.adopt", "ouf.semantic.propose", "ouf.semantic.review.prepare", "ouf.semantic.approval.request", "ouf.semantic.proposal.read",
		"urban.object.search", "urban.object.related_search", "codelist.doubt.count", "urban.merge.confirm",
		"ouf.ingestion.status", "ouf.ingestion.history", "ouf.operations.explain",
		"authorization.permissions.read", "authorization.permissions.propose", "authorization.proposal.read",
		"ouf.onboarding.ths-links.ingestion-run-recovery", "ouf.onboarding.ths-links.semantic-review",
		"ouf.source.api.bindings.read",
		"ouf.source.api.collections.select", "ouf.source.api.cadence.set", "ouf.ingestion.delta.read", "ouf.onboarding.schema-notices.read":
		return StandardTimeout
	}
	return 0
}

func (c Capability) OwnerTimeout() time.Duration { return OwnerTimeout(c.CapabilityID, false) }
