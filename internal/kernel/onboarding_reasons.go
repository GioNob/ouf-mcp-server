package kernel

import (
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const onboardingReasonMeta = "ouf/onboardingReason"

func attachOnboardingReason(out *mcp.CallToolResult, tool, reason string) {
	if out == nil || !out.IsError || reason == "" {
		return
	}
	// File and API projections can carry private owner codes. Only the
	// managed practice exchange identifies new public machine codes.
	if tool != "source.onboarding.read" && tool != "source.onboarding.create" && tool != "source.onboarding.review.prepare" {
		if _, known := nextstep.OnboardingReason(reason); !known {
			return
		}
	}
	if out.Meta == nil {
		out.Meta = mcp.Meta{}
	}
	out.Meta[onboardingReasonMeta] = reason
}

// Only the original Onboarding reply supplies a public code. Cached errors
// and other protocols retain their own closed sets of diagnostics.
func explainOnboarding(reason string, next nextstep.Object) {
	message, known := nextstep.OnboardingReason(reason)
	if message == "" || !known && chatProblemCode(reason) != "OWNER_REQUEST_FAILED" {
		return
	}
	switch next["action"] {
	case "POLL", "CALL_TOOL":
		message += " Ricontrollo da solo."
	case "BLOCKED":
		switch reason {
		case "CSV_SERVICE_WAIT", "ONB_DEPENDENCY_FAILURE", "ONB_PERSISTENCE_FAILURE", "ONB_REVIEW_INTERNAL_ERROR", "ROW_PIN_PENDING":
			message += " Chiedi all’operatore di verificare la pratica."
		}
		message += " Non riparto da solo."
	default:
		return
	}
	next["userMessage"] = message
}
