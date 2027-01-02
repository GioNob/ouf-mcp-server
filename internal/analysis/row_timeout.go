package analysis

import (
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Gateway tools/owner_timeouts.py plus five seconds for transport.
// These are upper bounds. Neither a mandate nor a proof is renewed here.
const (
	PracticeTimeout      = manifest.PracticeTimeout
	AssessmentTimeout    = manifest.AssessmentTimeout
	csvDispatchLease     = PracticeTimeout + time.Second
	TableAssessmentLease = batchCallTime + AssessmentTimeout + 10*time.Second
)
