package analysis

import "time"

// Gateway tools/owner_timeouts.py plus five seconds for transport.
// These are upper bounds. Neither a mandate nor a proof is renewed here.
const (
	PracticeTimeout      = (35 + 5) * time.Second
	AssessmentTimeout    = (50 + 5) * time.Second
	csvDispatchLease     = PracticeTimeout + time.Second
	TableAssessmentLease = AssessmentTimeout + 10*time.Second
)
