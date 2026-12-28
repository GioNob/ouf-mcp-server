package attemptledger

import "github.com/GioNob/ouf-mcp-server/internal/orchestration"

// Cases is shared by the transition table, live workers and the kernel.
// Expected outcomes are independent of DecideAttempt.
var Cases = []struct {
	Code            string
	Status          int
	After           string
	Wait, Uncertain bool
}{
	{"OWNER_REQUEST_FAILED", 503, "", true, true},
	{"OWNER_REQUEST_FAILED", 503, "20", true, true},
	{"ANALYSIS_CLOCK_UNVERIFIED", 503, "20", true, true},
	{"OWNER_REQUEST_FAILED", 503, "invalid", false, true},
	{"ANALYSIS_AUTHORIZATION_TLS_UNVERIFIED", 502, "20", false, true},
	{"ANALYSIS_AUTHORIZATION_RESPONSE_INVALID", 502, "20", false, true},
	{"ANALYSIS_CONFIGURATION_INVALID", 502, "", false, true},
	{"SERVICE_CREDENTIAL_REJECTED", 401, "", false, false},
	{"ROW_STALE_VERSION", 409, "", false, false},
	{"ACCESS_DENIED", 403, "", false, false},
	{"RATE_LIMITED", 429, "20", true, false},
}

func Response(status int, code, after string) orchestration.GatewayResponse {
	return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: code}, RetryAfter: after}
}
