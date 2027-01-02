package orchestration

import (
	"testing"
	"time"
)

func TestSourceAPIHTTPFallback(t *testing.T) {
	for _, tc := range []struct {
		status             int
		code               string
		transient, receipt bool
	}{
		{408, "", true, true}, {425, "OWNER_REQUEST_FAILED", true, true}, {429, "", true, true}, {502, "BAD_GATEWAY", true, true}, {503, "", true, true}, {504, "UNRECOGNIZED", true, true},
		{400, "", false, false}, {404, "", false, false}, {409, "ROW_STALE_VERSION", false, false}, {502, "SOURCE_CREDENTIAL_REJECTED", false, false},
		{502, "SOURCE_RESPONSE_TOO_LARGE", false, false}, {502, "SOURCE_RESPONSE_INVALID", false, false},
		{503, "ONB_API_SCHEMA_UNREADABLE", false, false}, {429, "SOURCE_RATE_LIMITED", true, false}, {503, "SOURCE_UNAVAILABLE", true, false},
	} {
		p := &Problem{Status: tc.status, Code: tc.code}
		if SourceAPITransient(p) != tc.transient || sourceAPIReceiptUncertain(GatewayResponse{Status: tc.status, Problem: p}) != tc.receipt {
			t.Fatalf("incorrect fallback for %d %q", tc.status, tc.code)
		}
	}
}

func TestSourceAPIProxyBodyPreservesRetryAfter(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for _, raw := range []string{"", "<html>unavailable</html>", `"unavailable"`, `{"code":"PROXY_OFFLINE"}`} {
		b := SourceAPIReadBudget{Attempts: 1, Deadline: now.Add(time.Hour)}
		b.Schedule(now, time.Second, &Problem{Status: 503, RetryAfter: "45"}, []byte(raw))
		if b.Exhausted || b.Code != "SOURCE_UNAVAILABLE" || !b.NotBefore.Equal(now.Add(45*time.Second)) {
			t.Fatal("lost proxy delay", b)
		}
	}
}

func TestSourceAPIReadScheduleIncludesAttemptDuration(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		attempt   int
		remaining time.Duration
		exhausted bool
	}{
		{127, 24 * time.Hour, false}, {128, 24 * time.Hour, false}, {1, 30 * time.Second, false},
	} {
		b := SourceAPIReadBudget{Attempts: tc.attempt, Deadline: now.Add(tc.remaining)}
		b.Schedule(now, 10*time.Second, &Problem{Status: 503, RetryAfter: "23"}, nil)
		if b.Exhausted != tc.exhausted || b.NotBefore.Before(now.Add(23*time.Second)) {
			t.Fatal(b)
		}
	}
}
