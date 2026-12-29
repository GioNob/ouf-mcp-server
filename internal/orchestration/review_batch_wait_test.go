package orchestration

import (
	"encoding/json"
	"testing"
)

func TestCSVHeaderPollRead(t *testing.T) {
	const pair = `"assetId":"11111111-1111-4111-8111-111111111111","profileId":"22222222-2222-4222-8222-222222222222"`
	for _, tc := range []struct {
		args           string
		internal, want bool
	}{
		{"{" + pair + "}", true, true},
		{"{" + pair + "}", false, false},
		{"{" + pair + `,"view":"COLUMNS"}`, true, false},
		{`{"profileId":"22222222-2222-4222-8222-222222222222"}`, true, false},
		{`{"assetId":"invalid","profileId":"22222222-2222-4222-8222-222222222222"}`, true, false},
	} {
		in := Invocation{CapabilityID: "ouf.managed-source.preview", OperationClass: "READ", Arguments: json.RawMessage(tc.args), InternalWaitRead: tc.internal}
		if isPollRead(in) != tc.want {
			t.Fatal(tc)
		}
	}
}

func TestReviewBatchPollRead(t *testing.T) {
	for _, tc := range []struct {
		class, args string
		internal    bool
		want        bool
	}{
		{"READ", `{"reviewBatchId":"11111111-1111-4111-8111-111111111111","expectedVersion":"v"}`, true, true},
		{"READ", `{"reviewBatchId":"11111111-1111-4111-8111-111111111111"}`, false, false},
		{"READ", `{"reviewBatchId":"invalid"}`, true, false},
		{"READ", `{"commandKey":"single-receipt"}`, true, true},
		{"READ", `{"reviewContextRef":"context"}`, true, false},
		{"COMMAND", `{"reviewBatchId":"11111111-1111-4111-8111-111111111111"}`, true, false},
	} {
		in := Invocation{CapabilityID: "ouf.semantic.proposal.read", OperationClass: tc.class, Arguments: json.RawMessage(tc.args),
			InternalWaitRead: tc.internal, BudgetProfile: ReviewBatchReadBudgetProfile}
		if got := isPollRead(in); got != tc.want {
			t.Fatalf("%s %s: poll read = %t", tc.class, tc.args, got)
		}
	}
}
