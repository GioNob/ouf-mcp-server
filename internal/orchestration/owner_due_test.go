package orchestration

import (
	"net/http"
	"testing"
	"time"
)

func TestDiscoveryObservationSelectorCanonicalizesUUID(t *testing.T) {
	key := make([]byte, 32)
	const request = "abcdef01-2345-4abc-8def-0123456789ab"
	const original = "ABCDEF01-2345-4ABC-8DEF-0123456789AB"
	want := DiscoveryObservationSelector(key, request)
	legacy := observationHMAC(key, "ouf.semantic.discovery.status", map[string]any{"requestId": original})
	for _, capability := range []string{"ouf.semantic.discovery.status", "ouf.semantic.discovery.candidates"} {
		args := []byte(`{"requestId":"` + original + `","includeState":true}`)
		got, historical, canonical := observationReference(key, capability, "READ", args)
		if got == "" || got != want || canonical != request || historical != legacy || historical == got ||
			observationSelector(key, capability, "READ", args) != got {
			t.Fatal(capability, got, historical, canonical)
		}
		if _, _, canonical := observationReference(key, capability, "READ", []byte(`{"requestId":"legacy"}`)); canonical != "" {
			t.Fatal("invalid UUID was used for a plan lookup", canonical)
		}
	}
}

func TestOwnerDueLatestBoundSurvivesReceiptReplay(t *testing.T) {
	start := time.Unix(1800000000, 0).UTC()
	now := start.Add(10 * time.Second)
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	body := map[string]any{
		"completedAt": start.Format(time.RFC3339Nano), "pollAfterSeconds": 40,
		"nextAttemptAt": at(55).Format(time.RFC3339Nano),
		"result":        map[string]any{"retryAfterSeconds": 80, "notBefore": at(60).Format(time.RFC3339Nano)},
	}
	for _, tc := range []struct {
		header string
		floor  time.Time
		want   time.Time
	}{
		{"20", at(70), at(80)}, // Stored relative bound.
		{"85", at(70), at(95)}, // HTTP delta from this response.
		{at(100).Format(http.TimeFormat), at(70), at(100)},
		{"20", at(101), at(101)}, // Local backoff.
	} {
		got, valid := OwnerDue(body, now, tc.floor, tc.header)
		if !valid || !got.Equal(tc.want) {
			t.Fatal(tc, got, valid)
		}
	}
	body["result"] = map[string]any{"recoveryState": "RETRY_WAIT"}
	delete(body, "nextAttemptAt")
	delete(body, "pollAfterSeconds")
	if got, ok := OwnerDue(body, now, time.Time{}, ""); !ok || !got.Equal(at(5)) {
		t.Fatal("receipt fallback restarted on reread", got, ok)
	}
	body["result"] = map[string]any{"next_retry_at": "invalid"}
	if _, ok := OwnerDue(body, now, at(70), "100"); ok {
		t.Fatal("invalid receipt shortened to a known bound")
	}
}

func TestUpdateAttemptSelector(t *testing.T) {
	selector := func(args string) string {
		return observationSelector(make([]byte, 32), UpdatePrepare, "COMMAND", []byte(args))
	}
	first := selector(`{"noticeId":"n","expectedRevision":1,"commandKey":"a"}`)
	if first == "" || first != selector(`{"noticeId":"n","expectedRevision":1,"commandKey":"b"}`) ||
		first == selector(`{"noticeId":"n","expectedRevision":2,"commandKey":"b"}`) ||
		first == selector(`{"noticeId":"m","expectedRevision":1,"commandKey":"b"}`) {
		t.Fatal("attempt history must follow the notice revision across offers")
	}
}
