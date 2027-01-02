package fileprivacy

import (
	"strings"
	"testing"
)

func TestB3DestinationReceipt(t *testing.T) {
	const pending = `{"selectionRef":"00000000-0000-4000-8000-000000000022","state":"PENDING","expiresAt":"2026-12-30T09:15:00Z","destination":null}`
	selected := strings.Replace(pending, "PENDING", "SELECTED", 1)
	for _, good := range []string{pending, strings.Replace(pending, "PENDING", "EXPIRED", 1), strings.Replace(pending, "PENDING", "STALE", 1), strings.Replace(selected, "null", `{"mode":"NEW"}`, 1)} {
		if DestinationSelection([]byte(good)) == nil {
			t.Fatal("valid selection rejected")
		}
	}
	bad := []string{selected, pending + pending, strings.Replace(pending, "null", `{"mode":"NEW"}`, 1), strings.Replace(pending, `,"destination":null`, "", 1), strings.Replace(pending, "selectionRef", "SelectionRef", 1), strings.Replace(pending, "0022", "oops", 1), strings.Replace(pending, "PENDING", "pending", 1), strings.Replace(pending, "{", `{"name":"private",`, 1), strings.Replace(pending, "{", `{"state":"PENDING",`, 1)}
	for _, stamp := range []string{"00+00:00", "00.1234567890Z", "60Z", "00,1Z"} {
		bad = append(bad, strings.Replace(pending, "00Z", stamp, 1))
	}
	for _, d := range []string{`{"mode":"NEW","sourceId":null}`, `{"mode":"NEW","name":"private"}`, `{"mode":"REPLACE"}`, `{"mode":"NEW","mode":"NEW"}`, `{"mode":"ＮＥＷ"}`, `{"mode":1}`} {
		bad = append(bad, strings.Replace(selected, "null", d, 1))
	}
	for _, raw := range bad {
		if DestinationSelection([]byte(raw)) != nil {
			t.Fatal("accepted invalid receipt")
		}
	}
	for _, ref := range []string{"urn:ouf:publication:ABC_1", "legacy.slug", strings.Repeat("a", 512), "B:2_3:1.0-a:sha256:" + strings.Repeat("a", 64)} {
		if !PublicationRef(ref) {
			t.Fatal("lost reference")
		}
	}
}
