package analysis

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// The counts are optional and closed: whatever the owner sends, the load is
// visible and only counts are kept.
func TestCSVOutcomeOfTheOwner(t *testing.T) {
	d, items, reading := csvFixture(t)
	built, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	built.State, built.Receipt = "DELIVERED", uuid.NewString()
	p := d.Start.CSV.Pin
	for name, tc := range map[string]struct {
		counts csvObject
		want   *CSVOutcome
	}{
		"older owner": {nil, nil},
		"zero":        {csvObject{"excluded": 0, "unreadable": 0, "pendingSummary": csvObject{"codes": 0}}, nil},
		"anomalies":   {csvObject{"anomalies": 9, "represented": 300, "message": "celle illeggibili lasciate vuote: 9."}, nil},
		"unreadable":  {csvObject{"unreadable": 2}, &CSVOutcome{Unreadable: 2}},
		"all":         {csvObject{"excluded": 1, "unreadable": 2, "pendingSummary": csvObject{"codes": 3, "occurrences": 9}}, &CSVOutcome{1, 2, 3}},
		"partly bad":  {csvObject{"excluded": "PRIVATE", "unreadable": 2, "pendingSummary": "PRIVATE"}, &CSVOutcome{Unreadable: 2}},
		"no counts":   {csvObject{"excluded": -1, "unreadable": 1.5, "pendingSummary": csvObject{"codes": 1e12}}, nil},
	} {
		body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": built.Revision, "basisHash": built.BasisHash, "receiptRef": built.Receipt, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"},
			"version": built.OwnerVersion + 1, "lockVersion": built.OwnerVersion + 1, "state": "VISIBLE", "publicationRef": uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64), "canonicalType": "MOD"}
		for k, v := range tc.counts {
			body[k] = v
		}
		raw, _ := json.Marshal(body)
		rev := built
		if err := rev.review(p, raw); err != nil || rev.State != "VISIBLE" || !built.CanAdvance(rev) {
			t.Fatal(name, err, rev.State)
		}
		saved, _ := json.Marshal(rev)
		var back CSVRevision
		if json.Unmarshal(saved, &back) != nil || strings.Contains(string(saved), "PRIVATE") || strings.Contains(string(saved), "Outcome\":{") != (tc.want != nil) {
			t.Fatal(name, "checkpoint")
		}
		if (back.Outcome == nil) != (tc.want == nil) || tc.want != nil && *back.Outcome != *tc.want {
			t.Error(name, back.Outcome)
		}
	}
}
