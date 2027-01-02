package analysis

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestCSVPublicationProgress(t *testing.T) {
	d, items, reading := csvFixture(t)
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.State = "IN_REVIEW"
	rev.Receipt = uuid.NewString()
	p := d.Start.CSV.Pin
	pub := uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)
	body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": rev.Revision, "basisHash": rev.BasisHash, "receiptRef": rev.Receipt, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}}
	held := rev
	body["version"], body["lockVersion"], body["state"] = rev.OwnerVersion+2, rev.OwnerVersion+2, "HELD"
	paused, _ := json.Marshal(body)
	if err := held.review(p, paused); err != nil || !rev.CanAdvance(held) || held.State != "HELD" {
		t.Error("missed intermediate states", err)
	}
	body["state"] = "APPROVED"
	resumed, _ := json.Marshal(body)
	before := held
	if err := held.review(p, resumed); err != nil || !before.CanAdvance(held) {
		t.Error("held cannot resume", err)
	}
	body["state"] = "BLOCKED"
	stopped, _ := json.Marshal(body)
	if err := held.review(p, stopped); err != nil || CSVEditable(held.State) {
		t.Error("execution block reopened", err)
	}
	for _, state := range []string{"APPROVED", "CANDIDATE_FROZEN", "RESERVED", "COMPATIBLE", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED", "VISIBLE"} {
		if state == "PUBLISHED" {
			body["publicationRef"], body["canonicalType"] = pub, "MOD"
		}
		body["version"], body["lockVersion"], body["state"] = rev.OwnerVersion+1, rev.OwnerVersion+1, state
		raw, _ := json.Marshal(body)
		prev := rev
		if err := rev.review(p, raw); err != nil || !prev.CanAdvance(rev) || rev.State != state {
			t.Fatal(state, err)
		}
		raw, _ = json.Marshal(rev)
		rev = CSVRevision{}
		if json.Unmarshal(raw, &rev) != nil {
			t.Fatal("resume")
		}
	}
	body["version"], body["lockVersion"] = rev.OwnerVersion+1, rev.OwnerVersion+1
	latest, _ := json.Marshal(body)
	fresh := rev
	if err := fresh.review(p, latest); err != nil || !rev.CanAdvance(fresh) {
		t.Error("updated visible checkpoint", err)
	}
	for k, v := range (csvObject{"publicationRef": "other", "sourceId": "other", "canonicalType": "changed", "state": "APPROVED", "receiptRef": uuid.NewString()}) {
		old := body[k]
		body[k] = v
		raw, _ := json.Marshal(body)
		if rev.review(p, raw) == nil {
			t.Fatal("drift", k)
		}
		body[k] = old
	}
}
