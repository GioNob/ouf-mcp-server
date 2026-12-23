package analysis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestMeaningRefreshReview(t *testing.T) {
	d, items, reading := reviewFixture(t)
	origin, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	origin.Delivery, origin.State, origin.OwnerVersion, origin.Receipt = CSVReceived, "IN_REVIEW", 4, uuid.NewString()
	p := d.Start.CSV.Pin
	opts := origin.MeaningOffers.Columns
	retired := []any{csvObject{"ordinal": 2, "optionIds": []string{opts[2].Options[1].OptionID}}}
	event := func(rev int, lost []any, count int, edit func(csvObject)) []byte {
		doc := previewObject(origin.Basis)
		doc["revision"] = rev
		if len(lost) > 0 {
			plan := doc["plan"].(csvObject)
			plan["leaves"].([]any)[2] = csvObject{"action": "EXCLUDE", "verdict": "ABSTAIN", "field": items[2].Name, "reason": "Significato da verificare nel catalogo corrente.", "dataAccessLabel": "RESTRICTED", "accessReason": csvRestrictedReason, "policyRef": csvAccessPolicy, "alternatives": []any{}, "dependsOn": []any{}, "evidenceRefs": []any{"file"}}
			plan["nodes"] = []any{}
			doc["evidence"] = []any{doc["evidence"].([]any)[0], previewObject(opts[1].Options[0].Evidence[0])}
		}
		if edit != nil {
			edit(doc)
		}
		raw, _ := json.Marshal(doc)
		h, _ := rowHash(previewObject(raw))
		m := csvObject{"originRevision": 1, "originBasisHash": origin.BasisHash, "revision": rev, "basisHash": h, "basis": doc, "retired": lost}
		out, _ := json.Marshal(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": rev, "basisHash": h, "state": "VERIFYING", "meaningRefresh": m, "meaningReview": CSVMeaningProgress{3, count, false}, "version": rev + 3, "lockVersion": rev + 3, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")})
		return out
	}
	first := event(2, []any{}, 0, nil)
	second := event(3, retired, 1, nil)
	disabled := origin
	disabled.MeaningOffers, disabled.MeaningReview, disabled.MeaningOffersHash = nil, nil, ""
	before := Digest(disabled)
	if disabled.review(p, first) == nil || Digest(disabled) != before {
		t.Fatal("disabled review adopted refresh")
	}
	prev := origin
	for i, raw := range [][]byte{first, second} {
		next := prev
		next.Serial++
		if err := next.review(p, raw); err != nil {
			t.Fatal(i, err)
		}
		if next.State != "VERIFYING" || next.Receipt != "" || next.MeaningReview.Confirmed != i || next.Meaning.OriginBasisHash != origin.BasisHash || len(next.Meaning.PreviousReceipts) != 1 || next.Meaning.PreviousReceipts[0] != origin.Receipt || !CSVCanSave(&prev, &prev, next) {
			t.Fatal("checkpoint", i)
		}
		bad := next
		bad.ReviewURL = "https://review.invalid/old"
		if CSVCanSave(&prev, &prev, bad) {
			t.Fatal("old card still active")
		}
		saved, _ := json.Marshal(next)
		var restart CSVRevision
		if json.Unmarshal(saved, &restart) != nil || restart.review(p, raw) != nil || Digest(restart) != Digest(next) {
			t.Fatal("restart", i)
		}
		prev = restart
	}
	if prev.review(p, first) == nil {
		t.Fatal("stale")
	}
	skipped := origin
	if skipped.review(p, second) != nil || skipped.BasisHash != prev.BasisHash {
		t.Fatal("lost response")
	}
	for _, edit := range []func(csvObject){
		func(doc csvObject) { doc["tenant"] = "changed" },
		func(doc csvObject) { doc["plan"].(csvObject)["change"] = nil },
		func(doc csvObject) { doc["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)["reason"] = "changed" },
		func(doc csvObject) { doc["plan"].(csvObject)["nodes"] = []any{} },
		func(doc csvObject) { doc["evidence"].([]any)[1].(csvObject)["ref"] = "changed" },
	} {
		trial := origin
		if trial.review(p, event(2, []any{}, 0, edit)) == nil {
			t.Fatal("altered basis")
		}
	}
	for _, edit := range []func(csvObject, csvObject){
		func(b, m csvObject) { b["meaningChange"] = m },
		func(b, m csvObject) { m["extra"] = true },
		func(b, m csvObject) { m["retired"].([]any)[0].(csvObject)["extra"] = 1 },
		func(b, m csvObject) { m["retired"] = nil },
		func(b, m csvObject) { b["basisHash"], m["basisHash"] = origin.BasisHash, origin.BasisHash },
		func(b, m csvObject) { m["originBasisHash"] = m["basisHash"] },
		func(b, m csvObject) { m["retired"] = []any{} },
		func(b, m csvObject) {
			m["retired"] = []any{csvObject{"ordinal": 2, "optionIds": []string{opts[1].Options[0].OptionID}}}
		},
	} {
		b := previewObject(second)
		edit(b, b["meaningRefresh"].(csvObject))
		raw, _ := json.Marshal(b)
		trial := origin
		if trial.review(p, raw) == nil {
			t.Fatal("invalid refresh")
		}
	}
	// A further refresh is still compared with the proposal, even when
	// the previous provisional plan had removed a node and its proof.
	later := prev
	later.Serial++
	if err := later.review(p, event(4, []any{}, 1, nil)); err != nil || !prev.CanAdvance(later) {
		t.Fatal("original proposal", err)
	}
	for _, useRetired := range []bool{true, false} {
		b := previewObject(event(5, []any{}, 3, nil))
		m := b["meaningRefresh"].(csvObject)
		delete(b, "meaningRefresh")
		delete(m, "retired")
		b["meaningChange"] = m
		choices := []meaningSelection{{new(0), "KEEP", "", new(false)}, {new(1), "SELECT", opts[1].Options[0].OptionID, new(false)}, {new(2), "SELECT", opts[2].Options[1].OptionID, new(false)}}
		if !useRetired {
			doc := previewObject(prev.Basis)
			doc["revision"] = json.Number("5")
			doc["plan"].(csvObject)["leaves"].([]any)[2].(csvObject)["reason"] = "Scelta della persona."
			h, _ := rowHash(doc)
			m["basis"], m["basisHash"], b["basisHash"] = doc, h, h
			choices[2] = meaningSelection{new(2), "EXCLUDE", "", new(false)}
		}
		m["columns"] = choices
		raw, _ := json.Marshal(b)
		if useRetired && later.review(p, raw) == nil {
			t.Fatal("restored a previously withdrawn option")
		}
		trial := prev
		trial.Serial++
		err := trial.review(p, raw)
		if useRetired && err == nil || !useRetired && (err != nil || !prev.CanAdvance(trial)) {
			t.Fatal("selection", useRetired, err)
		}
	}
}
