package analysis

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func reviewFixture(t *testing.T) (TableDraft, []TableReviewItem, CSVReading) {
	t.Helper()
	d, items, r := csvFixture(t)
	d.Start.CSV.MeaningReview = true
	d.Start.CSV.Pin.AccessPolicyRef = testPolicy
	p := newPipeline(d, time.Now())
	p.Stage = 8
	d.RowClass.Pipeline = p
	for n := 1; n <= 2; n++ {
		item := &items[n]
		s := &csvColumnSearch{Stage: 8, Reached: 4, Intent: csvIntent(*item)}
		p.Columns[n] = s
		for k, link := range []string{"", "urn:place:in"} {
			c := pipelineName(p.Root, link, uuid.NewString())
			c.Origin = TableCandidateRef{TermRef: uuid.NewString()}
			pub := &PublishedMatch{SemanticID: c.TermRef, RevisionID: c.Origin.TermRef, SemanticVersion: "1", PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
			c.Published = publicationJSON(*pub)
			item.Search.Sources = append(item.Search.Sources, TableWorkOption{TermRef: c.TermRef, Publication: pub})
			s.addFit(c, []string{"Diretta", "Collegata"}[k], nil)
		}
		item.Disposition = s.disposition(*item)
	}
	return d, items, r
}

func TestMeaningOffersParity(t *testing.T) {
	d, items, r := reviewFixture(t)
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !rev.validOffers() || rev.MeaningReview.Confirmed != 0 || rev.MeaningReview.Settled {
		t.Fatal("unconfirmed")
	}
	a := rev.MeaningOffers
	if len(a.Columns) != 3 || a.Columns[0].Use != "KEY" || len(a.Columns[0].Options) != 1 || len(a.Columns[1].Options) != 2 || len(a.Columns[2].Options) != 2 {
		t.Fatal("coverage")
	}
	plan := previewObject(rev.Basis)["plan"].(csvObject)
	leaves := plan["leaves"].([]any)
	if !reflect.DeepEqual(leaves[1], previewObject(a.Columns[1].Options[0].Leaf)) || !reflect.DeepEqual(leaves[2], previewObject(a.Columns[2].Options[1].Leaf)) {
		t.Fatal("conflicting provisional plan")
	}
	pathHash, _ := rowHash([]any{[]any{"urn:place:in", "urn:atlas:Town"}})
	for n := 1; n <= 2; n++ {
		for k, option := range a.Columns[n].Options {
			control := slices.Clone(items)
			control[3-n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: provisionalReason}
			v := items[n].Disposition
			selected, ok := v.ChooseMeaning(items[n].Search, nil, TableChange{Action: "ADOPT", AssessRef: v.MeaningOptions[k].AssessRef, Reason: provisionalReason}, time.Now())
			if !ok {
				t.Fatal("legacy selection")
			}
			control[n].Disposition = selected
			reading := r
			if err = reading.applyCSVPaths(control); err != nil {
				t.Fatal(err)
			}
			d.Start.CSV.MeaningReview = false
			baseline, e := BuildCSV(d, control, reading, nil)
			if e != nil {
				t.Fatal(e)
			}
			doc := previewObject(baseline.Basis)
			expected := doc["plan"].(csvObject)
			leaf := expected["leaves"].([]any)[n].(csvObject)
			if k == 1 {
				name := "n-" + pathHash[7:31]
				expected["nodes"].([]any)[0].(csvObject)["id"] = name
				propertyTarget(leaf)["node"] = name
			}
			h, _ := rowHash(csvObject{"leaf": leaf, "nodes": expected["nodes"], "evidence": doc["evidence"].([]any)[1:]})
			if h != option.OptionID {
				t.Fatalf("different piece at %d/%d", n, k)
			}
		}
	}
	if _, ok := rev.proposal(d.Start)["meaningOffers"]; ok {
		t.Fatal("disabled offer")
	}
	d.Start.CSV.MeaningReview = true
	if rev.proposal(d.Start)["meaningOffers"] == nil {
		t.Fatal("proposal missing alternatives")
	}
}

func TestMeaningReviewLimits(t *testing.T) {
	d, items, r := reviewFixture(t)
	d.RowClass.Pipeline.Columns[1].Truncated = true
	d.RowClass.Pipeline.Columns[2].Fits = nil
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	a := rev.MeaningOffers
	if a.Columns[1].Complete || a.Columns[2].State != "EMPTY" || len(a.Columns[2].Options) != 0 {
		t.Fatal("search state")
	}
	o := a.Columns[1].Options[0]
	for n := 3; n < 360; n++ {
		a.Columns = append(a.Columns, meaningColumn{Ordinal: n, Use: "VALUE", State: "READY", Complete: true, Options: []meaningOption{o, o, o, o, o}})
	}
	if err = a.bound(nil); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(a)
	if len(raw) > 1<<20 || a.Columns[len(a.Columns)-1].Complete || len(a.Columns[0].Options) != 1 {
		t.Fatal("unbounded")
	}
}

func TestMeaningChangeRestart(t *testing.T) {
	d, items, r := reviewFixture(t)
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.Delivery, rev.State, rev.OwnerVersion, rev.Receipt = CSVReceived, "IN_REVIEW", 4, uuid.NewString()
	pin := d.Start.CSV.Pin
	offers := rev.MeaningOffers
	doc := previewObject(rev.Basis)
	plan := doc["plan"].(csvObject)
	leaves := plan["leaves"].([]any)
	doc["revision"] = json.Number("2")
	opt := offers.Columns[1].Options[1]
	leaves[1] = previewObject(opt.Leaf)
	leaves[1].(csvObject)["dataAccessLabel"], leaves[1].(csvObject)["accessReason"] = "OPEN", csvOpenReason
	leaves[2] = csvObject{"action": "EXCLUDE", "verdict": "ABSTAIN", "field": items[2].Name, "reason": "Esclusa dalla persona.", "dataAccessLabel": "RESTRICTED", "accessReason": csvRestrictedReason, "policyRef": csvAccessPolicy, "alternatives": []any{}, "dependsOn": []any{}, "evidenceRefs": []any{"file"}}
	doc["evidence"] = []any{doc["evidence"].([]any)[0], previewObject(opt.Evidence[0])}
	change := csvMeaningChange{OriginRevision: 1, OriginBasisHash: rev.BasisHash, Revision: 2, Columns: []meaningSelection{{new(0), "KEEP", "", new(false)}, {new(1), "SELECT", opt.OptionID, new(true)}, {new(2), "EXCLUDE", "", new(false)}}}
	body := func(m csvMeaningChange, doc csvObject) []byte {
		m.Basis, _ = json.Marshal(doc)
		m.BasisHash, _ = rowHash(doc)
		raw, _ := json.Marshal(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "revision": m.Revision, "basisHash": m.BasisHash, "state": "VERIFYING", "meaningChange": m, "version": 5, "lockVersion": 5, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")})
		return raw
	}
	raw := body(change, doc)
	wrong := change
	wrong.Columns = slices.Clone(change.Columns)
	wrong.Columns[1].OptionID = offers.Columns[1].Options[0].OptionID
	trial := rev
	if trial.review(pin, body(wrong, doc)) == nil {
		t.Fatal("unoffered pairing")
	}
	badHash := previewObject(raw)
	badHash["meaningChange"].(csvObject)["basisHash"] = rev.BasisHash
	badHash["basisHash"] = rev.BasisHash
	badRaw, _ := json.Marshal(badHash)
	if trial.review(pin, badRaw) == nil {
		t.Fatal("unverified owner digest")
	}
	for _, tamper := range []func(csvObject){
		func(d csvObject) { d["tenant"] = "altered" },
		func(d csvObject) { d["plan"].(csvObject)["grain"] = "altered" },
		func(d csvObject) { d["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)["reader"] = "OTHER" },
		func(d csvObject) { d["plan"].(csvObject)["nodes"] = []any{} },
		func(d csvObject) { d["evidence"].([]any)[1].(csvObject)["ref"] = "altered" },
	} {
		b, _ := json.Marshal(doc)
		bad := previewObject(b)
		tamper(bad)
		trial := rev
		if trial.review(pin, body(change, bad)) == nil {
			t.Fatal("accepted altered basis")
		}
	}
	next := rev
	if err = next.review(pin, raw); err != nil {
		t.Fatal(err)
	}
	next.Serial++
	if !CSVCanSave(&rev, &rev, next) {
		t.Fatal("fence")
	}
	heldChange(t, rev, pin, raw)
	var restart CSVRevision
	saved, _ := json.Marshal(next)
	if json.Unmarshal(saved, &restart) != nil || restart.review(pin, raw) != nil || Digest(restart) != Digest(next) {
		t.Fatal("restart or double read")
	}
	// The new card can be ready before the first read after a restart.
	ready := previewObject(raw)
	ready["state"], ready["version"], ready["lockVersion"], ready["receiptRef"] = "IN_REVIEW", 6, 6, uuid.NewString()
	ready["meaningReview"] = CSVMeaningProgress{3, 3, true}
	event, _ := json.Marshal(ready)
	seen := restart
	seen.Serial++
	if seen.review(pin, event) != errCSVAttestation {
		t.Fatal("missing attestation")
	}
	result := previewObject(rowV2Fixture(t, "esempi/liste"))["result"].(csvObject)
	delete(result, "approval")
	planHash, _ := rowHash(plan)
	result["binding"] = csvObject{"basisHash": seen.BasisHash, "planHash": planHash, "profileHash": pin.ProfileHash}
	verified := previewObject(seen.Basis)
	verified["result"] = result
	model, _ := json.Marshal(csvObject{"analysisId": d.Start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": 6, "next": ready["next"], "model": verified, "evidenceVerified": true, "verifiedReceiptRef": ready["receiptRef"], "verifiedCatalog": pin.Catalog})
	if err := seen.verified(d.Start, model); err != nil {
		t.Fatal("model", err)
	}
	if err := seen.reviewProgress(pin, event, true); err != nil || seen.State != "IN_REVIEW" || !seen.MeaningReview.Settled || !restart.CanAdvance(seen) {
		t.Fatal("verified card", err)
	}
	if err := seen.review(pin, event); err != nil {
		t.Fatal("card read twice", err)
	}
	if CSVCanSave(&restart, &rev, next) {
		t.Fatal("stale worker")
	}
	change.Revision = 1
	if restart.review(pin, body(change, doc)) == nil {
		t.Fatal("stale response")
	}
	restart.MeaningOffersHash = strings.Repeat("0", 64)
	if restart.review(pin, raw) == nil {
		t.Fatal("offer integrity")
	}
}

func TestMeaningReviewProgress(t *testing.T) {
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "")
	if MeaningReviewEnabled() {
		t.Fatal("not opt-in")
	}
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "true")
	if !MeaningReviewEnabled() {
		t.Fatal("not enabled")
	}
	d, items, reading := reviewFixture(t)
	r, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.State, r.Delivery, r.OwnerVersion, r.Receipt = "IN_REVIEW", CSVReceived, 3, uuid.NewString()
	p := d.Start.CSV.Pin
	for _, count := range []int{1, 3} {
		progress := CSVMeaningProgress{3, count, count == 3}
		v := r.OwnerVersion + 1
		body, _ := json.Marshal(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": r.Revision, "basisHash": r.BasisHash, "state": r.State, "meaningReview": progress, "version": v, "lockVersion": v, "receiptRef": r.Receipt, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")})
		next := r
		next.Serial++
		if err = next.review(p, body); err != nil || next.Meaning != nil || next.Revision != 1 || *next.MeaningReview != progress || !CSVCanSave(&r, &r, next) {
			t.Fatal("changed unchanged plan", err)
		}
		r = next
	}
}

func TestMeaningReviewKeyRequired(t *testing.T) {
	d, items, r := reviewFixture(t)
	items[0].Disposition = TableDisposition{Kind: "OPEN"}
	_, err := BuildCSV(d, items, r, nil)
	if key, ok := err.(*CSVKeyPropertyError); !ok || key.Ordinal != 0 {
		t.Fatal("key clarification", err)
	}
}
