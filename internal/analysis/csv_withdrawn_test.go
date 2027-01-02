package analysis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

// Once the publication is withdrawn the owner tells nothing of the analysis:
// neither the meanings the person chose on the card nor their count.
func TestWithdrawnPublicationIsTold(t *testing.T) {
	d, items, reading := reviewFixture(t)
	origin, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := d.Start.CSV.Pin
	reply := func(state string, revision int, receipt string, next, more csvObject) []byte {
		b := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": revision, "basisHash": Digest("card"), "state": state, "version": 9, "lockVersion": 9, "receiptRef": receipt, "next": next}
		for k, v := range more {
			b[k] = v
		}
		raw, _ := json.Marshal(b)
		return raw
	}
	step := func(action, code, message string) csvObject {
		return csvObject{"contract": "ouf.next-step.v1", "action": action, "actor": "HUMAN_THS", "alternatives": []any{}, "reasonCode": code, "userMessage": message}
	}
	for name, changed := range map[string]bool{"as proposed": false, "changed on the card": true} {
		visible := origin
		visible.Delivery, visible.State, visible.OwnerVersion, visible.Receipt = CSVReceived, "VISIBLE", 8, uuid.NewString()
		visible.PublicationRef, visible.CanonicalType = p.PracticeRef+":1:sha256:"+Digest("bundle"), "CSV_TYPE"
		revision := 1
		if changed {
			visible.Meaning = &csvMeaningHistory{OriginBasis: origin.Basis, OriginRevision: 1, OriginBasisHash: origin.BasisHash}
			revision = 2
		}
		for _, stop := range []struct {
			step        csvObject
			stop, cause string
		}{
			{step("BLOCKED", "CSV_WITHDRAWN", "Ritirata."), "CSV_WITHDRAWN", ""},
			{step("POLL", "CSV_SERVICE_WAIT", "Ritiro in corso. Sto riprovando da solo. I dati non sono già più mostrati nella pagina."), "", "WITHDRAWAL"},
			{step("BLOCKED", "CSV_REVOKED", "Revocata."), "CSV_REVOKED", ""},
		} {
			next := visible
			next.Serial++
			if err := next.review(p, reply("HELD", revision, uuid.NewString(), stop.step, nil)); err != nil {
				t.Error(name, stop.step["reasonCode"], err)
				continue
			}
			if next.State != "HELD" || next.ExecutionStop != stop.stop || next.OwnerCause != stop.cause || next.OwnerVersion != 9 || next.BasisHash != visible.BasisHash || !CSVCanSave(&visible, &visible, next) {
				t.Error(name, next.State, next.ExecutionStop, next.OwnerCause)
			}
		}
		// Any other answer still has to match the plan that was checked.
		for _, state := range []string{"VISIBLE", "PASS", "IN_REVIEW"} {
			next := visible
			if next.review(p, reply(state, revision, visible.Receipt, step("DONE", "ROW_MODEL_RECORDED", ""), nil)) == nil {
				t.Error("unmatched plan accepted", name, state)
			}
		}
		next := visible
		if next.review(p, reply("HELD", revision, visible.Receipt, step("BLOCKED", "CSV_WITHDRAWN", ""), csvObject{"meaningReview": csvObject{"total": 99}})) == nil {
			t.Error("invalid count accepted", name)
		}
	}
}
