package analysis

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const testPolicy = "urn:ouf:csv:access:v1"

// Captured before the schema change with the same DCAT root supplied by chat.
func TestCSVNoPolicyHashes(t *testing.T) {
	d, items, reading := csvFixture(t)
	d.Start.CSV.ModelID = "10000000-0000-4000-8000-000000000001"
	d.Start.CSV.Pin.PracticeRef = "10000000-0000-4000-8000-000000000002"
	items[0].AccessLabel = "OPEN"
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.CommandKey = "10000000-0000-4000-8000-000000000003"
	hash, err := mutationHash("PROPOSE", rev.proposal(d.Start))
	cmd := CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Reading: reading, CommandKey: rev.CommandKey}
	if err != nil || rev.BasisHash != "sha256:55bafac53d49f10c677dbde7d27329ca787822f55f371c49272ede446e30a1e0" ||
		hash != "sha256:ed713817d3cf1d79e84c9bb83a7e5d8b780e4d9879f9c03821f75599e6753ec4" ||
		cmd.intentHash(d.Start.CSV.Pin, false) != "96a193ade9ed2e55c7e922c54379b4541ee8dd0ef617c9957fc13072577699c6" {
		t.Fatal("legacy fingerprint drift", err, rev.BasisHash, hash)
	}
}

func TestCSVAccessPin(t *testing.T) {
	d, _, _ := csvFixture(t)
	p := d.Start.CSV.Pin
	actor := orchestration.Identity{PrincipalID: "holder", ServicePrincipalID: "client", ActorType: "HUMAN", TenantID: p.Tenant, Delegation: "test", Scopes: []string{"ouf.managed-source.preview"}}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "allowed"}}
	c := Coordinator{Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, RequireDelegation: true, FingerprintKey: make([]byte, 32)}}
	raw, _ := json.Marshal(p)
	fields := previewObject(raw)
	for _, ref := range []any{testPolicy, nil, "", "urn:other"} {
		fields["accessPolicyRef"] = ref
		body, _ := json.Marshal(fields)
		bridge.reply = orchestration.GatewayResponse{Body: body, Status: 200}
		got, err := c.csvPin(t.Context(), actor, d.Start.Profile, decisionEpoch(bridge.decision), "sum")
		if (err == nil) != (ref == testPolicy) || err == nil && sameCSVPin(got, p) {
			t.Errorf("policy %v: %v", ref, err)
		}
	}
}

func TestCSVAccessProposal(t *testing.T) {
	d, items, reading := csvFixture(t)
	items[0].AccessLabel = "OPEN"
	reading.Fields = map[string]CSVField{items[1].Name: {Node: "dataset"}}
	for _, active := range []bool{false, true} {
		if active {
			d.Start.CSV.Pin.AccessPolicyRef = testPolicy
		}
		rev, err := BuildCSV(d, items, reading, nil)
		if err != nil {
			t.Fatal(err)
		}
		plan := previewObject(rev.Basis)["plan"].(csvObject)
		if plan["roots"].(csvObject)["dataset"] != "http://www.w3.org/ns/dcat#Dataset" {
			t.Error("wrong dataset")
		}
		leaves := plan["leaves"].([]any)
		if leaves[1].(csvObject)["target"].(csvObject)["role"] != "METADATA" {
			t.Error("not metadata")
		}
		for n, obj := range leaves {
			leaf := obj.(csvObject)
			if active {
				if leaf["dataAccessLabel"] != "RESTRICTED" || leaf["accessReason"] != "Riservata per difetto." || leaf["policyRef"] != testPolicy {
					t.Errorf("unprotected leaf %d", n)
				}
			} else if leaf["policyRef"] != nil || leaf["accessReason"] != "Classificazione del profilo o restrizione cautelativa." || n == 0 && leaf["dataAccessLabel"] != "OPEN" {
				t.Fatal("legacy access changed")
			}
		}
	}
	for _, label := range []string{"PERSONAL", "SENSITIVE", "unknown"} {
		items[2].AccessLabel = label
		if _, err := BuildCSV(d, items, reading, nil); err == nil {
			t.Error("accepted excluded", label)
		}
	}
}

func TestCSVAccessAfterCorrection(t *testing.T) {
	d, items, reading := csvFixture(t)
	d.Start.CSV.Pin.AccessPolicyRef = testPolicy
	first, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.State, first.Feedback = "CHANGES_REQUESTED", []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "Controlla la chiave."}}
	reading.Answer = "Confermo la chiave."
	origin, err := BuildCSV(d, items, reading, &first)
	if err != nil {
		t.Fatal(err)
	}
	want := previewObject(origin.Basis)
	plan := want["plan"].(csvObject)
	delete(plan, "change")
	leaf := plan["leaves"].([]any)[1].(csvObject)
	leaf["dataAccessLabel"], leaf["accessReason"] = "OPEN", csvOpenReason
	want["revision"] = json.Number("3")
	hash, _ := rowHash(want)
	_, got, err := origin.accessBasis(3, []int{1})
	if err != nil || got != hash || previewObject(origin.Basis)["plan"].(csvObject)["change"] == nil {
		t.Fatal("access after THS correction", err, got, hash)
	}
}

func TestCSVAccessRevision(t *testing.T) {
	d, items, reading := csvFixture(t)
	p := &d.Start.CSV.Pin
	p.AccessPolicyRef = testPolicy
	origin, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	origin.State, origin.Delivery, origin.Receipt = "IN_REVIEW", CSVReceived, uuid.NewString()
	origin.OwnerVersion, origin.CommandKey, origin.RequestHash, origin.Intent = 4, uuid.NewString(), "request", "intent"
	origin.Attempts, origin.Dispatches, origin.Started = 7, 1, time.Now().UTC()
	origin.ReviewURL = "expired"
	body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}, "state": "VERIFYING"}
	access := csvObject{"originRevision": 1, "originBasisHash": origin.BasisHash, "openOrdinals": []int{1}}
	body["accessRevision"] = access
	basis := previewObject(origin.Basis)
	leaf := basis["plan"].(csvObject)["leaves"].([]any)[1].(csvObject)
	leaf["dataAccessLabel"], leaf["accessReason"] = "OPEN", "Apertura esplicita in THS."
	basis["revision"] = json.Number("2")
	hash, _ := rowHash(basis)
	body["basisHash"], body["revision"], body["lockVersion"], body["version"] = hash, 2, 5, 5
	for k, v := range (csvObject{"originRevision": 2, "originBasisHash": "forged", "openOrdinals": []int{1, 1}, "extra": true}) {
		old, ok := access[k]
		access[k] = v
		raw, _ := json.Marshal(body)
		bad := origin
		if bad.review(*p, raw) == nil {
			t.Error("accepted", k)
		}
		if ok {
			access[k] = old
		} else {
			delete(access, k)
		}
	}
	raw, _ := json.Marshal(body)
	legacy := *p
	legacy.AccessPolicyRef = ""
	bad := origin
	if bad.review(legacy, raw) == nil {
		t.Fatal("access revision without policy")
	}
	bad = origin
	bad.Basis = append([]byte(nil), origin.Basis...)
	changed := previewObject(bad.Basis)
	changed["plan"].(csvObject)["grain"] = "other"
	bad.Basis, _ = json.Marshal(changed)
	if bad.review(*p, raw) == nil {
		t.Fatal("changed original proposal")
	}
	next := origin
	next.Serial++
	if err := next.review(*p, raw); err != nil || !origin.CanAdvance(next) || next.Receipt != "" || next.ReviewURL != "" || next.BasisHash != hash {
		t.Fatal("open", err)
	}
	saved, _ := json.Marshal(next)
	var resumed CSVRevision
	if json.Unmarshal(saved, &resumed) != nil {
		t.Fatal("restart")
	}
	closed := previewObject(origin.Basis)
	closed["revision"] = json.Number("3")
	hash, _ = rowHash(closed)
	access["openOrdinals"] = []int{}
	body["basisHash"], body["revision"], body["lockVersion"], body["version"] = hash, 3, 8, 8
	raw, _ = json.Marshal(body)
	next = resumed
	next.Serial++
	if err := next.review(*p, raw); err != nil || !resumed.CanAdvance(next) || next.BasisHash != hash || next.Attempts != 7 || next.RequestHash != "request" || !next.Started.Equal(origin.Started) {
		t.Fatal("close", err)
	}
	if resumed.Revision != 2 || !origin.CanAdvance(resumed) {
		t.Fatal("invalid checkpoint")
	}
	next.Basis = origin.Basis
	if resumed.CanAdvance(next) {
		t.Fatal("forged basis")
	}
	for _, ord := range []any{[]int{2}, []int{0, 1, 1}, []int{1, 0}, []int{3}, []int{-1}, []any{nil}, nil} {
		access["openOrdinals"] = ord
		raw, _ = json.Marshal(body)
		bad := resumed
		if bad.review(*p, raw) == nil {
			t.Errorf("accepted %v", ord)
		}
	}
	access["openOrdinals"] = []int{}
	body["state"], body["receiptRef"] = "IN_REVIEW", uuid.NewString()
	raw, _ = json.Marshal(body)
	candidate := origin
	candidate.Serial++
	if candidate.review(*p, raw) != errCSVAttestation {
		t.Fatal("missing attestation check")
	}
	result := previewObject(rowV2Fixture(t, "esempi/liste"))["result"].(csvObject)
	delete(result, "approval")
	planHash, _ := rowHash(closed["plan"])
	result["binding"] = csvObject{"basisHash": hash, "planHash": planHash, "profileHash": p.ProfileHash}
	closed["result"] = result
	reply := csvObject{"analysisId": d.Start.ID, "practiceRef": p.PracticeRef, "state": "PASS", "version": 8, "next": body["next"], "model": closed, "evidenceVerified": true, "verifiedReceiptRef": body["receiptRef"], "verifiedCatalog": p.Catalog}
	model, _ := json.Marshal(reply)
	if err := candidate.verified(d.Start, model); err != nil {
		t.Fatal(err)
	}
	if err := candidate.review(*p, raw); err != nil || !origin.CanAdvance(candidate) || candidate.State != "IN_REVIEW" || candidate.Receipt != body["receiptRef"] {
		t.Fatal("skipped observations", err)
	}
	closed["plan"].(csvObject)["grain"] = "other"
	model, _ = json.Marshal(reply)
	bad = resumed
	if bad.verified(d.Start, model) == nil {
		t.Fatal("different model")
	}
	body["receiptRef"] = uuid.NewString()
	raw, _ = json.Marshal(body)
	if candidate.review(*p, raw) == nil {
		t.Fatal("receipt drift")
	}
}

func TestCSVAccessDependency(t *testing.T) {
	d, items, reading := csvFixture(t)
	d.Start.CSV.Pin.AccessPolicyRef = testPolicy
	reading.Fields = map[string]CSVField{items[1].Name: {DependsOn: []string{items[0].Name}}}
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]int{{1}, {2}, {0, 0}, {1, 0}, {-1}, {len(items)}} {
		if _, _, err := rev.accessBasis(2, invalid); err == nil {
			t.Errorf("accepted selection %v", invalid)
		}
	}
	if _, _, err := rev.accessBasis(2, []int{0, 1}); err != nil {
		t.Fatal(err)
	}
}

func TestCSVRequiresClassification(t *testing.T) {
	d, items, reading := csvFixture(t)
	for _, policy := range []string{"", testPolicy} {
		d.Start.CSV.Pin.AccessPolicyRef = policy
		for n := range items {
			items[n].AccessLabel = ""
			rev, err := BuildCSV(d, items, reading, nil)
			missing, ok := err.(*CSVAccessRequired)
			if !ok || missing.Ordinal != n || len(rev.Basis) != 0 || items[n].AccessLabel != "" {
				t.Fatal(n, err)
			}
			items[n].AccessLabel = "RESTRICTED"
		}
	}
}
