package analysis

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func TestReferenceDiscoveryFixtures(t *testing.T) {
	const dir = "testdata/reference-discovery/"
	read := func(name string) csvObject {
		raw, err := os.ReadFile(dir + name + ".json")
		if err != nil || !ValidEvidenceJSON(raw) {
			t.Fatal("invalid fixture", name)
		}
		return previewObject(raw)
	}
	hashes := read("hashes")
	for name, want := range hashes {
		got, err := rowHash(read(name))
		if err != nil || got != want {
			t.Error("canonical digest", name)
		}
	}
	candidate := read("ReferenceCandidatesPageV1")["items"].([]any)[0].(csvObject)
	if candidate["definitionHash"] != hashes["definition"] ||
		read("ReferenceKeysPageV1")["snapshotHash"] != read("probe")["snapshotHash"] ||
		read("ReferenceLocalPreviewResultV1")["previewHash"] != hashes["probe"] ||
		read("ReferenceQuestionsV1")["configurationHash"] != "sha256:"+Digest(csvObject{}) {
		t.Fatal("reference proof")
	}
}

func TestCSVReferenceReviewFreshRead(t *testing.T) {
	t.Setenv(manifest.ReferencesSetting, "true")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	d, _, _ := csvFixture(t)
	s := d.Start
	pin := s.CSV.Pin
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	actor := orchestration.Identity{PrincipalID: "holder", ServicePrincipalID: "client", ActorType: "HUMAN", TenantID: pin.Tenant, Delegation: "proof", Scopes: []string{csvRead, "ouf.managed-source.preview"}}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "allowed"}}
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, RequireDelegation: true, FingerprintKey: make([]byte, 32)}}
	r := CSVRevision{State: "VISIBLE", OwnerVersion: 8, Revision: 1}
	reply := csvObject{"analysisId": s.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": 8, "next": csvObject{"action": "DONE", "contract": "ouf.next-step.v1"}}
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation != orchestration.RowRead || req.CapabilityID != csvRead {
			t.Fatal("unexpected work")
		}
		body, _ := json.Marshal(reply)
		return orchestration.GatewayResponse{Status: 200, Body: body}, nil
	}
	check := func(want bool) {
		t.Helper()
		if c.csvSummary(t.Context(), actor, s, r).ReferenceReview != want {
			t.Errorf("review invitation, want %v", want)
		}
	}
	check(false)
	reply["referenceReviewPending"] = "true"
	check(false)
	reply["referenceReviewPending"] = true
	check(true)
	t.Setenv(manifest.ReferencesSetting, "false")
	check(false)
	t.Setenv(manifest.ReferencesSetting, "true")
	reply["version"] = 7
	check(false)
	reply["version"] = 8
	reply["practiceRef"] = uuid.NewString()
	check(false)
	reply["practiceRef"] = pin.PracticeRef
	reply["referenceReviewPending"] = false
	check(false)
}

func TestCSVNewProposalAfterVerification(t *testing.T) {
	d, items, reading := csvFixture(t)
	prev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev.CommandKey, prev.OwnerVersion = uuid.NewString(), 7
	for _, state := range []string{"BLOCKED", "STALE", "REJECTED", "REVOKED", "APPROVED", "VERIFYING"} {
		prev.State = state
		want := state == "BLOCKED" || state == "STALE"
		if (prev.Admit(uuid.NewString(), "new") == nil) != want {
			t.Error("admission", state)
		}
		next, err := BuildCSV(d, items, reading, &prev)
		if !want {
			if err == nil {
				t.Error("reopened", state)
			}
			continue
		}
		if err != nil || next.Revision != 2 || next.OwnerVersion != 7 || previewObject(next.Basis)["plan"].(csvObject)["change"] != nil {
			t.Error(state, err)
		}
	}
}

func TestCSV_C07(t *testing.T) {
	d, items, _ := csvFixture(t)
	col := TableWorkItem{Ordinal: 0, Name: items[0].Name}
	col.Metadata.Intent = ColumnIntent(col.Name)
	col.Metadata.Discovery.Description = "descrizione"
	if err := json.Unmarshal([]byte(`{"sampleValues":["PRIVATE"]}`), &col.Metadata.Discovery); err != nil {
		t.Fatal(err)
	}
	raw := csvRemote(TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef}, col, []string{"it"}, col.Metadata.Intent)
	if _, ok := closedFields(raw, "intent", "requestedArtifactType", "preferredLanguages", "idempotencyKey", "rowClass", "description"); !ok || strings.Contains(string(raw), "PRIVATE") {
		t.Fatal(string(raw))
	}
}
func TestCSVProposalReceiptRecovery(t *testing.T) {
	d, items, r := csvFixture(t)
	d.Start.CSV.Pin.Version = 43
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.CommandKey = uuid.NewString()
	args := rev.proposal(d.Start)
	raw, _ := json.Marshal(args)
	fields, ok := closedFields(raw, "practiceRef", "analysisId", "batchId", "expectedVersion", "commandKey", "basis")
	if args["expectedVersion"] != int64(1) || !ok || args["analysisId"] != d.Start.CSV.ModelID || args["batchId"] != d.Start.ID {
		t.Fatal(string(raw))
	}
	if _, ok = closedFields(fields["basis"], "contract", "tenant", "analysisId", "revision", "source", "catalog", "evidence", "plan"); !ok {
		t.Fatal("basis")
	}
	rev.RequestHash, _ = mutationHash("PROPOSE", args)
	if h, _ := rowHash([]any{"PROPOSE", previewObject(raw)}); h != rev.RequestHash {
		t.Error("wrong hash for CSV revision")
	}
	rev.State = CSVUncertain
	receipt := map[string]any{"status": "SUCCEEDED", "requestHash": rev.RequestHash, "practiceRef": d.Start.CSV.Pin.PracticeRef, "state": "VERIFYING", "version": 2}
	raw, _ = json.Marshal(receipt)
	if err = rev.reconcile(d.Start, raw); err != nil || rev.State != "VERIFYING" {
		t.Fatal(err)
	}
	rev.State = CSVUncertain
	receipt["requestHash"] = "sha256:" + strings.Repeat("a", 64)
	raw, _ = json.Marshal(receipt)
	if rev.reconcile(d.Start, raw) != ErrKeyReuse {
		t.Fatal("changed receipt")
	}
	if !rev.transition("VERIFYING") || rev.transition("PASS") {
		t.Fatal("skipped state")
	}
	denied := rev
	denied.State = CSVUncertain
	raw, _ = json.Marshal(csvObject{"status": "REJECTED", "code": "ROW_MODEL_STALE", "requestHash": denied.RequestHash})
	if denied.reconcile(d.Start, raw) != nil || denied.State != CSVRefused || len(denied.Reasons) != 1 {
		t.Fatal("rejection left pending")
	}
	denied.State = "BLOCKED"
	if denied.transition("APPROVED") {
		t.Fatal("blocked approved")
	}
	rev.State = "VERIFYING"
	if rev.transition(CSVUncertain) {
		t.Fatal("replay")
	}
	rev.State = "PASS"
	if rev.transition("VERIFYING") || !rev.transition("CHANGES_REQUESTED") {
		t.Fatal("late worker")
	}

}

func TestCSVCorrectionAfterRefusedRectification(t *testing.T) {
	d, items, reading := csvFixture(t)
	owner, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner.State = "CHANGES_REQUESTED"
	owner.OwnerVersion = 9
	owner.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "come si identifica?"}}
	reading.Answer = "chiave univoca"
	refused, err := BuildCSV(d, items, reading, &owner)
	if err != nil {
		t.Fatal(err)
	}
	refused.refuse("CSV_REQUEST_SHAPE_REJECTED")
	raw, _ := json.Marshal(refused)
	var saved CSVRevision
	if json.Unmarshal(raw, &saved) != nil || len(saved.Feedback) != 1 {
		t.Fatal("lost THS request")
	}
	reading.Answer = "chiave completa e univoca"
	corrected, err := BuildCSV(d, items, reading, &saved)
	if err != nil || corrected.Revision != 2 || corrected.OwnerVersion != 9 {
		t.Fatal(err)
	}
	change := previewObject(corrected.Basis)["plan"].(csvObject)["change"].(csvObject)
	if change["previousBasisHash"] != owner.BasisHash || change["answer"] != reading.Answer {
		t.Fatal("wrong predecessor")
	}
}
