package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type csvSourceDeny struct {
	*tableAdoptionBridge
	pin CSVPin
}

func (auth csvSourceDeny) Authorize(ctx context.Context, r orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	if r.Resource.ResourceType == "source" && r.Resource.ResourceID == auth.pin.SourceID && r.Resource.TenantID == auth.pin.Tenant && r.Resource.Attributes["onboardingVersionId"] == auth.pin.PracticeRef {
		return orchestration.AuthorizationDecision{DecisionCode: "DENY"}, nil
	}
	return auth.tableAdoptionBridge.Authorize(ctx, r)
}

func TestCSVInactiveCapability(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for n := range m.Capabilities {
		if m.Capabilities[n].CapabilityID == csvOpen {
			m.Capabilities[n].PublicationState = "INACTIVE"
		}
	}
	c := Coordinator{Manifest: m}
	i := orchestration.Identity{PrincipalID: "holder", ActorType: "HUMAN", TenantID: "tenant", Delegation: "proof", Scopes: []string{csvOpen}}
	_, err = c.csvCall(t.Context(), i, "sum", "epoch", csvOpen, 0, csvObject{"commandKey": uuid.NewString()})
	if !errors.Is(err, ErrOnboardingBinding) {
		t.Fatalf("inactive create: %v", err)
	}
}

func TestCSVPrivateOwner(t *testing.T) {
	d, _, _ := csvFixture(t)
	b, p := d.Start.CSV, d.Start.Profile
	i := orchestration.Identity{PrincipalID: "holder", ServicePrincipalID: "client", ActorType: "HUMAN", TenantID: b.Pin.Tenant, Delegation: "proof", Scopes: []string{"ouf.managed-source.preview"}}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "allowed"}}
	epoch := decisionEpoch(bridge.decision)
	c := Coordinator{Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, RequireDelegation: true, FingerprintKey: make([]byte, 32)}}
	args := csvObject{"profileId": p.ProfileID, "profileVersion": p.Version}
	for _, tc := range []string{"wrong profile", "wrong native schema", "wrong tenant", "missing rule", "different holder", "targeted deny", "revoked"} {
		t.Run(tc, func(t *testing.T) {
			pin, actor := b.Pin, i
			switch tc {
			case "wrong profile":
				pin.Unit.ProfileID = uuid.NewString()
			case "wrong native schema":
				pin.Unit.SchemaHash = "sha256:" + strings.Repeat("c", 64)
			case "wrong tenant":
				pin.Tenant = uuid.NewString()
			case "different holder":
				actor.PrincipalID, actor.Delegation = "other", "other-proof"
			}
			bridge.calls = nil
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				if r.Identity.Delegation != actor.Delegation || r.Identity.PrincipalID != actor.PrincipalID || Digest(previewObject(r.Arguments)) != Digest(args) {
					t.Fatal("unbound selection")
				}
				if actor.PrincipalID != i.PrincipalID || tc == "missing rule" || tc == "targeted deny" || tc == "revoked" && r.RowOperation == orchestration.RowSource {
					return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: "FORBIDDEN"}}, nil
				}
				raw, _ := json.Marshal(pin)
				return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
			}
			_, err := c.csvPin(t.Context(), actor, p, epoch, "sum", d.Start)
			if tc == "revoked" {
				if err != nil {
					t.Fatal(err)
				}
				_, err = c.csvCall(t.Context(), actor, "sum", epoch, pinRead, orchestration.RowSource, args, pin)
			}
			if strings.HasPrefix(tc, "wrong") {
				if !errors.Is(err, ErrProfile) {
					t.Fatalf("accepted mismatched pin: %v", err)
				}
			} else if !errors.Is(err, ErrScope) {
				t.Fatalf("denial: %v", err)
			}
			if len(bridge.calls) != 1 && tc != "revoked" || tc == "revoked" && len(bridge.calls) != 2 {
				t.Fatal("unexpected attempts", len(bridge.calls))
			}
		})
	}
	bridge.calls = nil
	c.Service.Auth = csvSourceDeny{bridge, b.Pin}
	if _, err := c.csvCall(t.Context(), i, "sum", epoch, pinRead, orchestration.RowSource, args, b.Pin); !errors.Is(err, orchestration.ErrUnauthorized) || len(bridge.calls) != 0 {
		t.Fatal("local source DENY bypassed", err)
	}
	c.Service.Auth = bridge
	for _, pin := range []CSVPin{{}, b.Pin} {
		if pin.SourceID != "" {
			pin.Unit.Version++
		}
		if _, err := c.csvCall(t.Context(), i, "sum", epoch, pinRead, orchestration.RowSource, args, pin); err == nil || len(bridge.calls) != 0 {
			t.Fatal("sent source without matching pin")
		}
	}
}

func TestCSVPrivateSourceExchange(t *testing.T) {
	d, _, _ := csvFixture(t)
	b := *d.Start.CSV
	doc := previewObject(b.Source)
	doc["sourceId"] = uuid.NewString()
	b.Source, _ = json.Marshal(doc)
	if b.Validate(b.Pin.Tenant, d.Start.Profile) == nil {
		t.Fatal("swapped source")
	}
	b.Pin.ProfileHash, _ = rowHash(doc)
	if b.Validate(b.Pin.Tenant, d.Start.Profile) == nil {
		t.Fatal("swapped source and hash")
	}
	b.Pin.SourceID = doc["sourceId"].(string)
	if err := b.Validate(b.Pin.Tenant, d.Start.Profile); err != nil {
		t.Fatal("invalid second source", err)
	}
	b.Pin.ProfileHash = d.Start.CSV.Pin.ProfileHash
	if b.Validate(b.Pin.Tenant, d.Start.Profile) == nil {
		t.Fatal("ignored H(source)")
	}
}

func TestCSVImpactAcrossRevisions(t *testing.T) {
	header := make([]string, 5)
	for n := range header {
		header[n] = uuid.NewString()
	}
	plan := func(dependency int) csvObject {
		leaves := []any{}
		for n, f := range header {
			deps := []any{}
			if n == 1 {
				deps = append(deps, header[dependency])
			}
			if n == 3 {
				deps = append(deps, header[2])
			}
			leaves = append(leaves, csvObject{"field": f, "dependsOn": deps})
		}
		return csvObject{"groups": []any{}, "nodes": []any{}, "leaves": leaves}
	}
	old, fresh := plan(0), plan(2)
	prev := CSVRevision{Feedback: []CSVFeedback{{Section: "FIELD", Target: header[1]}}}
	var r CSVRevision
	if _, _, err := r.impact(prev, old, fresh, header); err != nil || !slices.Equal(r.Recheck, header[:4]) {
		t.Fatal("incomplete or excessive closure", err, r.Recheck)
	}
	for _, p := range []csvObject{old, fresh} {
		p["groups"] = []any{csvObject{"key": []any{header[3]}}}
	}
	if _, _, err := r.impact(prev, old, fresh, header); err != nil || !slices.Equal(r.Recheck, header) {
		t.Fatal("transitive key", err, r.Recheck)
	}
}

func csvReply(t *testing.T, s BatchStart, r CSVRevision, pass bool) []byte {
	t.Helper()
	doc := previewObject(r.Basis)
	planHash, _ := rowHash(doc["plan"])
	rule := csvObject{"code": "CSV_MAPPING", "owner": "SEMANTIC", "phase": "FIELDS", "fields": []string{}}
	status := "BLOCKED"
	if pass {
		status = "PASS"
		rule["status"], rule["severity"], rule["proof"] = "PASS", "INFO", []string{"file"}
	} else {
		rule["status"], rule["severity"], rule["counterexample"] = "FAIL", "ERROR", "Incomplete key"
	}
	doc["result"] = csvObject{"status": status, "rules": []any{rule}, "binding": csvObject{"planHash": planHash, "basisHash": r.BasisHash, "profileHash": s.CSV.Pin.ProfileHash}}
	raw, err := json.Marshal(csvObject{"analysisId": s.ID, "practiceRef": s.CSV.Pin.PracticeRef, "model": doc, "version": r.OwnerVersion + 1, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}, "evidenceVerified": true, "verifiedReceiptRef": uuid.NewString(), "verifiedCatalog": s.CSV.Pin.Catalog, "state": status})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
func TestCSV_C13_VerifyCorrectVerify(t *testing.T) {
	d, items, reading := csvFixture(t)
	s := d.Start
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	rev.State = "VERIFYING"
	blocked := csvReply(t, s, rev, false)
	tampered := previewObject(blocked)
	delete(tampered, "verifiedReceiptRef")
	missing, _ := json.Marshal(tampered)
	probe := rev
	if probe.verified(s, missing) == nil {
		t.Error("accepted a verification without owner receipt")
	}
	tampered["approval"] = true
	invalid, _ := json.Marshal(tampered)
	if rev.verified(s, invalid) == nil {
		t.Fatal("unexpected owner field")
	}
	if err = rev.verified(s, blocked); err != nil || rev.State != "BLOCKED" || len(rev.Reasons) != 1 {
		t.Fatal(err, rev.State)
	}
	review := csvObject{"sourceId": s.CSV.Pin.SourceID, "onboardingVersionId": s.CSV.Pin.PracticeRef, "version": rev.OwnerVersion + 1, "lockVersion": rev.OwnerVersion + 1, "revision": rev.Revision, "basisHash": rev.BasisHash, "receiptRef": rev.Receipt, "profileHash": s.CSV.Pin.ProfileHash, "state": "CHANGES_REQUESTED", "reviewFeedback": []CSVFeedback{{Section: "IDENTITY", Target: "all", Comment: "Reconsider the key"}}, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}}
	without := rev
	for _, bad := range []CSVFeedback{{Section: "UNKNOWN", Target: "grain"}, {Section: "IDENTITY", Target: uuid.NewString()}, {Section: "SEMANTIC", Target: uuid.NewString()}} {
		probe := rev
		review["reviewFeedback"] = []CSVFeedback{bad}
		payload, _ := json.Marshal(review)
		if probe.review(s.CSV.Pin, payload) == nil {
			t.Error("question from invalid feedback", bad.Section)
		}
	}
	review["reviewFeedback"] = []CSVFeedback{{Section: "FIELD", Target: items[0].Name}}
	empty, _ := json.Marshal(review)
	if err := without.review(s.CSV.Pin, empty); err != nil || !strings.Contains(without.Feedback[0].Comment, items[0].Name) || !strings.Contains(without.Feedback[0].Comment, "colonna") {
		t.Error("missing targeted question", err)
	}
	if _, err := BuildCSV(d, items, reading, &without); err == nil {
		t.Error("missing answer accepted")
	}
	answered := reading
	answered.Answer = "Confermo la scelta."
	if next, err := BuildCSV(d, items, answered, &without); err != nil || !strings.Contains(string(next.Basis), without.Feedback[0].Comment) {
		t.Error("lost question", err)
	}
	review["reviewFeedback"] = []CSVFeedback{{Section: "IDENTITY", Target: "all", Comment: "Reconsider the key"}}
	raw, _ := json.Marshal(review)
	if err = rev.review(s.CSV.Pin, raw); err != nil {
		t.Fatal(err)
	}
	if len(rev.Feedback) != 1 || strings.Contains(rev.Feedback[0].Comment, "Reconsider the key") {
		t.Error("unfiltered owner text")
	}
	if len(rev.Recheck) != len(items) {
		t.Fatal("missing initial impact")
	}
	reading.Key = []string{items[1].Name}
	reading.Answer = "Use the other complete field"
	next, err := BuildCSV(d, items, reading, &rev)
	if err != nil {
		t.Fatal(err)
	}
	next.State = "VERIFYING"
	if next.verified(s, blocked) == nil {
		t.Fatal("late callback")
	}
	if err = next.verified(s, csvReply(t, s, next, true)); err != nil || next.State != "PASS" {
		t.Fatal(err, next.State)
	}
}

func TestCSVClosedDiscoveryAndDependentNodes(t *testing.T) {
	d, items, r := csvFixture(t)
	p := items[0].Disposition.Publication
	intent := Intent{Text: items[0].Name, Type: "PROPERTY", Languages: []string{"it"}, Context: map[string]string{"domain": d.RowClass.ClassRef}}
	if intent.identify() != nil {
		t.Fatal("intent")
	}
	task := batchTask([]Intent{intent}, 5, nil, nil, 1<<16)
	hit := csvObject{"semanticId": p.SemanticID, "semanticVersion": p.SemanticVersion, "publicationSetId": p.PublicationSetID, "revisionId": p.RevisionID, "score": 100, "reasons": []string{"LEXICAL_MATCH"}}
	result := csvObject{"intentId": intent.ID, "state": "MATCH", "hasMore": false, "hits": []any{hit}}
	reply := func() []byte {
		raw, _ := json.Marshal(csvObject{"contract": BatchContract, "results": []any{result}})
		return raw
	}
	if _, ok := acceptedBatch(task, reply(), d.Start.CSV); !ok {
		t.Fatal("contract hit")
	}
	hit["extra"] = true
	if _, ok := acceptedBatch(task, reply(), d.Start.CSV); ok {
		t.Fatal("extra hit")
	}
	r.Nodes = json.RawMessage(`[{"id":"child","portion":"","parent":"record","evidenceRefs":["file"],"reason":"relation","path":[{"direction":"FORWARD","propertyIri":"urn:test:relation","classIri":"urn:test:entity","key":["` + items[0].Name + `"],"optionalKey":false}]}]`)
	r.Fields = map[string]CSVField{items[1].Name: {Node: "child", DependsOn: []string{items[0].Name}}}
	first, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	first.State = "CHANGES_REQUESTED"
	first.Feedback = []CSVFeedback{{Section: "FIELD", Target: items[0].Name, Comment: "Change identity evidence"}}
	r.Answer = "Different evidence"
	rev, err := BuildCSV(d, items, r, &first)
	if err != nil || len(rev.Nodes) != 1 || len(rev.Recheck) < 2 {
		t.Fatal(err)
	}
	first.Feedback[0].Target = items[1].Name
	reverse, err := BuildCSV(d, items, r, &first)
	if err != nil || len(reverse.Nodes) != 1 || len(reverse.Recheck) < 2 {
		t.Error("reverse dependency", err)
	}
	items[0].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "invalid"}
	if _, err = BuildCSV(d, items, r, &first); err == nil {
		t.Fatal("removed key")
	}
}

func TestCSV_N02_Fencing(t *testing.T) {
	first := CSVRevision{CommandKey: uuid.NewString(), State: CSVUncertain, Revision: 1, Intent: "one", BasisHash: "hash"}
	left, right := first, first
	left.State = "VERIFYING"
	right.State = CSVRefused
	if !first.CanAdvance(left) || !first.CanAdvance(right) || left.CanAdvance(right) {
		t.Fatal("late transition")
	}
	left.CommandKey = uuid.NewString()
	if first.CanAdvance(left) {
		t.Fatal("command mismatch")
	}
}
