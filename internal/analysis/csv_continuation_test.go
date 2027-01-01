package analysis

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVContinuationCheckpoints(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	fixture := func(name string) csvObject { return previewObject(example934(t, "csv-"+name)) }
	reload := func(r CSVRevision) CSVRevision {
		t.Helper()
		var saved CSVRevision
		if e := json.Unmarshal(wire255(r), &saved); e != nil {
			t.Fatal(e)
		}
		return saved
	}
	var b CSVBinding
	if err := json.Unmarshal(example934(t, "csv-pin"), &b.Pin); err != nil {
		t.Fatal(err)
	}
	b.Source = example934(t, "csv-source")
	proposal := fixture("proposal-typed")
	b.ModelID = proposal["analysisId"].(string)
	t.Run("lost response", func(t *testing.T) {
		t.Setenv(manifest.CSVMissingTermsSetting, "true")
		typed := b
		if err := json.Unmarshal(example934(t, "csv-pin-typed"), &typed.Pin); err != nil {
			t.Fatal(err)
		}
		typed.MeaningReview, typed.ReaderRevision = true, new(int64)
		start := BatchStart{CSV: &typed, ID: proposal["batchId"].(string)}
		hash, _ := rowHash(proposal["basis"])
		request, _ := mutationHash("PROPOSE", proposal)
		r := reload(CSVRevision{State: CSVUncertain, Delivery: DeliveryUncertain, Revision: 1, OwnerVersion: 1, RequestHash: request, CommandKey: proposal["commandKey"].(string), BasisHash: hash, Basis: wire255(proposal["basis"])})
		freezeOffers934(t, &r, proposal)
		// Onboarding dfae6b6b ChatbotContractTest:728-733, RowModelApi:308-318.
		// Replay all eight fields, including the original reader revision zero.
		if got := previewObject(wire255(r.proposal(start))); len(got) != 8 || Digest(got) != Digest(proposal) {
			t.Fatal("typed proposal differs from the owner's command")
		}
		// RowModelApi:359-375, ChatbotContractTest:754-757.
		q := r.reconcileQuery(start)
		if len(q) != 6 || q["operation"] != "PROPOSE" || q["batchId"] != proposal["batchId"] || q["analysisId"] != proposal["analysisId"] || q["practiceRef"] != b.Pin.PracticeRef || q["commandKey"] != proposal["commandKey"] || q["requestHash"] != fixture("reconcile")["requestHash"] {
			t.Fatal("different command")
		}
		if err := r.reconcile(start, example934(t, "csv-reconcile-unknown")); err != ErrUnavailable || r.State != CSVUncertain {
			t.Fatal(err)
		}
		bad := fixture("reconcile")
		bad["profileHash"] = fixture("quarantine-total")["profileHash"]
		if r.reconcile(start, wire255(bad)) == nil || r.State != CSVUncertain {
			t.Fatal("wrong file")
		}
		// The new process sees only the saved uncertain dispatch. It may read
		// its receipt, but must never send another proposal in this case.
		d, items, snapshot, i, ctx := interactiveCSV(t)
		i.Scopes = append(i.Scopes, csvRead)
		i.TenantID = typed.Pin.Tenant
		t.Setenv(manifest.CodelistV3Setting, "true")
		t.Setenv(readerSetting, "true")
		var source struct{ Source, ReaderProofs json.RawMessage }
		if err := json.Unmarshal(example934(t, "csv-source-typed"), &source); err != nil {
			t.Fatal(err)
		}
		typed.Source, typed.ReaderProofs, typed.PracticeVersion = source.Source, source.ReaderProofs, 1
		p := typed.Pin
		d.Start.Profile = Profile{AssetID: p.AssetID, ProfileID: p.Unit.ProfileID, Version: p.Unit.Version, UnitRef: p.Unit.UnitRef, SchemaHash: p.Unit.SchemaHash, ColumnCount: p.ColumnCount}
		d.Start.FileContracts, d.Start.TableDiscoveryVersion = rowV2Contracts(), 1
		if err := typed.Validate(i.TenantID, d.Start.Profile); err != nil {
			t.Fatal(err)
		}
		decision := orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}
		d.Start.CSV, d.Start.ID, d.Start.Epoch = start.CSV, start.ID, decisionEpoch(decision)
		d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, start.ID, time.Now())
		ctx = WithBatchMandateGateway(ctx, tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}})
		d.Start.Authority = BatchAuthorityBinding(i)
		bridge := &tableAdoptionBridge{decision: decision}
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.RowOperation == orchestration.RowPin {
				return liveResponse(fixture("pin-typed")), nil
			}
			if req.RowOperation != orchestration.RowReconcile || Digest(previewObject(req.Arguments)) != Digest(q) {
				t.Fatal("unbound reconciliation", req.RowOperation)
			}
			return liveResponse(fixture("reconcile")), nil
		}
		coordinator := Coordinator{Manifest: snapshot, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
		sum, _ := snapshot.Checksum()
		r.Started, r.Reading, r.Dispatches = time.Now(), &CSVReading{Key: []string{"Codice"}}, 1
		r = reload(r)
		got, err := coordinator.deliverCSV(ctx, i, sum, d, items, r, func(next CSVRevision) error {
			if !CSVCanSave(&r, &r, next) {
				t.Fatal("invalid receipt checkpoint")
			}
			return nil
		})
		if err != nil || got.State != "VERIFYING" || len(bridge.calls) != 2 {
			t.Fatal("lost response", err, got.State, len(bridge.calls))
		}
		r = got
		r = reload(r)
		if err := r.verified(start, example934(t, "csv-row-verified")); err != nil || r.State != "PASS" || r.Receipt != fixture("reconcile")["receiptRef"] {
			t.Fatal(err)
		}
	})
	t.Run("visible", func(t *testing.T) {
		p := b.Pin
		o := fixture("visible-anomalies")
		p.ProfileHash = o["profileHash"].(string)
		r := CSVRevision{State: "IN_REVIEW", Revision: 1, OwnerVersion: 4, BasisHash: o["basisHash"].(string), Receipt: o["receiptRef"].(string), Delivery: CSVReceived}
		pending := r
		pending.Serial++
		if err := pending.review(p, wire255(o)); err != nil || pending.Closed() || pending.ReviewURL == "" || !CSVCanSave(&r, &r, pending) {
			t.Fatal("pending", err)
		}
		pending = reload(pending)
		after := pending
		after.Serial++
		if err := after.review(p, example934(t, "csv-visible-reviewed")); err != nil || !after.Closed() || !CSVCanSave(&pending, &pending, after) || after.LoadOutcome == nil || !*after.LoadOutcome.HasPending {
			t.Fatal("decision", err)
		}
		if CSVCanSave(&after, &pending, after) {
			t.Fatal("stale worker")
		}
	})
	t.Run("all rows", func(t *testing.T) {
		d, items, snapshot, i, ctx := interactiveCSV(t)
		i.Scopes = append(i.Scopes, csvRead)
		// Onboarding ChatbotContractTest:435, CsvContinuation:61-68.
		o := fixture("quarantine-total")
		pin := b.Pin
		pin.ProfileHash = o["profileHash"].(string)
		binding := b
		binding.Pin = pin
		d.Start.CSV = &binding
		d.Phase = "DRAFT"
		d.Revision = 2
		i.TenantID = pin.Tenant
		decision := orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}
		d.Start.Epoch = decisionEpoch(decision)
		d.Start.Authority = BatchAuthorityBinding(i)
		r := CSVRevision{Revision: 1, OwnerVersion: 1, DraftRevision: d.Revision, Started: time.Now(), Basis: wire255(proposal["basis"]), CommandKey: proposal["commandKey"].(string), Reading: &CSVReading{Key: []string{"Codice"}}}
		r.BasisHash, _ = rowHash(proposal["basis"])
		r.RequestHash, _ = mutationHash("PROPOSE", r.proposal(d.Start))
		card := orchestration.RefusalCard(orchestration.RowPropose, 422, CSVAllRowsQuarantined, wire255(o))
		lost := r
		lost.State, lost.Delivery = CSVUncertain, DeliveryUncertain
		if err := r.quarantine(&binding, CSVAllRowsQuarantined, card); err != nil {
			t.Fatal(err)
		}
		rejected := fixture("quarantine-total")
		rejected["status"], rejected["requestHash"] = "REJECTED", r.RequestHash
		if err := lost.reconcile(d.Start, wire255(rejected)); err != nil || Digest(lost) != Digest(r) {
			t.Fatal("lost refusal differs", err)
		}
		r = reload(r)
		if !r.waitingRows() || r.KeyReturn == nil || r.Closed() || r.ReasonsURL != o["reviewUrl"] || r.Continuation.Next.Actor != "HUMAN_THS" {
			t.Fatal("lost waiting state")
		}
		store := &liveStore{draft: d, items: items, rev: &r}
		reply := fixture("read")
		reply["profileHash"] = pin.ProfileHash
		bridge := &tableAdoptionBridge{decision: decision}
		bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if q.CapabilityID != csvRead || Digest(previewObject(q.Arguments)) != Digest(o["resume"].(csvObject)["arguments"]) {
				t.Fatal("wrong read")
			}
			return liveResponse(reply), nil
		}
		c := Coordinator{Manifest: snapshot, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
		sum, _ := snapshot.Checksum()
		reply["rowOutcome"] = o["rowOutcome"]
		if got, err := c.repeatCSV(ctx, i, sum, d, r); err != nil || !got.waitingRows() {
			t.Fatal("early dispatch", err)
		}
		reply["rowOutcome"] = fixture("row-verified")["rowOutcome"]
		next, err := c.repeatCSV(ctx, i, sum, d, reload(*store.rev))
		if err != nil || !CSVCanSave(&r, &r, next) || !next.NewProposal() || next.Revision != r.Revision || next.BasisHash != r.BasisHash || next.CommandKey == r.CommandKey || next.Continuation != nil {
			t.Fatal("same proposal", err, next.State)
		}
		if CSVCanSave(&next, &r, next) {
			t.Fatal("accepted a late answer")
		}
		next.Basis = wire255(csvObject{})
		if CSVCanSave(&r, &r, next) {
			t.Fatal("different proposal")
		}
	})
}

func TestCSVOwnerOutcomes(t *testing.T) {
	t.Run("question", func(t *testing.T) {
		raw := `{"status":"PARTIAL","hasExcluded":false,"hasIdenticalCopies":false,"hasMoreQuestions":false,"reasons":["KEY_REPEATED"],"keyOrdinals":[0,1],"questions":[{"code":"KEY_UNIQUENESS_OR_MINIMALITY","answeredIn":"CHAT","ordinals":[1,0],"alternativeOrdinal":2}]}`
		d := orchestration.PublicRows([]byte(raw), 3)
		if d == nil || Digest(d.Questions[0].Ordinals) != Digest([]int{1, 0}) {
			t.Fatal("lost key order")
		}
		for _, bad := range []string{"[1,1]", "[3,0]", "[-1,0]", "[]"} {
			if orchestration.PublicRows([]byte(strings.Replace(raw, "[1,0]", bad, 1)), 3) != nil {
				t.Fatal(bad)
			}
		}
		if orchestration.PublicRows([]byte(strings.Replace(raw, "[0,1]", "[1,0]", 1)), 3) != nil {
			t.Fatal("unordered set")
		}
	})
	t.Run("pending", func(t *testing.T) {
		raw := `{"hasExcluded":false,"hasAnomalies":false,"hasUnreadable":false,"hasPending":null,"hasBlocks":false,"anomalyOrdinals":[],"unreadableOrdinals":[],"pendingOrdinals":[]}`
		d := orchestration.PublicLoad([]byte(raw), 3)
		if d == nil || d.HasPending != nil {
			t.Fatal("null pending")
		}
		d = orchestration.PublicLoad([]byte(strings.Replace(raw, "null", "false", 1)), 3)
		if d == nil || d.HasPending == nil || *d.HasPending {
			t.Fatal("false pending")
		}
	})
	t.Run("abstention", func(t *testing.T) {
		t.Setenv(manifest.RowModelSetting, "true")
		t.Setenv(manifest.RowModelV2Setting, "true")
		t.Setenv(manifest.CodelistV3Setting, "true")
		o := previewObject(example934(t, "csv-open"))
		o["code"], o["state"] = "CODELIST_ABSTAIN", "RETURNED"
		o["next"] = csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "reasonCode": "CODELIST_ABSTAIN", "alternatives": []any{}, "userMessage": "Rivedi il vocabolario della colonna indicata e ripresenta la proposta."}
		o["codelistSummaries"] = []csvObject{{"contract": "ouf.codelist.summary.v3", "field": "f", "status": "ABSTAINED", "reason": "CODELIST_ABSTENTION"}}
		a, err := abstention(wire255(o), map[string]bool{"f": true}, true, true)
		if err != nil || !strings.Contains(a.Summary.VocabularyMessage(), "sufficienti") || a.Summary.unrecognized() {
			t.Fatal(err)
		}
	})
}

func TestCSVRecheckSameVersion(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	o := previewObject(example934(t, "csv-quarantine-partial"))
	p := CSVPin{SourceID: o["sourceId"].(string), PracticeRef: o["practiceRef"].(string), ProfileHash: o["profileHash"].(string)}
	r := CSVRevision{State: "IN_REVIEW", Revision: 1, OwnerVersion: 4, BasisHash: o["basisHash"].(string), Receipt: o["receiptRef"].(string), Delivery: CSVReceived}
	step := o["next"].(csvObject)
	human := step["human"].(csvObject)
	end := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	o["expiresAt"], step["deadline"], human["expiresAt"] = end, end, end
	if err := r.review(p, wire255(o)); err != nil {
		t.Fatal(err)
	}
	approval := wire255(o)
	delete(o, "reviewUrl")
	delete(o, "challengeId")
	o["humanReviewPending"], o["termVerificationWaiting"], o["termVerificationPending"] = false, true, true
	o["reasonCode"], o["allowedActions"] = "DEPENDENCY_RECHECK_REQUIRED", []string{"HUMAN_RECHECK", "READ_AGAIN"}
	step["reasonCode"], human["decisionKind"] = "CSV_REVIEW_TERMS_WAITING", "RECHECK"
	for _, body := range [][]byte{wire255(o), approval} {
		raw := wire255(r)
		if strings.Contains(string(raw), r.ReviewURL) {
			t.Fatal("persisted review URL")
		}
		r = CSVRevision{}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal(err)
		}
		next := r
		next.Serial++
		if err := next.review(p, body); err != nil || next.ReviewURL != human["reviewUrl"] || next.ReviewEnd.Format(time.RFC3339) != end || !CSVCanSave(&r, &r, next) {
			t.Fatal("card transition", err)
		}
		r = next
	}
	for _, bad := range []string{
		strings.Replace(string(wire255(o)), "ouf.example", "other.example", 1),
		strings.Replace(string(wire255(o)), end, "invalid", 1),
		strings.Replace(string(wire255(o)), p.PracticeRef, "00000000-0000-0000-0000-000000000001", 1),
		strings.Replace(string(wire255(o)), `"decisionKind":"RECHECK"`, `"decisionKind":"APPROVE_OR_REJECT"`, 1),
	} {
		if _, ok := orchestration.ReadCSVContinuation([]byte(bad)); ok {
			t.Error("accepted inconsistent recheck")
		}
	}
}

func TestCSVExitsExpiredTermsCheckpoint(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	o := previewObject(example934(t, "csv-quarantine-partial"))
	p := CSVPin{SourceID: o["sourceId"].(string), PracticeRef: o["practiceRef"].(string), ProfileHash: o["profileHash"].(string)}
	r := CSVRevision{State: "IN_REVIEW", Revision: 1, OwnerVersion: 4, BasisHash: o["basisHash"].(string), Receipt: o["receiptRef"].(string), Delivery: CSVReceived}
	step := o["next"].(csvObject)
	step["reasonCode"], step["human"].(csvObject)["decisionKind"] = orchestration.CSVTermRecheck, "RECHECK"
	o["allowedActions"], o["reasonCode"] = []string{"HUMAN_RECHECK", "READ_AGAIN"}, "DEPENDENCY_RECHECK_REQUIRED"
	o["humanReviewPending"], o["termVerificationWaiting"], o["termVerificationPending"] = false, true, true
	if err := r.review(p, wire255(o)); err != nil {
		t.Fatal(err)
	}
	o["challengeExpired"] = true
	delete(o, "reviewUrl")
	o["next"] = csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "HUMAN_THS", "reasonCode": orchestration.CSVTermRecheck}
	next := r
	next.Serial++
	if err := next.review(p, wire255(o)); err != nil || next.ReviewURL != "" || !CSVCanSave(&r, &r, next) {
		t.Fatal("expired terms not saved", err)
	}
}

func TestCSVWithdrawnPublication(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	o := previewObject(example934(t, "csv-visible-reviewed"))
	pin := &d.Start.CSV.Pin
	o["sourceId"], o["practiceRef"], o["onboardingVersionId"], o["profileHash"] = pin.SourceID, pin.PracticeRef, pin.PracticeRef, pin.ProfileHash
	p := CSVPin{SourceID: o["sourceId"].(string), PracticeRef: o["practiceRef"].(string), ProfileHash: o["profileHash"].(string)}
	r := CSVRevision{State: "VISIBLE", Revision: 1, OwnerVersion: 5, BasisHash: o["basisHash"].(string), Receipt: o["receiptRef"].(string), Delivery: CSVReceived}
	r.PublicationRef, r.CanonicalType = o["publicationRef"].(string), o["canonicalType"].(string)
	r.Started = time.Now()
	if err := r.continuation(p, wire255(o)); err != nil {
		t.Fatal(err)
	}
	var saved CSVRevision
	if err := json.Unmarshal(wire255(r), &saved); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"outcomeReceiptRef", "publicationRef", "canonicalType", "anomalyReviewPending", "loadOutcome"} {
		delete(o, k)
	}
	o["state"] = "HELD"
	for _, done := range []bool{false, true} {
		o["terminal"] = done
		if done {
			delete(o, "resume")
			o["workflowState"], o["reasonCode"], o["allowedActions"] = "WITHDRAWN", "PUBLICATION_WITHDRAWN", []string{"NONE"}
			o["next"] = csvObject{"action": "BLOCKED", "actor": "HUMAN_THS", "contract": "ouf.next-step.v1", "reasonCode": "CSV_WITHDRAWN", "alternatives": []any{}, "userMessage": "Ritirata."}
		} else {
			o["workflowState"], o["reasonCode"], o["allowedActions"] = "APPROVED", "READINESS_BACKOFF", []string{"READ_AGAIN"}
			o["resume"] = previewObject(example934(t, "csv-visible-anomalies"))["resume"]
			o["resume"].(csvObject)["arguments"] = csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
			o["next"] = csvObject{"action": "POLL", "contract": "ouf.next-step.v1", "reasonCode": "CSV_SERVICE_WAIT", "tool": "source.onboarding.read", "arguments": o["resume"].(csvObject)["arguments"], "terminalStates": []string{"BLOCKED"}, "pollAfterSeconds": 15, "deadline": time.Now().UTC().Add(900 * time.Second), "userMessage": "Ritiro in corso."}
		}
		next := saved
		if err := next.continuation(p, wire255(o)); err != nil || next.Closed() != done {
			t.Errorf("withdrawn %v: %v", done, err)
		}
		store := &liveStore{draft: d, items: items, rev: &saved}
		c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
		reads := 0
		bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			reads++
			if reads > 1 {
				return orchestration.GatewayResponse{Status: 503}, nil
			}
			return liveResponse(o), nil
		}
		for n := range 2 {
			got, err := c.CSVStep(ctx, i, d.Start, nil)
			if err != nil || got.State != "HELD" || got.Closed() != done || got.PublicationRef != "" {
				t.Fatalf("read %d: %s %v calls %d", n, got.State, err, reads)
			}
		}
		if !done && (reads != 2 || store.rev.Due.IsZero()) {
			t.Fatal("missing withdrawal retry", reads)
		}
		o["reasonCode"] = "READINESS_BLOCKED"
		if saved.continuation(p, wire255(o)) == nil {
			t.Fatal("unrelated regression")
		}
	}
}
