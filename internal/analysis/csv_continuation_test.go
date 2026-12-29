package analysis

import (
	"encoding/json"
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
