package analysis

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func owner255(t *testing.T) csvObject {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	raw, err := os.ReadFile("../../contracts/ouf.codelist-exchange.v1/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	return previewObject(raw)
}
func wire255(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
func response255(v csvObject, k string) csvObject {
	return v[k].(csvObject)["response"].(csvObject)["body"].(csvObject)
}
func TestProjected255(t *testing.T) {
	v := owner255(t)
	var pin CSVPin
	json.Unmarshal(wire255(response255(v, "PIN_CHAT")), &pin)
	u := pin.Unit
	// SourceUnitProfiles hashes Unit.structure, RowCsv hashes {schemaVersion,projection}.
	u.SchemaHash = "sha256:" + strings.Repeat("a", 64)
	pin.Unit = u
	unit := csvObject{"view": "UNIT", "status": "READY", "recordModel": "ONE_ROW_ONE_SOURCE_OBJECT", "origin": csvObject{"assetId": pin.AssetID}, "profileId": u.ProfileID, "profileVersion": u.Version, "unitRef": u.UnitRef, "schemaHash": u.SchemaHash, "offset": 0, "columnCount": 2, "columns": []any{csvObject{"ordinal": 0, "name": "sigla", "dataType": "STRING"}}, "hasMore": true, "nextOffset": 1}
	if _, _, err := verifiedProfilePage(wire255(unit), pin.AssetID, u.ProfileID, &u, Profile{}, 0, 1, true); err != nil {
		t.Error("UNIT", err)
	}
	single, _, err := verifiedProfilePage(wire255(unit), pin.AssetID, u.ProfileID, &u, Profile{}, 0, 1, false)
	if err != nil || single.UnitRef != u.UnitRef || single.SchemaHash != u.SchemaHash {
		t.Error("projected unit lost its native identity", err)
	}
	src := response255(v, "SOURCE_CHAT")
	src["unitProfileRef"] = u
	p := Profile{AssetID: pin.AssetID, ProfileID: u.ProfileID, Version: u.Version, UnitRef: u.UnitRef, SchemaHash: u.SchemaHash, ColumnCount: 2}
	b := CSVBinding{PracticeVersion: 1, ModelID: uuid.NewString(), Pin: pin, Source: wire255(src)}
	if err := b.Validate(pin.Tenant, p); err != nil {
		t.Error("SOURCE_CHAT", err)
	}
	src["unitProfileRef"] = response255(v, "PIN_CHAT")["unitProfileRef"]
	b.Source = wire255(src)
	if b.Validate(pin.Tenant, p) == nil {
		t.Fatal("unit drift")
	}
}
func TestSummaryBudget255(t *testing.T) {
	v := owner255(t)
	q := v["PROJECT"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
	var unit UnitProfileRef
	json.Unmarshal(wire255(q["unitProfileRef"]), &unit)
	tenant := response255(v, "PIN_CHAT")["tenant"].(string)
	start := BatchStart{ID: q["batchId"].(string), Profile: Profile{ProfileID: unit.ProfileID, UnitRef: unit.UnitRef, Version: unit.Version, SchemaHash: unit.SchemaHash}, Row: &RowProgress{ModelID: q["analysisId"].(string), Contracts: rowV2Contracts(), CodelistProposals: []json.RawMessage{wire255(q["codelistProposals"].([]any)[0])}}}
	config, _ := json.Marshal(map[string]any{"units": []any{map[string]any{"tenant": tenant, "unitProfileRef": unit, "contracts": map[string]string{"model": rowV2, "bundle": "ouf.mapping-bundle.v1", "outcome": "ouf.lot-outcome.v1"}}}})
	h, _ := rowHash(previewObject(config))
	t.Setenv(RowUnitsSetting, string(config))
	t.Setenv(RowUnitsHashSetting, h)
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	for n, c := range m.Capabilities {
		if c.ToolName == "source.api.read" || c.ToolName == "source.api.prepare" {
			m.Capabilities[n].PublicationState = "ACTIVE"
		}
	}
	i := orchestration.Identity{ActorType: "HUMAN", Delegation: "test", TenantID: tenant, PrincipalID: "actor", ServicePrincipalID: "client", Scopes: []string{"ouf.source.api.prepare", "ouf.source.api.read"}}
	view := BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: start.ID, ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
	start.Mandate = BatchMandate{StartRef: uuid.NewString(), Ref: view.Ref, Generation: 1, Version: 1, State: "ACTIVE"}
	raw, _ := json.Marshal(struct {
		BatchMandateView
		StartRef string
	}{view, start.Mandate.StartRef})
	start.Mandate.Binding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	ctx := WithBatchMandateGateway(t.Context(), tableReviewMandateCheck{view: view, onRead: func() {}})
	bridge := &rowTimeoutBridge{}
	bridge.decision = orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "fixture", BundleID: "fixture", BundleVersion: 1}
	start.Epoch = decisionEpoch(bridge.decision)
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.MaxResultBytes != 1048576 {
			t.Errorf("SUMMARY_API %d", r.MaxResultBytes)
		}
		return orchestration.GatewayResponse{Status: 200, Body: wire255(response255(v, "SUMMARY_API"))}, nil
	}
	args := v["SUMMARY_API"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"]
	if _, err = c.rowCall(ctx, i, start, orchestration.RowRead, args, ""); err != nil {
		t.Error(err)
	}
	if len(bridge.calls) != 1 {
		t.Error("read not dispatched")
	}
	if err = start.Row.PinMutation(start, RowAction{}); err != nil {
		t.Fatal(err)
	}
	body, err := start.Row.MutationArguments(start)
	if err != nil {
		t.Fatal(err)
	}
	refusal := wire255(v["PROJECT"].(csvObject)["abstention"].(csvObject)["body"])
	bridge.intent = orchestration.SourceAPIIntent{Arguments: body, AdmissionKey: start.Row.ModelID, Deadline: time.Now().Add(time.Hour), HasAttempt: true}
	bridge.intent.CodelistAbstention = refusal
	_, _, _, err = c.recoverRow(ctx, i, bridge, start, RowAction{})
	var refused *CodelistAbstention
	if !errors.As(err, &refused) || len(bridge.calls) != 1 {
		t.Errorf("PROJECT 422 after restart: %v, calls %d", err, len(bridge.calls))
	}
}
func TestReconciliation255(t *testing.T) {
	v := owner255(t)
	d, _, m, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, csvReview)
	d.Start.Authority = BatchAuthorityBinding(i)
	b := d.Start.CSV
	if err := json.Unmarshal(wire255(response255(v, "PIN_CHAT")), &b.Pin); err != nil {
		t.Fatal(err)
	}
	b.Pin.FileHash = ""
	b.Pin.Points = nil
	b.Pin.SharedLists = nil
	b.Pin.Tenant = i.TenantID
	b.Source = wire255(response255(v, "SOURCE_CHAT"))
	d.Start.Profile = Profile{AssetID: b.Pin.AssetID, ProfileID: b.Pin.Unit.ProfileID, Version: 1, UnitRef: "table:0", SchemaHash: b.Pin.Unit.SchemaHash, ColumnCount: 2}
	if err := b.Validate(i.TenantID, d.Start.Profile); err != nil {
		t.Fatal(err)
	}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	sum, _ := m.Checksum()
	q := v["PROPOSE"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
	q["basis"].(csvObject)["revision"] = 1
	delete(q["basis"].(csvObject)["plan"].(csvObject), "change")
	b.ModelID = q["analysisId"].(string)
	rev := CSVRevision{State: CSVUncertain, Delivery: DeliveryUncertain, Started: time.Now(), Revision: 1, OwnerVersion: 1, CommandKey: q["commandKey"].(string), Basis: wire255(q["basis"]), Dispatches: 1}
	rev.RequestHash, _ = mutationHash("PROPOSE", rev.proposal(d.Start))
	reads := 0
	absent := false
	code := ""
	sent := 0
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch r.RowOperation {
		case orchestration.RowPin:
			p := response255(v, "PIN_CHAT")
			p["tenant"] = i.TenantID
			return liveResponse(p), nil
		case orchestration.RowReconcile:
			reads++
			if absent {
				return liveResponse(csvObject{"status": "UNKNOWN", "requestHash": rev.RequestHash}), nil
			}
			if Digest(previewObject(r.Arguments)) != Digest(csvObject{"operation": "PROPOSE", "commandKey": rev.CommandKey, "batchId": d.Start.ID, "analysisId": b.ModelID, "requestHash": rev.RequestHash}) {
				t.Error("wrong intent")
			}
			return orchestration.GatewayResponse{Status: 403, Problem: &orchestration.Problem{Status: 403, Code: code}}, nil
		case orchestration.RowPropose:
			sent++
			if !absent || r.IdempotencyKey != rev.CommandKey || Digest(previewObject(r.Arguments)) != Digest(previewObject(wire255(rev.proposal(d.Start)))) {
				t.Fatal("different command or blind retry")
			}
			response := response255(v, "PROPOSE")
			response["version"] = 2
			return liveResponse(response), nil
		default:
			t.Fatal("unexpected mutation", r.RowOperation)
		}
		return orchestration.GatewayResponse{}, nil
	}
	var saved CSVRevision
	_, err := c.deliverCSV(ctx, i, sum, d, nil, rev, func(r CSVRevision) error { saved = r; return nil })
	if reads != 1 || err != nil || saved.CommandKey != rev.CommandKey || saved.State != CSVUncertain || saved.Dispatches != 1 || saved.Due.IsZero() {
		t.Errorf("403 reads %d, state %s, err %v", reads, saved.State, err)
	}
	code = "EXPLICIT_DENY"
	if _, denied := c.deliverCSV(ctx, i, sum, d, nil, rev, func(CSVRevision) error { return nil }); denied == nil {
		t.Error("explicit denial scheduled")
	}
	absent = true
	saved.Due = time.Time{}
	resumed, err := c.deliverCSV(ctx, i, sum, d, nil, saved, func(CSVRevision) error { return nil })
	if err != nil || resumed.State != "VERIFYING" || sent != 1 || reads != 3 {
		t.Error("authorized UNKNOWN", resumed.State, err, sent, reads)
	}
	t.Run("restart_after_422", func(t *testing.T) {
		refused := rev
		refused.CommandKey = uuid.NewString()
		refused.DispatchOpen = true
		refused.BasisHash, _ = rowHash(previewObject(refused.Basis))
		refused.RequestHash, _ = mutationHash("PROPOSE", refused.proposal(d.Start))
		prior := bridge.execute
		calls := 0
		bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if r.RowOperation == orchestration.RowPropose {
				calls++
				return orchestration.GatewayResponse{Status: 422, Body: wire255(v["PROPOSE"].(csvObject)["abstention"].(csvObject)["body"])}, nil
			}
			return prior(r)
		}
		if _, err := c.csvAttempt(ctx, i, sum, d.Start.Epoch, csvReview, orchestration.RowPropose, refused.proposal(d.Start), refused.Dispatches, b.Pin); err != nil {
			t.Fatal(err)
		}
		var restored CSVRevision
		if err := json.Unmarshal(wire255(refused), &restored); err != nil {
			t.Fatal(err)
		}
		got, err := c.deliverCSV(ctx, i, sum, d, nil, restored, func(CSVRevision) error { return nil })
		if err != nil || calls != 1 || got.State != CSVRefused || len(got.CodelistSummaries) != 1 || got.CodelistSummaries[0].Status != "INCOMPATIBLE" {
			t.Error("422 recovery", err, calls, got.State)
		}
	})
}
func TestReaderOpen255(t *testing.T) {
	v := owner255(t)
	t.Setenv("OUF_MCP_CSV_READER_PROOFS_V1_ENABLED", "true")
	d, _, m, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvOpen)
	pin := response255(v, "PIN_CSV_MIXED")
	proofs := pin["readerProofs"]
	for _, k := range []string{"fileHash", "sharedLists", "points", "readerProofs", "observedDate", "evidenceHashes", "practiceState"} {
		delete(pin, k)
	}
	i.TenantID = pin["tenant"].(string)
	var unit UnitProfileRef
	json.Unmarshal(wire255(pin["unitProfileRef"]), &unit)
	d.Start.Profile = Profile{AssetID: pin["assetId"].(string), ProfileID: unit.ProfileID, Version: unit.Version, SchemaHash: unit.SchemaHash, UnitRef: "table:0", ColumnCount: 3}
	source := v["PROPOSE_MIXED"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)["basis"].(csvObject)["source"]
	var open csvObject
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		args := previewObject(r.Arguments)
		switch {
		case r.RowOperation == orchestration.RowPin:
			if len(args) != 6 || args["practiceRef"] != pin["practiceRef"] || args["batchId"] != open["batchId"] || args["analysisId"] != open["analysisId"] || args["expectedRevision"] != open["expectedRevision"] {
				t.Error("reader selector")
			}
			return liveResponse(pin), nil
		case r.RowOperation == orchestration.RowSource:
			if len(args) != 2 {
				t.Error("unexpected selector")
			}
			return liveResponse(csvObject{"contract": "ouf.csv-reader-proofs.v1", "readerProofs": proofs, "source": source}), nil
		case r.CapabilityID == "ouf.managed-source.preview":
			return liveResponse(csvObject{"origin": csvObject{"assetId": pin["assetId"]}, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "unitRef": "table:0", "view": "UNIT", "status": "READY", "offset": 0, "columnCount": 3, "columns": []any{csvObject{"ordinal": 0, "name": "sigla"}}, "hasMore": true, "nextOffset": 1}), nil
		}
		open = args
		if len(args) != 8 || args["readerProofsContract"] != "ouf.csv-reader-proofs.v1" || args["batchId"] == nil || args["analysisId"] == nil || args["expectedRevision"] == nil {
			t.Error("OPEN missing reader binding")
		}
		reply := response255(v, "OPEN")
		reply["sourceId"], reply["onboardingVersionId"], reply["profileHash"] = pin["sourceId"], pin["practiceRef"], pin["profileHash"]
		return liveResponse(reply), nil
	}
	b, err := c.openCSV(ctx, i, d.Start.Profile, decisionEpoch(bridge.decision), "sum")
	if err != nil || b == nil || b.ModelID != open["analysisId"] || len(bridge.calls) != 4 {
		t.Error("OPEN", len(bridge.calls), err)
	}
}
func TestRevision255(t *testing.T) {
	v := owner255(t)
	q := v["PROPOSE"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
	basis := q["basis"].(csvObject)
	var pin CSVPin
	json.Unmarshal(wire255(response255(v, "PIN_CHAT")), &pin)
	rev := CSVRevision{State: "IN_REVIEW", OwnerVersion: 8, Revision: 2, Basis: wire255(basis), Receipt: "00000000-0000-4000-8000-000000000022"}
	rev.BasisHash, _ = rowHash(basis)
	page := csvObject{"onboardingVersionId": pin.PracticeRef, "sourceId": pin.SourceID, "state": "CHANGES_REQUESTED", "version": 9, "lockVersion": 9, "revision": 2, "profileHash": pin.ProfileHash, "basisHash": rev.BasisHash, "receiptRef": rev.Receipt, "configurationHash": pin.Catalog.Hash, "changesRequested": true, "codelistSummaries": response255(v, "SUMMARY")["codelistSummaries"], "reviewFeedback": []any{csvObject{"section": "FIELD", "target": "titolo", "reason": "CHANGES_REQUESTED"}}, "next": csvObject{"contract": "ouf.next-step.v1", "action": "DONE", "reasonCode": "ROW_MODEL_RECORDED", "userMessage": "Stato della pratica aggiornato.", "outcome": "SUCCEEDED"}}
	if err := rev.review(pin, wire255(page)); err != nil || rev.State != "CHANGES_REQUESTED" || len(rev.Feedback) != 1 {
		t.Error("REVISION", err)
	}
}
func TestMixed255(t *testing.T) {
	d, items, reading := csvFixture(t)
	v := owner255(t)
	q := v["PROPOSE_MIXED"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
	basis := q["basis"].(csvObject)
	plan := basis["plan"].(csvObject)
	leaves := plan["leaves"].([]any)
	pin := response255(v, "PIN_CSV_MIXED")
	proofs := pin["readerProofs"]
	for _, k := range []string{"fileHash", "sharedLists", "points", "readerProofs", "observedDate", "evidenceHashes", "practiceState"} {
		delete(pin, k)
	}
	b := &CSVBinding{}
	if err := json.Unmarshal(wire255(csvObject{"practiceVersion": 1, "pin": pin, "analysisId": q["analysisId"], "source": basis["source"], "readerProofs": proofs, "readerRevision": 17}), b); err != nil {
		t.Fatal(err)
	}
	d.Start.CSV = b
	d.Start.ID = q["batchId"].(string)
	d.AnalysisID = d.Start.ID
	d.CatalogHash = b.catalog()
	d.Start.Profile = Profile{AssetID: b.Pin.AssetID, ProfileID: b.Pin.Unit.ProfileID, Version: 1, SchemaHash: b.Pin.Unit.SchemaHash, ColumnCount: 3, UnitRef: "table:0"}
	d.RowClass.ClassRef = plan["roots"].(csvObject)["record"].(string)
	for i, l := range leaves {
		items[i].Name = l.(csvObject)["field"].(string)
		confirmProposal(d, &items[i], l.(csvObject)["target"].(csvObject))
	}
	proof := basis["evidence"].([]any)[2].(csvObject)
	items[2].Disposition.Preferred = &TableCandidate{TermRef: items[2].Disposition.Publication.SemanticID, TableAssessment: TableAssessment{Verdict: "FIT", AssessRef: proof["ref"].(string), BindingHash: proof["detail"].(string)}}
	items[2].Disposition.Preferred.Origin.TermRef = items[2].Disposition.Publication.RevisionID
	fixtureMeaning(&items[2])
	reading.Key = []string{"sigla"}
	reading.Fields = map[string]CSVField{"titolo": {Codelist: wire255(leaves[1].(csvObject)["codelist"])}, "numero": {Reader: "INTEGER_V1"}}
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	var graph RowModel
	if err = json.Unmarshal(rev.Basis, &graph); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(`[{"id":"test","path":[{"key":["numero"]}]}]`), &graph.Plan.Nodes); err != nil {
		t.Fatal(err)
	}
	if validateCSVGraph(graph) == nil {
		t.Error("typed node key")
	}
	actual := previewObject(rev.Basis)
	refs := actual["plan"].(csvObject)["leaves"].([]any)[2].(csvObject)["evidenceRefs"]
	t.Run("excluded_key", func(t *testing.T) {
		t.Setenv(localSetting, "true")
		b.Pin.AccessPolicyRef = csvAccessPolicy
		items[0].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Solo identificatore locale."}
		items[0].Search.PublishedSearch = true
		reading.Fields["sigla"] = CSVField{Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}
		local, err := BuildCSV(d, items, reading, nil)
		if err != nil {
			t.Fatal(err)
		}
		got := previewObject(local.Basis)["evidence"].([]any)[0].(csvObject)["detail"]
		if got != proofs.(csvObject)["fileHash"] {
			t.Error("wrong file evidence", got)
		}
	})
	if Digest(actual["evidence"]) != Digest(basis["evidence"]) || Digest(refs) != Digest(leaves[2].(csvObject)["evidenceRefs"]) {
		t.Error("reader evidence", refs, actual["evidence"])
	}
	rev.DraftRevision = 27
	if rev.proposal(d.Start)["expectedRevision"] != int64(17) {
		t.Error("must retain OPEN revision")
	}
}
