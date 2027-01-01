package analysis

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func rowV2Fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("../../contracts/ouf.row-model.v2/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRowModelV2Negotiation(t *testing.T) {
	v1, v2 := RowContracts{}, rowV2Contracts()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "")
	if v2.Enabled() || !v1.Enabled() {
		t.Fatal("default profile")
	}
	t.Setenv(manifest.RowModelV2Setting, "true")
	if !v2.Enabled() || !v1.Enabled() || v1.contract() != rowV1 {
		t.Fatal("profile promotion")
	}
	v2.Bundle = ""
	if v2.Enabled() {
		t.Fatal("incomplete triple")
	}
	t.Setenv(manifest.RowModelSetting, "false")
	if rowV2Contracts().Enabled() {
		t.Fatal("base switch bypassed")
	}
}

func TestRowModelV2UnitSelection(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	var fixture struct{ Model RowModel }
	if err := json.Unmarshal(rowV2Fixture(t, "casi-riferimento/prima"), &fixture); err != nil {
		t.Fatal(err)
	}
	unit, tenant := fixture.Model.Source.UnitProfileRef, fixture.Model.Tenant
	install := func(rules ...map[string]any) {
		raw, _ := json.Marshal(map[string]any{"units": rules})
		h, _ := rowHash(previewObject(raw))
		t.Setenv(RowUnitsSetting, string(raw))
		t.Setenv(RowUnitsHashSetting, h)
	}
	rule := map[string]any{"unitProfileRef": unit, "tenant": tenant, "contracts": map[string]string{"model": rowV2, "bundle": "ouf.mapping-bundle.v1", "outcome": "ouf.lot-outcome.v1"}}
	install(rule)
	if got, err := selectedContracts(tenant, unit); err != nil || got != rowV2Contracts() {
		t.Fatal(got, err)
	}
	for _, different := range []UnitProfileRef{
		{unit.ProfileID, unit.Version + 1, unit.UnitRef, unit.SchemaHash},
		{unit.ProfileID, unit.Version, "table:0", unit.SchemaHash},
		{unit.ProfileID, unit.Version, unit.UnitRef, "sha256:" + strings.Repeat("a", 64)},
		{fixture.Model.AnalysisID, unit.Version, unit.UnitRef, unit.SchemaHash},
	} {
		if got, err := selectedContracts(tenant, different); err != nil || got != (RowContracts{}) {
			t.Fatal("unselected unit", got, err)
		}
	}
	if got, err := selectedContracts("other", unit); err != nil || got != (RowContracts{}) {
		t.Fatal("wrong tenant", got, err)
	}
	start := BatchStart{Profile: Profile{ProfileID: unit.ProfileID, UnitRef: unit.UnitRef, Version: unit.Version, SchemaHash: unit.SchemaHash}, Row: &RowProgress{}}
	if start.checkRowSelection(tenant) != ErrProfile {
		t.Fatal("upgraded v1 practice")
	}
	t.Setenv(RowUnitsHashSetting, "sha256:"+strings.Repeat("b", 64))
	if _, err := selectedContracts(tenant, unit); err != ErrProfile {
		t.Fatal("unmatched installation rules")
	}
	install(rule, rule)
	if _, err := selectedContracts(tenant, unit); err != ErrProfile {
		t.Fatal("duplicate profile")
	}
	rule["extra"] = true
	install(rule)
	if _, err := selectedContracts(tenant, unit); err != ErrProfile {
		t.Fatal("unknown member")
	}
	delete(rule, "extra")
	delete(rule["contracts"].(map[string]string), "outcome")
	install(rule)
	if _, err := selectedContracts(tenant, unit); err != ErrProfile {
		t.Fatal("incomplete profile")
	}
	t.Setenv(manifest.RowModelV2Setting, "false")
	if got, err := selectedContracts(tenant, unit); err != nil || got != (RowContracts{}) {
		t.Fatal("off switch", got, err)
	}
}

type rowTimeoutBridge struct {
	tableAdoptionBridge
	RowStore
	orchestration.SourceAPIIntents
	intent       orchestration.SourceAPIIntent
	receiptCheck bool
}

func (b *rowTimeoutBridge) SettleSourceAPIDispatch(_ context.Context, _ orchestration.Identity, key, previous string, outcome orchestration.AttemptOutcome) error {
	if key != b.intent.AdmissionKey || previous != key || outcome.Success || outcome.Code != "REJECTED" {
		return ErrInvalid
	}
	return nil
}

func (b *rowTimeoutBridge) Reserve(ctx context.Context, req orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	d, err := b.Ledger.Reserve(ctx, req)
	if err != nil {
		return d, err
	}
	if req.OperationClass == "READ" {
		b.receiptCheck = req.StatusRead && !req.InternalWaitRead && req.BudgetProfile == orchestration.ManagedSchemaBudgetProfile
		d.SourceAPIRead = &orchestration.SourceAPIReadBudget{Deadline: time.Now().Add(time.Hour)}
	}
	return d, nil
}

func (b *rowTimeoutBridge) SourceAPIIntent(_ context.Context, _ orchestration.Identity, key string, args json.RawMessage) (orchestration.SourceAPIIntent, error) {
	if key != b.intent.AdmissionKey || args != nil && !bytes.Equal(args, b.intent.Arguments) {
		return orchestration.SourceAPIIntent{}, ErrKeyReuse
	}
	return b.intent, nil
}

func (b *rowTimeoutBridge) SourceAPIDispatchReturned(context.Context, uuid.UUID) error {
	b.intent.HasAttempt = true
	return nil
}

// Exercise the actual dispatch and recovery with the synthetic batch ID in
// intento.json. The kernel test independently derives its own signed batch ID.
func testIntentTimeout(t *testing.T, start BatchStart, body json.RawMessage, expected map[string]any) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	var fixture struct{ Model RowModel }
	if err := json.Unmarshal(rowV2Fixture(t, "casi-riferimento/prima"), &fixture); err != nil {
		t.Fatal(err)
	}
	unit := fixture.Model.Source.UnitProfileRef
	start.Profile = Profile{ProfileID: unit.ProfileID, UnitRef: unit.UnitRef, Version: unit.Version, SchemaHash: unit.SchemaHash}
	if start.Row.Mutation == nil {
		if err := start.Row.PinMutation(start, RowAction{}); err != nil {
			t.Fatal(err)
		}
		// The dossier supplies the two IDs and only a PROPOSE receipt.
		// For this ASCII PROJECT, sorted JSON is the canonical encoding.
		body, _ = json.Marshal(map[string]any{"batchId": start.ID, "analysisId": start.Row.ModelID, "expectedVersion": 0, "unitProfileRef": unit})
		expected = map[string]any{"operation": "PROJECT", "commandKey": start.Row.ModelID, "batchId": start.ID,
			"analysisId": start.Row.ModelID, "requestHash": "sha256:" + Digest([]any{"PROJECT", previewObject(body)})}
	}
	config, _ := json.Marshal(map[string]any{"units": []any{map[string]any{"tenant": fixture.Model.Tenant, "unitProfileRef": unit, "contracts": map[string]string{"model": rowV2, "bundle": "ouf.mapping-bundle.v1", "outcome": "ouf.lot-outcome.v1"}}}})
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
	i := orchestration.Identity{ActorType: "HUMAN", Delegation: "test", TenantID: fixture.Model.Tenant, PrincipalID: "actor", ServicePrincipalID: "client", Scopes: []string{"ouf.source.api.prepare", "ouf.source.api.read"}}
	view := BatchMandateView{Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE", AnalysisID: start.ID, ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}
	start.Mandate = BatchMandate{StartRef: uuid.NewString(), Ref: view.Ref, Generation: 1, Version: 1, State: "ACTIVE"}
	raw, _ := json.Marshal(struct {
		BatchMandateView
		StartRef string
	}{view, start.Mandate.StartRef})
	start.Mandate.Binding = base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	ctx := WithBatchMandateGateway(t.Context(), tableReviewMandateCheck{view: view, onRead: func() {}})
	bridge := &rowTimeoutBridge{intent: orchestration.SourceAPIIntent{Arguments: body, AdmissionKey: start.Row.Mutation.CommandKey, Deadline: time.Now().Add(time.Hour)}}
	bridge.decision = orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "fixture", BundleID: "fixture", BundleVersion: 1}
	start.Epoch = decisionEpoch(bridge.decision)
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	// Drop all live progress before the first reservation, then once more
	// after losing the response. Recovery only has the durable checkpoint.
	restore := func() {
		raw, err := json.Marshal(start.Row)
		if err != nil {
			t.Fatal(err)
		}
		start.Row = new(RowProgress)
		if err = json.Unmarshal(raw, start.Row); err != nil {
			t.Fatal(err)
		}
	}
	restore()
	rejected := false
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if len(bridge.calls) == 1 && bytes.Equal(r.Arguments, body) && r.IdempotencyKey == bridge.intent.AdmissionKey {
			return orchestration.GatewayResponse{}, context.DeadlineExceeded
		}
		if r.RowOperation != orchestration.RowReconcile || !reflect.DeepEqual(previewObject(r.Arguments), expected) {
			t.Fatal("different lookup or blind replay")
		}
		response := map[string]any{"requestHash": expected["requestHash"], "status": "PENDING"}
		if rejected {
			response["status"] = "REJECTED"
			response["code"] = "ONB_UNIT_SELECTION_CHANGED"
		}
		reply, _ := json.Marshal(response)
		return orchestration.GatewayResponse{Status: 200, Body: reply}, nil
	}
	if _, _, _, err := c.recoverRow(ctx, i, bridge, start, RowAction{}); !errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) {
		t.Fatal(err)
	}
	restore()
	if _, _, _, err := c.recoverRow(ctx, i, bridge, start, RowAction{}); !rowWaits(start, err) || len(bridge.calls) != 2 {
		t.Fatal("pending recovery", err)
	}
	if !bridge.receiptCheck {
		t.Fatal("saved mutation receipt must be a charged server check")
	}
	revoked := i
	revoked.Scopes = []string{"ouf.source.api.read"}
	if _, _, _, err := c.recoverRow(ctx, revoked, bridge, start, RowAction{}); err != ErrScope || len(bridge.calls) != 2 {
		t.Fatal("revoked reconciliation", err)
	}
	rejected = true
	if _, _, _, err := c.recoverRow(ctx, i, bridge, start, RowAction{}); !errors.Is(err, ErrConflict) || SafeError(err) != "ONB_UNIT_SELECTION_CHANGED" || len(bridge.calls) != 3 {
		t.Fatal("rejection reason", err)
	}
}

func TestRowModelV2CommandEnvelope(t *testing.T) {
	v := previewObject(rowV2Fixture(t, "intento"))
	propose := v["propose"].(map[string]any)
	p := RowProgress{Contracts: rowV2Contracts(), ModelID: propose["analysisId"].(string), PracticeRef: propose["practiceRef"].(string), OwnerVersion: 2, ProposalVersion: 2}
	start := BatchStart{ID: propose["batchId"].(string), Row: &p}
	p.Current = RowReceipt{Station: "PROPOSE", Revision: 1, BasisHash: propose["basisHash"].(string)}
	p.Proposal.Key = propose["commandKey"].(string)
	action := RowAction{RowAction: "PROPOSE", ExpectedRevision: 1, BasisHash: p.Current.BasisHash, CommandKey: p.Proposal.Key, Reason: propose["reason"].(string), ReadingHash: propose["readingHash"].(string)}
	p.Proposal.Intent = Digest([]any{SchemaMode, start.ID, action})
	if err := p.PinMutation(start, action); err != nil {
		t.Fatal(err)
	}
	body, err := p.MutationArguments(start)
	// The original dossier predates the optional practice selector.
	v["reconcile"].(map[string]any)["practiceRef"] = p.PracticeRef
	if err != nil || !reflect.DeepEqual(previewObject(body), propose) || !reflect.DeepEqual(p.reconcileArgs(start.ID), v["reconcile"]) {
		t.Fatal("intent differs", err)
	}
	t.Run("PROJECT", func(t *testing.T) {
		testIntentTimeout(t, BatchStart{ID: start.ID, Row: &RowProgress{ModelID: p.ModelID, Contracts: p.Contracts}}, nil, nil)
	})
	t.Run("PROPOSE", func(t *testing.T) {
		testIntentTimeout(t, start, body, v["reconcile"].(map[string]any))
	})
	reply := map[string]any{"practiceRef": p.PracticeRef, "state": "DA_RIVEDERE", "version": 3, "next": map[string]any{"contract": "ouf.next-step.v1", "action": "BLOCKED"}}
	raw, _ := json.Marshal(reply)
	if _, err := rowCommandReply(raw, p); err != nil {
		t.Fatal(err)
	}
	for k, bad := range map[string]any{"model": nil, "version": 2, "state": " ", "next": "READ", "practiceRef": p.ModelID} {
		old := reply[k]
		reply[k] = bad
		raw, _ = json.Marshal(reply)
		if _, err := rowCommandReply(raw, p); err == nil {
			t.Fatal("accepted", k)
		}
		if old == nil {
			delete(reply, k)
		} else {
			reply[k] = old
		}
	}
	raw, _ = json.Marshal(reply)
	raw = append(raw, bytes.Repeat([]byte(" "), 65536-len(raw))...)
	if _, err := rowCommandReply(raw, p); err != nil {
		t.Fatal(err)
	}
	if _, err := rowCommandReply(append(raw, ' '), p); err == nil {
		t.Fatal("oversized command receipt")
	}
}

func TestRowModelV2Receipts(t *testing.T) {
	v := previewObject(rowV2Fixture(t, "intento"))
	lookup := v["reconcile"].(map[string]any)
	hash, err := mutationHash("PROPOSE", v["propose"].(map[string]any))
	if err != nil || hash != lookup["requestHash"] {
		t.Fatal(hash, err)
	}
	for _, tc := range []struct {
		status string
		extra  map[string]any
		want   error
	}{
		{"UNKNOWN", nil, ErrUnavailable}, {"PENDING", nil, ErrUnavailable},
		{"UNKNOWN", map[string]any{"version": 1}, ErrProfile},
		{"REJECTED", map[string]any{"code": "DENIED"}, ErrConflict},
		{"REJECTED", map[string]any{"code": "IDEMPOTENCY_KEY_REUSE"}, ErrKeyReuse},
		{"REJECTED", map[string]any{"code": "private text"}, ErrProfile},
		{"REJECTED", map[string]any{"code": "ONB_COMMAND_KEY_CONFLICT"}, ErrKeyReuse},
		{"REJECTED", nil, ErrProfile}, {"SUCCEEDED", nil, ErrProfile},
		{"SUCCEEDED", map[string]any{"practiceRef": v["propose"].(map[string]any)["practiceRef"], "state": "PROJECTED", "version": 3}, nil},
		{"PENDING", map[string]any{"requestHash": "wrong"}, ErrKeyReuse},
	} {
		body := map[string]any{"status": tc.status, "requestHash": hash}
		for k, x := range tc.extra {
			body[k] = x
		}
		raw, _ := json.Marshal(body)
		if _, err := ownerReceipt(raw, hash); err != tc.want {
			t.Fatal(tc.status, err)
		}
	}
}

func BenchmarkRowModelV2Compare(b *testing.B) {
	raw, err := os.ReadFile("../../contracts/ouf.row-model.v2/casi-riferimento/prima.json")
	var fixture struct{ Model json.RawMessage }
	var model RowModel
	if err != nil || json.Unmarshal(raw, &fixture) != nil || json.Unmarshal(fixture.Model, &model) != nil {
		b.Fatal(err)
	}
	var samples []time.Duration
	for b.Loop() {
		at := time.Now()
		m, err := parseRowModel(fixture.Model, model.Catalog, rowV2)
		if err != nil {
			b.Fatal(err)
		}
		result := RowResult{Model: m, Progress: m.progress()}
		if _, err = json.Marshal(result.Items(RowAction{View: "COMPARE"})); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(at))
	}
	slices.Sort(samples)
	b.ReportMetric(float64(samples[(len(samples)*99-1)/100].Microseconds()), "us/p99")
}

func verifyRowHashes(t *testing.T) {
	var hashes map[string]string
	if err := json.Unmarshal(rowV2Fixture(t, "impronte"), &hashes); err != nil || len(hashes) != 51 {
		t.Fatal(err)
	}
	for f, want := range hashes {
		raw := rowV2Fixture(t, f[:len(f)-5])
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var x any
		if !ValidEvidenceJSON(raw) || d.Decode(&x) != nil {
			t.Fatal(f)
		}
		if got, err := rowHash(x); err != nil || got != want {
			t.Fatal(f, got, err)
		}
	}
}

func TestRowModelV2Vectors(t *testing.T) {
	verifyRowHashes(t)
	if _, err := contracts.RowModelV2Schema(); err != nil {
		t.Fatal(err)
	}
	raw := rowV2Fixture(t, "catalogo")
	var catalog RowCatalog
	if err := json.Unmarshal(raw, &catalog); err != nil {
		t.Fatal(err)
	}
	catalog.Hash, _ = rowHash(previewObject(raw))
	var p RowProgress
	for _, name := range []string{"csv", "csv-errore", "esclusione", "array", "array-errore", "decimali", "liste", "prima", "rettifica", "attesa", "numero", "composizione"} {
		var v struct{ Model json.RawMessage }
		if name == "numero" || name == "composizione" {
			v.Model = rowV2Fixture(t, "esempi/"+name)
		} else if err := json.Unmarshal(rowV2Fixture(t, "casi-riferimento/"+name), &v); err != nil {
			t.Fatal(err)
		}
		m, err := parseRowModel(v.Model, catalog, rowV2)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if _, err := ParseRowModel(v.Model, catalog); err == nil {
			t.Fatal("v2 downgrade")
		}
		switch name {
		case "liste":
			checkpoint, err := json.Marshal(m.progress())
			if err != nil {
				t.Fatal(err)
			}
			for _, view := range []string{"SEARCH", "COMPARE"} {
				// Reload both the persisted pins and the owner's immutable CSV
				// snapshot. Never pass a file model through the API_SCHEMA route.
				var saved RowProgress
				snapshot, err := parseRowModel(v.Model, catalog, rowV2)
				if err != nil || json.Unmarshal(checkpoint, &saved) != nil {
					t.Fatal(err)
				}
				resumed, err := saved.reconcile(snapshot)
				if err != nil {
					t.Fatal(err)
				}
				rows := (RowResult{Model: snapshot, Progress: resumed}).Items(RowAction{View: view})
				if len(rows) != 3 || rows[1]["nativeList"].(map[string]any)["scope"] != "serie" || rows[2]["nativeList"].(map[string]any)["listField"] != "lista" || rows[1]["evidence"] != nil {
					t.Fatal(rows)
				}
				wire, _ := json.Marshal(rows)
				if len(rows) > BatchMaxItems || len(wire) > BatchMaxResultBytes || bytes.Contains(wire, []byte("observed")) || bytes.Contains(wire, []byte("frequenciesHash")) {
					t.Fatal("CSV observations exposed")
				}
			}
		case "prima":
			if m.AlternativeHash(0) != previewObject(rowV2Fixture(t, "intento"))["propose"].(map[string]any)["readingHash"] {
				t.Fatal("reading hash")
			}
			p = m.progress()
			if p.Contracts != rowV2Contracts() {
				t.Fatal("lost triple")
			}
		case "rettifica", "attesa":
			p.Current.Station = "THS"
			p.Current.ReadingHash = p.PlanHash
			if name == "rettifica" {
				ch := m.Plan.Change
				ch.Kind = "UNKNOWN"
				if _, err := p.reconcile(m); err == nil {
					t.Fatal("unknown altered facts")
				}
				ch.Kind = "ATTESTED"
				recheck := ch.Recheck
				ch.Recheck = ch.Fields
				if _, err := p.reconcile(m); err == nil {
					t.Fatal("omitted dependent")
				}
				ch.Recheck = recheck
			}
			p, err = p.reconcile(m)
			if err != nil {
				t.Error(name, err)
			}
		}
	}
	for _, name := range []string{"ambigui", "residui", "v1", "lettore", "mix", "dipendenza", "ambito", "copertura", "decimale", "passo", "input"} {
		if _, err := parseRowModel(rowV2Fixture(t, "esempi/no-"+name), catalog, rowV2); err == nil {
			t.Error("accepted", name)
		}
	}
}
