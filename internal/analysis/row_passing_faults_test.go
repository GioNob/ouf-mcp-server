package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func rowWaits(start BatchStart, err error) bool {
	due, _, ok := start.RowWait(err)
	return ok && due.After(time.Now())
}

// rowFaultStore closes an attempt with the same rule as the real store: only
// the code saved by Reconcile, or a receipt still to be read, allows a retry.
type rowFaultStore struct {
	*rowTimeoutBridge
	command  uuid.UUID
	advanced []time.Time
	settled  []orchestration.AttemptOutcome
}

func (b *rowFaultStore) Reserve(ctx context.Context, r orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	d, err := b.rowTimeoutBridge.Reserve(ctx, r)
	if d.SourceAPIRead != nil {
		d.SourceAPIRead.Deadline = time.Now().Add(time.Hour)
	}
	if err == nil && r.OperationClass == "COMMAND" {
		b.command, b.intent.HasAttempt = d.AttemptID, true
	}
	return d, err
}
func (b *rowFaultStore) Reconcile(ctx context.Context, id uuid.UUID, cost orchestration.Cost, o orchestration.AttemptOutcome) error {
	if id == b.command && !o.Success {
		b.intent.Recoverable = slices.Contains([]string{"ONB_API_SOURCE_UNAVAILABLE", "SOURCE_UNAVAILABLE", "SOURCE_RATE_LIMITED"}, o.Code)
		b.intent.Refused = !b.intent.Recoverable
	}
	return b.rowTimeoutBridge.Reconcile(ctx, id, cost, o)
}
func (b *rowFaultStore) SourceAPIIntent(context.Context, orchestration.Identity, string, json.RawMessage) (orchestration.SourceAPIIntent, error) {
	return b.intent, nil
}
func (b *rowFaultStore) AdvanceSourceAPI(_ context.Context, _ orchestration.Identity, _, previous string, after time.Time) error {
	if previous != b.intent.AdmissionKey || !b.intent.Recoverable {
		return orchestration.ErrSourceAPIBudget
	}
	b.advanced = append(b.advanced, after)
	b.intent.AdmissionKey = uuid.NewString()
	b.intent.HasAttempt, b.intent.Recoverable, b.intent.NotBefore = false, false, after
	return nil
}
func (b *rowFaultStore) PauseRowProject(_ context.Context, _ uuid.UUID, until time.Time) error {
	b.intent.HasAttempt, b.intent.Recoverable, b.intent.NotBefore = true, true, until
	return nil
}
func (b *rowFaultStore) SettleSourceAPIDispatch(_ context.Context, _ orchestration.Identity, _, _ string, o orchestration.AttemptOutcome) error {
	b.settled = append(b.settled, o)
	return nil
}

// plainRow is a unit of row model v2 without vocabularies and with a
// proposal already pinned for the owner.
func plainRow(t *testing.T) (Coordinator, *rowFaultStore, BatchStart, orchestration.Identity, context.Context) {
	t.Helper()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "")
	var fixture struct{ Model RowModel }
	if err := json.Unmarshal(rowV2Fixture(t, "casi-riferimento/prima"), &fixture); err != nil {
		t.Fatal(err)
	}
	propose := previewObject(rowV2Fixture(t, "intento"))["propose"].(map[string]any)
	p := RowProgress{Contracts: rowV2Contracts(), ModelID: propose["analysisId"].(string), PracticeRef: propose["practiceRef"].(string), OwnerVersion: 2, ProposalVersion: 2,
		Current: RowReceipt{Station: "PROPOSE", Revision: 1, BasisHash: propose["basisHash"].(string)}}
	unit := fixture.Model.Source.UnitProfileRef
	start := BatchStart{ID: propose["batchId"].(string), Row: &p, Profile: Profile{ProfileID: unit.ProfileID, UnitRef: unit.UnitRef, Version: unit.Version, SchemaHash: unit.SchemaHash}}
	p.Proposal.Key = propose["commandKey"].(string)
	action := RowAction{RowAction: "PROPOSE", ExpectedRevision: 1, BasisHash: p.Current.BasisHash, CommandKey: p.Proposal.Key, Reason: propose["reason"].(string), ReadingHash: propose["readingHash"].(string)}
	p.Proposal.Intent = Digest([]any{SchemaMode, start.ID, action})
	if err := p.PinMutation(start, action); err != nil {
		t.Fatal(err)
	}
	body, err := p.MutationArguments(start)
	if err != nil {
		t.Fatal(err)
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
	b := &rowFaultStore{rowTimeoutBridge: &rowTimeoutBridge{intent: orchestration.SourceAPIIntent{Arguments: body, AdmissionKey: p.Proposal.Key, Deadline: time.Now().Add(time.Hour)}}}
	b.decision = orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "fixture", BundleID: "fixture", BundleVersion: 1}
	start.Epoch = decisionEpoch(b.decision)
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32)}}
	return c, b, start, i, WithBatchMandateGateway(t.Context(), tableReviewMandateCheck{view: view, onRead: func() {}})
}

// Without vocabularies a brief fault of the owner, the network, IAM or the
// policy is still a wait: nobody has to intervene and nothing is lost.
func TestRowFaultWithoutVocabulariesIsAWait(t *testing.T) {
	c, b, start, i, ctx := plainRow(t)
	body := b.intent.Arguments
	faults := faults255()
	for _, name := range []string{"network", "iam", "policy", "408", "425", "429120", "500", "502", "503invalid", "504120"} {
		f, ok := faults[name]
		if !ok {
			t.Fatal(name)
		}
		for _, op := range []orchestration.RowOperation{orchestration.RowRead, orchestration.RowReconcile, orchestration.RowPropose} {
			c.Service = f.service(&b.tableAdoptionBridge, b)
			b.intent = orchestration.SourceAPIIntent{Arguments: body, AdmissionKey: start.Row.Proposal.Key, Deadline: time.Now().Add(time.Hour)}
			var args any = json.RawMessage(body)
			if op != orchestration.RowPropose {
				args = start.Row.reconcileArgs(start.ID)
			}
			if _, err := c.rowCall(ctx, i, start, op, args, start.Row.Proposal.Key); !rowWaits(start, err) {
				t.Errorf("%s, operation %d: %v", name, op, err)
			}
			if b.intent.Refused {
				t.Errorf("%s, operation %d: taken as a refusal", name, op)
			}
		}
	}
}

// The answer to a command is lost and the owner never got it: the receipt is
// absent, the command leaves again by itself and the practice proceeds.
func TestLostRowCommandLeavesAgain(t *testing.T) {
	c, b, start, i, ctx := plainRow(t)
	sent, lost := 0, true
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation == orchestration.RowReconcile {
			raw, _ := json.Marshal(map[string]any{"status": "UNKNOWN", "requestHash": start.Row.Mutation.RequestHash})
			return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
		}
		sent++
		if lost {
			return orchestration.GatewayResponse{}, context.DeadlineExceeded
		}
		raw, _ := json.Marshal(map[string]any{"practiceRef": start.Row.PracticeRef, "version": 3, "state": "PROJECTED", "next": map[string]any{"contract": "ouf.next-step.v1", "action": "BLOCKED"}})
		return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
	}
	step := func() (RowProgress, int64, error) {
		b.intent.NotBefore = time.Time{} // The pause has passed.
		p, _, version, err := c.recoverRow(ctx, i, b, start, RowAction{})
		return p, version, err
	}
	if _, _, err := step(); !rowWaits(start, err) || sent != 1 {
		t.Fatal("lost answer", err)
	}
	if _, _, _, err := c.recoverRow(ctx, i, b, start, RowAction{}); !rowWaits(start, err) || len(b.calls) != 1 {
		t.Fatal("asked again before the pause ended", err, len(b.calls))
	}
	lost = false
	if _, _, err := step(); !rowWaits(start, err) || len(b.advanced) != 1 || sent != 1 {
		t.Fatal("absent receipt", err, b.advanced, sent)
	}
	p, version, err := step()
	if err != nil || version != 3 || p.Mutation != nil || p.Current.Station != "VERIFY" || sent != 2 {
		t.Fatal("no resumption", err, version, sent)
	}
}

// While our own dispatch may still be on its way, nothing is sent twice.
func TestRowCommandOnItsWayIsNotRepeated(t *testing.T) {
	c, b, start, i, ctx := plainRow(t)
	b.intent.HasAttempt = true
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if r.RowOperation != orchestration.RowReconcile {
			t.Error("sent twice")
		}
		raw, _ := json.Marshal(map[string]any{"status": "UNKNOWN", "requestHash": start.Row.Mutation.RequestHash})
		return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
	}
	if _, _, _, err := c.recoverRow(ctx, i, b, start, RowAction{}); !rowWaits(start, err) || len(b.advanced) != 0 {
		t.Fatal(err)
	}
}

// A real refusal is still final: it never becomes a wait.
func TestRowRefusalWithoutVocabulariesStaysFinal(t *testing.T) {
	c, b, start, i, ctx := plainRow(t)
	for status, want := range map[int]error{400: ErrUnavailable, 403: ErrScope, 409: ErrConflict} {
		b.execute = func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			return orchestration.GatewayResponse{Status: status, Problem: &orchestration.Problem{Status: status, Code: "ROW_STALE_VERSION"}}, nil
		}
		b.intent.HasAttempt, b.intent.AdmissionKey = false, uuid.NewString()
		_, _, _, err := c.recoverRow(ctx, i, b, start, RowAction{})
		if !errors.Is(err, want) || rowWaits(start, err) {
			t.Fatal(status, err)
		}
	}
}

// A proposal that the owner did not take ends alone: with the owner's reason,
// or without any receipt when the owner refused before keeping one.
func TestRefusedRowProposalEndsAlone(t *testing.T) {
	c, b, start, i, ctx := plainRow(t)
	reply := map[string]any{"requestHash": start.Row.Mutation.RequestHash}
	b.execute = func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		raw, _ := json.Marshal(reply)
		return orchestration.GatewayResponse{Status: 200, Body: raw}, nil
	}
	b.intent.HasAttempt, b.intent.Refused = true, true
	for status, code := range map[string]string{"UNKNOWN": ErrConflict.Error(), "REJECTED": "ROW_STALE_VERSION"} {
		reply["status"] = status
		delete(reply, "code")
		if status == "REJECTED" {
			reply["code"] = code
		}
		_, _, _, err := c.recoverRow(ctx, i, b, start, RowAction{})
		if !ProposalRefused(err) || SafeError(err) != code {
			t.Fatal(status, err)
		}
	}
	if p := start.Row.withoutProposal(); p.Mutation != nil || p.Proposal.Key != "" || p.ProposalVersion != 0 || p.Current != start.Row.Current || p.PracticeRef != start.Row.PracticeRef {
		t.Fatal(p)
	}
}
