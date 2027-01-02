package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// RowWait carries both durable API budgets and pre-dispatch waits to the chat.
func (s BatchStart) RowWait(err error) (due, end time.Time, ok bool) {
	if s.Row == nil {
		return
	}
	end = time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)
	var b *orchestration.SourceAPIReadBudget
	if errors.As(err, &b) {
		if b.Exhausted {
			return
		}
		if b.Deadline.Before(end) {
			end = b.Deadline
		}
		due = b.NotBefore
	} else if d := orchestration.DecisionFromError(err); d.Action() == orchestration.Wait {
		due = d.Due()
	} else if !d.Valid() && orchestration.ExchangeTransient(0, err) {
		// IAM or the policy did not answer, or a sent command has no receipt
		// yet: the next read asks again and reconciles.
		return s.RowWait(s.rowPause(time.Time{}))
	}
	return due, end, !due.IsZero() && due.Before(end)
}

// rowPause waits for an owner that cannot answer now. The mandate ends it.
func (s BatchStart) rowPause(due time.Time) error {
	b := &orchestration.SourceAPIReadBudget{Attempts: 1, Deadline: time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)}
	b.Schedule(time.Now(), PracticeTimeout, &orchestration.Problem{}, nil)
	b.NotBefore = maxTime(b.NotBefore, due)
	return b
}

// Private owner calls still pass through the normal authorization, admission,
// command intent and bounded read recovery paths. No owner I/O under SQL locks.
func (c Coordinator) rowCall(ctx context.Context, i orchestration.Identity, start BatchStart, op orchestration.RowOperation, args any, key string) (orchestration.Result, error) {
	var zero orchestration.Result
	tool, class, limit := "source.api.prepare", "COMMAND", int64(65536)
	var budget string
	var intent *orchestration.SourceAPIIntent
	if op == orchestration.RowRead || op == orchestration.RowReconcile {
		tool, class, limit = "source.api.read", "READ", 1<<20
		key, budget = uuid.NewString(), orchestration.ManagedSchemaBudgetProfile
	} else {
		intent = &orchestration.SourceAPIIntent{}
	}
	cap, ok := Find(c.Manifest, tool)
	if !ok || cap.PublicationState != "ACTIVE" || cap.OperationClass != class || cap.Owner != "onboarding" ||
		cap.CapabilityID != "ouf."+tool || cap.RequiredAuthorization != cap.CapabilityID ||
		!slices.Contains(i.Scopes, cap.CapabilityID) || !start.Row.Contracts.Enabled() {
		return zero, ErrScope
	}
	checksum, err := c.Manifest.Checksum()
	if err != nil {
		return zero, err
	}
	body, err := json.Marshal(args)
	exchange := len(start.Row.CodelistProposals) > 0
	if exchange && err == nil {
		body, err = canonicalCSVArguments(body)
	}
	maxRequest := 65536
	if apiV2(start.Row.CodelistProposals) {
		maxRequest, limit = 2<<20, 2<<20
	}
	if err != nil || len(body) > maxRequest {
		return zero, ErrInvalid
	}
	if err = c.steadyEpoch(ctx, i, start); err != nil {
		return zero, err
	}
	if err = VerifyTableMandate(ctx, start); err != nil {
		return zero, err
	}
	// A read can expose a cached receipt or a THS link. The original
	// command permission may have been withdrawn since reconciliation.
	needsPrepare := op == orchestration.RowRead && start.Row.Contracts.Model == rowV2
	if needsPrepare {
		if err = c.checkPrepare(ctx, i, start); err != nil {
			return zero, err
		}
	}
	projectRef := rowProjectRef
	if start.Row.Contracts.Model == rowV2 {
		projectRef = func(raw []byte) *uuid.UUID {
			if _, err := rowCommandReply(raw, *start.Row); err != nil {
				return nil
			}
			return rowProjectRef(raw)
		}
	}
	r, err := c.Service.Call(ctx, orchestration.Invocation{
		// recoverRow has verified the saved mutation and its owner key.
		ServerCheck: op == orchestration.RowReconcile && start.Row.Mutation != nil && Digest(args) == Digest(start.Row.reconcileArgs(start.ID)),
		CodelistV2:  apiV2(start.Row.CodelistProposals), CodelistExchange: exchange, RowOperation: op, RowProjectRef: projectRef, SourceAPIIntent: intent, BudgetProfile: budget, Identity: i, CapabilityID: cap.CapabilityID, Owner: cap.Owner, OperationClass: class,
		GatewayBindingRef: cap.GatewayBindingRef, ManifestChecksum: checksum, Arguments: body, IdempotencyKey: key, CorrelationID: uuid.NewString(),
		Window: orchestration.AdmissionWindow, Timeout: manifest.OwnerTimeout(cap.CapabilityID, true), RetryThreshold: orchestration.AdmissionRetryThreshold,
		Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: limit},
		CheckDecision: func(d orchestration.AuthorizationDecision) error {
			if err := steadyDecision(start.Epoch)(d); err != nil {
				return err
			}
			return start.checkRowSelection(i.TenantID)
		},
	})
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return zero, ErrKeyReuse
	}
	if err != nil {
		if !errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) && orchestration.ExchangeTransient(r.Observation.Status, err) {
			if exchange {
				return zero, attemptFailure(ownerDecision(orchestration.ReadOwner, r.Observation, err, time.Now()), err)
			}
			return zero, start.rowPause(r.Observation.Due)
		}
		return zero, err
	}
	if err = c.steadyEpoch(ctx, i, start); err != nil {
		return zero, err
	}
	if err = VerifyTableMandate(ctx, start); err != nil {
		return zero, err
	}
	if needsPrepare {
		if err = c.checkPrepare(ctx, i, start); err != nil {
			return zero, err
		}
	}
	if r.Replay && r.Problem == nil && (intent == nil || r.AttemptState != "SUCCEEDED") {
		if intent != nil && start.Row.Mutation != nil {
			return zero, start.rowPause(r.Observation.Due) // The next read asks for the receipt.
		}
		return zero, ErrUnavailable
	}
	if p := r.Problem; p != nil {
		if exchange && op == orchestration.RowProject && p.Status == 422 {
			refusal, err := abstention(r.Body, apiFields(start.Row.CodelistProposals, nil), apiV2(start.Row.CodelistProposals), apiV3(start.Row.CodelistProposals))
			if err != nil {
				return zero, err
			}
			return zero, refusal
		}
		switch {
		case p.Status == 401 || p.Status == 403:
			return zero, ErrScope
		case p.Code == "ONB_COMMAND_KEY_CONFLICT" || p.Code == "IDEMPOTENCY_KEY_REUSE":
			return zero, ErrKeyReuse
		case p.Status == 409:
			return zero, ErrConflict
		case intent != nil && orchestration.SourceAPITransient(p):
			// Only typed, definitive owner refusals can get here. Ambiguous
			// dispatches remain fenced by the original admission for reconciliation.
			b := orchestration.SourceAPIReadBudget{Attempts: intent.Generation, Deadline: intent.Deadline}
			b.Schedule(time.Now(), PracticeTimeout, p, r.Body)
			if !b.Exhausted {
				if err := c.Service.Admission.(orchestration.SourceAPIIntents).AdvanceSourceAPI(ctx, i, key, intent.AdmissionKey, b.NotBefore); err != nil {
					return zero, err
				}
			}
			return zero, &b
		}
		if orchestration.SourceAPITransient(p) {
			if exchange {
				return zero, attemptFailure(ownerDecision(orchestration.ReadOwner, r.Observation, nil, time.Now()), nil)
			}
			return zero, start.rowPause(r.Observation.Due)
		}
		return zero, ErrUnavailable
	}
	return r, nil
}

// A command acknowledges a version only. The model, proofs and any links
// must come from a fresh read at or beyond this version.
func rowCommandReply(raw []byte, p RowProgress) (reconcileReply, error) {
	var r reconcileReply
	var fields map[string]json.RawMessage
	c, valid := orchestration.ReadCSVContinuation(raw)
	r.continuation = c
	if !valid || len(raw) > 65536 || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil || c == nil && len(fields) != 4 ||
		fields["practiceRef"] == nil || fields["version"] == nil || fields["state"] == nil || !rowOwnerNext(fields["next"]) ||
		json.Unmarshal(raw, &r) != nil || !CanonicalUUID(r.PracticeRef) || r.PracticeRef == uuid.Nil.String() ||
		strings.TrimSpace(r.State) == "" || r.Version < 1 {
		return r, ErrProfile
	}
	if r.PracticeRef == p.ModelID || p.PracticeRef != "" && r.PracticeRef != p.PracticeRef || r.Version <= p.OwnerVersion {
		return r, ErrConflict
	}
	return r, nil
}

func rowOwnerNext(raw json.RawMessage) bool {
	var step struct{ Contract, Action string }
	return json.Unmarshal(raw, &step) == nil && step.Contract == "ouf.next-step.v1" && strings.TrimSpace(step.Action) != ""
}

func (c Coordinator) dispatchRowMutation(ctx context.Context, i orchestration.Identity, start BatchStart) (reconcileReply, error) {
	p := start.Row
	args, err := p.MutationArguments(start)
	if err != nil {
		return reconcileReply{}, err
	}
	op := orchestration.RowProject
	if p.Mutation.Operation == "PROPOSE" {
		op = orchestration.RowPropose
	}
	r, err := c.rowCall(ctx, i, start, op, args, p.Mutation.CommandKey)
	if err != nil {
		return reconcileReply{}, err
	}
	if r.Replay {
		// Local admission has no owner version. Keep the durable fence for reconcile.
		return reconcileReply{}, start.rowPause(r.Observation.Due)
	}
	return rowCommandReply(r.Body, *p)
}

func (c Coordinator) projectRow(ctx context.Context, i orchestration.Identity, start BatchStart) (string, error) {
	// Model UUID is immutable across attempts and doubles as the transport
	// idempotency key. The saved proposals are part of the same intent.
	r, err := c.rowCall(ctx, i, start, orchestration.RowProject, projectArgs(start), start.Row.ModelID)
	if err != nil {
		return "", err
	}
	if r.Replay {
		if r.ResultID == nil || *r.ResultID == uuid.Nil {
			return "", ErrConflict
		}
		return r.ResultID.String(), nil
	}
	ref := rowProjectRef(r.Body)
	if ref == nil {
		return "", ErrProfile
	}
	return ref.String(), nil
}

// Use the same validation before ordinary reconciliation and after dispatch.
// A malformed success must never become a valid reference on the next call.
func rowProjectRef(raw []byte) *uuid.UUID {
	var reply map[string]json.RawMessage
	var practice string
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &reply) != nil || json.Unmarshal(reply["practiceRef"], &practice) != nil {
		return nil
	}
	id, err := uuid.Parse(practice)
	if err != nil || id == uuid.Nil || id.String() != practice {
		return nil
	}
	return &id
}

func (c Coordinator) proposeRow(ctx context.Context, i orchestration.Identity, start BatchStart, a RowAction) error {
	p := start.Row
	_, err := c.rowCall(ctx, i, start, orchestration.RowPropose, proposeArgs(start.ID, *p, a), a.CommandKey)
	return err
}

type rowReadReply struct {
	AnalysisID, State, PracticeRef string
	Version                        int64
	Next, Model                    json.RawMessage
	EvidenceVerified               bool
	VerifiedReceiptRef             string
	VerifiedCatalog                RowCatalog
	ReviewURL                      string
	ReviewExpiresAt                time.Time
}

func (c Coordinator) readRow(ctx context.Context, i orchestration.Identity, start BatchStart) (*RowModel, RowProgress, error) {
	p := *start.Row
	r, err := c.rowCall(ctx, i, start, orchestration.RowRead, map[string]any{
		"batchId": start.ID, "analysisId": p.ModelID, "practiceRef": p.PracticeRef, "unitProfileRef": start.Profile.unitProfileRef(),
		"view": "ROW_MODEL", "contract": p.Contracts.contract(),
	}, "")
	if err != nil {
		return nil, p, err
	}
	var reply rowReadReply
	if !ValidEvidenceJSON(r.Body) || json.Unmarshal(r.Body, &reply) != nil || reply.AnalysisID != start.ID ||
		reply.PracticeRef != "" && reply.PracticeRef != p.PracticeRef || reply.Version < 1 || reply.Version < p.OwnerVersion ||
		reply.State == "" || len(reply.Next) == 0 {
		return nil, p, ErrProfile
	}
	if p.Contracts.Model == rowV2 {
		if len(p.CodelistProposals) > 0 {
			err := p.readSummaries(r.Body, reply)
			return nil, p, err
		}
		// Reject unexpected data on this metadata-only boundary. Owner next is
		// checked for presence and never interpreted as an MCP instruction.
		var fields map[string]json.RawMessage
		if json.Unmarshal(r.Body, &fields) != nil || !rowOwnerNext(reply.Next) {
			return nil, p, ErrProfile
		}
		for name := range fields {
			switch name {
			case "analysisId", "practiceRef", "version", "state", "next", "model", "verifiedCatalog", "evidenceVerified", "verifiedReceiptRef", "reviewUrl", "reviewExpiresAt":
			default:
				return nil, p, ErrProfile
			}
		}
		if reply.State == "DA_RIVEDERE" && len(fields) != 4 {
			return nil, p, ErrProfile
		}
	}
	p.ReviewURL, p.ReviewExpires = "", time.Time{}
	p.OwnerVersion = reply.Version
	switch reply.State {
	case "DA_RIVEDERE":
		if p.Contracts.Model != rowV2 {
			return nil, p, ErrProfile
		}
		fallthrough
	case "PROJECTED", "CHANGES_REQUESTED", "INVALIDATED":
		if reply.ReviewURL != "" || !reply.ReviewExpiresAt.IsZero() || reply.VerifiedReceiptRef != "" {
			return nil, p, ErrProfile
		}
		// Retain the previous pins solely to verify the next change, never
		// return old fields, owner instructions, a receipt or a review link.
		if p.Contracts.Model == rowV2 {
			if len(reply.Model) != 0 || reply.EvidenceVerified || reply.VerifiedCatalog != (RowCatalog{}) {
				return nil, p, ErrProfile
			}
			p.Pending = RowPage{}
			p.ReceiptRef = ""
		}
		p.Suspended = reply.State
		return nil, p, nil
	}
	if !reply.EvidenceVerified || reply.VerifiedCatalog.Hash != p.CatalogHash {
		return nil, p, ErrProfile
	}
	m, err := parseRowModel(reply.Model, reply.VerifiedCatalog, p.Contracts.contract())
	if err != nil || m.Source.Mode != "SCHEMA" || m.Source.UnitProfileRef != *start.Profile.unitProfileRef() || m.Tenant != i.TenantID || m.AnalysisID != p.ModelID {
		return nil, p, ErrProfile
	}
	for _, l := range m.Plan.Leaves {
		if (l.DataAccessLabel != "OPEN" && l.DataAccessLabel != "ANONYMOUS") || strings.TrimSpace(l.AccessReason) == "" {
			return nil, p, ErrScope
		}
	}
	if (m.Revision != start.Row.Current.Revision || start.Row.Suspended == "DA_RIVEDERE") && reply.Version == start.Row.OwnerVersion {
		return nil, p, ErrConflict
	}
	if (reply.State == "ATTESA_LOTTO") != (m.Result.Status == "ATTESA_LOTTO") {
		return nil, p, ErrConflict
	}
	if p.Contracts.Model == rowV2 && (m.Result.Status == "ATTESA_LOTTO") != (m.Result.Approval != nil) {
		return nil, p, ErrConflict
	}
	if a := m.Result.Approval; a != nil {
		if strings.TrimSpace(a.ReceiptRef) == "" || a.ReceiptRef != reply.VerifiedReceiptRef || reply.ReviewURL != "" || !reply.ReviewExpiresAt.IsZero() {
			return nil, p, ErrConflict
		}
	} else if reply.VerifiedReceiptRef != "" {
		return nil, p, ErrConflict
	}
	if reply.ReviewURL != "" || !reply.ReviewExpiresAt.IsZero() {
		u, err := url.Parse(reply.ReviewURL)
		if m.Result.Status != "VERIFICATO_SU_SCHEMA" || err != nil || u.Fragment != "" || !AtReviewOrigin(p.ReviewOrigin, reply.ReviewURL) || !time.Now().Before(reply.ReviewExpiresAt) {
			return nil, p, ErrProfile
		}
		m.ReviewURL, m.ReviewExpires = reply.ReviewURL, reply.ReviewExpiresAt
	}
	p, err = p.reconcile(m)
	if err != nil {
		return nil, p, err
	}
	p.ReviewURL, p.ReviewExpires = m.ReviewURL, m.ReviewExpires
	return m, p, nil
}
