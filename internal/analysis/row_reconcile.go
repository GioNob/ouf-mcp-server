package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Private owner intent, distinct from both the local decision digest and
// the SHA-256 of the transport bytes. Never serialize this into a chat page.
type RowMutation struct {
	Operation, CommandKey, RequestHash string
	ReadingHash, Reason                string
}

func projectArgs(start BatchStart) map[string]any {
	args := map[string]any{"batchId": start.ID, "analysisId": start.Row.ModelID, "unitProfileRef": start.Profile.unitProfileRef(), "expectedVersion": 0}
	if len(start.Row.CodelistProposals) > 0 {
		args["codelistProposals"] = start.Row.CodelistProposals
	}
	return args
}

func proposeArgs(id string, p RowProgress, a RowAction) map[string]any {
	return map[string]any{
		"batchId": id, "analysisId": p.ModelID, "practiceRef": p.PracticeRef, "expectedVersion": p.ProposalVersion,
		"expectedRevision": a.ExpectedRevision, "basisHash": a.BasisHash, "commandKey": a.CommandKey, "readingHash": a.ReadingHash, "reason": a.Reason,
	}
}

func mutationHash(operation string, args map[string]any) (string, error) {
	body, err := json.Marshal(args)
	if err != nil || !ValidEvidenceJSON(body) {
		return "", ErrInvalid
	}
	return rowHash([]any{operation, previewObject(body)})
}

// MutationArguments rebuilds the exact private body for the atomic intent insert.
func (p RowProgress) MutationArguments(start BatchStart) (json.RawMessage, error) {
	m := p.Mutation
	if m == nil || p.Contracts != rowV2Contracts() {
		return nil, ErrProfile
	}
	args := projectArgs(start)
	switch m.Operation {
	case "PROJECT":
		if p.PracticeRef != "" || m.CommandKey != p.ModelID {
			return nil, ErrConflict
		}
	case "PROPOSE":
		if m.CommandKey != p.Proposal.Key || p.ProposalVersion != p.OwnerVersion {
			return nil, ErrConflict
		}
		args = proposeArgs(start.ID, p, p.proposalAction())
	default:
		return nil, ErrProfile
	}
	if h, err := mutationHash(m.Operation, args); err != nil || h != m.RequestHash {
		return nil, ErrConflict
	}
	body, err := json.Marshal(args)
	if err == nil && len(p.CodelistProposals) > 0 {
		return canonicalCSVArguments(body)
	}
	return body, err
}

func (p RowProgress) proposalAction() RowAction {
	return RowAction{RowAction: "PROPOSE", CommandKey: p.Proposal.Key, ExpectedRevision: p.Current.Revision, BasisHash: p.Current.BasisHash, ReadingHash: p.Mutation.ReadingHash, Reason: p.Mutation.Reason}
}

// PinMutation binds the command to the verified owner revision before dispatch.
func (p *RowProgress) PinMutation(start BatchStart, a RowAction) error {
	if p.Contracts != rowV2Contracts() || (a.RowAction != "" && a.RowAction != "PROPOSE") {
		return ErrProfile
	}
	op, key, args := "PROJECT", p.ModelID, projectArgs(start)
	if a.RowAction == "PROPOSE" {
		op, key, args = "PROPOSE", a.CommandKey, proposeArgs(start.ID, *p, a)
	}
	h, err := mutationHash(op, args)
	if err != nil {
		return err
	}
	p.Mutation = &RowMutation{Operation: op, CommandKey: key, RequestHash: h, ReadingHash: a.ReadingHash, Reason: a.Reason}
	return nil
}

func (c Coordinator) checkPrepare(ctx context.Context, i orchestration.Identity, start BatchStart) error {
	cap, ok := Find(c.Manifest, "source.api.prepare")
	if !ok || cap.PublicationState != "ACTIVE" || cap.Owner != "onboarding" || cap.OperationClass != "COMMAND" ||
		cap.CapabilityID != "ouf.source.api.prepare" || cap.RequiredAuthorization != cap.CapabilityID || !slices.Contains(i.Scopes, cap.CapabilityID) {
		return ErrScope
	}
	d, err := c.decision(ctx, i, cap)
	if err != nil {
		return err
	}
	return steadyDecision(start.Epoch)(d)
}

type reconcileReply struct {
	continuation                                  *orchestration.CSVContinuation
	Status, RequestHash, PracticeRef, State, Code string
	Version                                       int64
}

// Only an owner reason code may cross the chat boundary, never owner prose.
var rowReasonCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)

type rowRejection struct{ code string }

func (e rowRejection) Error() string { return e.code }
func (e rowRejection) Unwrap() error { return ErrConflict }

// proposalRefused ends a proposal that the owner did not take. RowStep clears
// it, so the practice stays readable and another proposal can follow.
type proposalRefused struct{ error }

func (e proposalRefused) Unwrap() error { return e.error }

// ProposalRefused reports whether only the proposal ended, not the practice.
func ProposalRefused(err error) bool {
	var refused proposalRefused
	return errors.As(err, &refused)
}

func (p RowProgress) withoutProposal() RowProgress {
	p.Mutation, p.Proposal, p.ProposalVersion = nil, RowCommand{}, 0
	return p
}

func ownerReceipt(raw []byte, hash string) (reconcileReply, error) {
	var r reconcileReply
	var fields map[string]json.RawMessage
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil || json.Unmarshal(raw, &r) != nil || fields["status"] == nil || fields["requestHash"] == nil {
		return r, ErrProfile
	}
	if r.RequestHash != hash {
		return r, ErrKeyReuse
	}
	c, valid := orchestration.ReadCSVContinuation(raw)
	if !valid {
		return r, ErrProfile
	}
	r.continuation = c
	switch r.Status {
	case "UNKNOWN", "PENDING":
		if c == nil && len(fields) != 2 {
			return r, ErrProfile
		}
		return r, ErrUnavailable
	case "REJECTED":
		if c == nil && len(fields) != 3 || fields["code"] == nil || !rowReasonCode.MatchString(r.Code) {
			return r, ErrProfile
		}
		if r.Code == "IDEMPOTENCY_KEY_REUSE" || r.Code == "ONB_COMMAND_KEY_CONFLICT" {
			return r, ErrKeyReuse
		}
		return r, ErrConflict
	case "SUCCEEDED":
		if c == nil && len(fields) != 5 || fields["practiceRef"] == nil || fields["version"] == nil || fields["state"] == nil ||
			r.Version < 1 || strings.TrimSpace(r.State) == "" || !CanonicalUUID(r.PracticeRef) || r.PracticeRef == uuid.Nil.String() {
			return r, ErrProfile
		}
		return r, nil
	default:
		return r, ErrProfile
	}
}

// Resume on a read, including from another chat. Rebuild the original
// arguments from the fenced checkpoint, never from new caller input.
func (c Coordinator) recoverRow(ctx context.Context, i orchestration.Identity, store RowStore, start BatchStart, a RowAction) (RowProgress, RowCommand, int64, error) {
	p := *start.Row
	var cmd RowCommand
	mut := p.Mutation
	if p.Contracts != rowV2Contracts() || mut == nil {
		return p, cmd, 0, ErrProfile
	}
	var original RowAction
	if mut.Operation == "PROPOSE" {
		cmd = p.Proposal
		original = p.proposalAction()
		if p.Current.Station != "PROPOSE" || p.ProposalVersion != p.OwnerVersion || cmd.Intent != Digest([]any{SchemaMode, start.ID, original}) {
			return p, cmd, 0, ErrConflict
		}
		if a.RowAction != "" && a != original {
			if a.CommandKey == cmd.Key {
				return p, cmd, 0, ErrKeyReuse
			}
			return p, cmd, 0, ErrConflict
		}
	} else if mut.Operation != "PROJECT" || p.PracticeRef != "" || a.RowAction != "" {
		return p, cmd, 0, ErrConflict
	}
	if _, err := p.MutationArguments(start); err != nil {
		return p, cmd, 0, ErrConflict
	}
	if err := c.checkPrepare(ctx, i, start); err != nil {
		return p, cmd, 0, err
	}
	intents, ok := c.Service.Admission.(orchestration.SourceAPIIntents)
	if !ok {
		return p, cmd, 0, ErrUnavailable
	}
	intent, err := intents.SourceAPIIntent(ctx, i, mut.CommandKey, nil)
	if err != nil {
		return p, cmd, 0, err
	}
	if len(p.CodelistProposals) > 0 {
		// SaveRowProgress inserts the intent atomically with the mutation.
		if intent.AdmissionKey == "" {
			return p, cmd, 0, ErrConflict
		}
		if !time.Now().Add(10 * time.Second).Before(intent.Deadline) {
			return p, cmd, 0, orchestration.ErrSourceAPIBudget
		}
	}
	if time.Now().Before(intent.NotBefore) {
		return p, cmd, 0, &orchestration.SourceAPIReadBudget{Attempts: intent.Generation, Deadline: intent.Deadline, NotBefore: intent.NotBefore}
	}
	if intent.AdmissionKey != "" {
		h, err := mutationHash(mut.Operation, previewObject(intent.Arguments))
		if err != nil || h != mut.RequestHash {
			return p, cmd, 0, ErrKeyReuse
		}
	}
	if mut.Operation == "PROJECT" && len(p.CodelistProposals) > 0 && intent.AdmissionKey != "" && intent.HasAttempt && len(intent.CodelistAbstention) > 0 {
		refusal, err := abstention(intent.CodelistAbstention, apiFields(p.CodelistProposals, nil), apiV2(p.CodelistProposals), apiV3(p.CodelistProposals))
		if err != nil {
			return p, cmd, 0, err
		}
		return p, cmd, 0, refusal
	}
	var receipt reconcileReply
	if intent.AdmissionKey != "" && !intent.HasAttempt {
		// Crash before admission, or a fresh generation after a definitive
		// transient refusal. Reserve enforces the same key, deadline and backoff.
		receipt, err = c.dispatchRowMutation(ctx, i, start)
	} else {
		receipt, err = c.lookupRowReceipt(ctx, i, store, start, intent)
	}
	if err != nil {
		return p, cmd, 0, err
	}
	p.PracticeRef = receipt.PracticeRef
	if cmd.Key != "" {
		p.Current.Station, p.Current.ReadingHash, p.Reason = "VERIFY", mut.ReadingHash, mut.Reason
		p.Proposal, p.ProposalVersion = RowCommand{}, 0
	}
	p.Mutation = nil
	// RowStep must reread the practice at least at this version before
	// persisting the result. A failed read leaves the original fence intact.
	return p, cmd, receipt.Version, nil
}

func (p RowProgress) reconcileArgs(batchID string) map[string]any {
	mut := p.Mutation
	args := map[string]any{
		"batchId": batchID, "analysisId": p.ModelID, "operation": mut.Operation, "commandKey": mut.CommandKey, "requestHash": mut.RequestHash,
	}
	if p.PracticeRef != "" {
		args["practiceRef"] = p.PracticeRef
	}
	return args
}

func (c Coordinator) lookupRowReceipt(ctx context.Context, i orchestration.Identity, store RowStore, start BatchStart, intent orchestration.SourceAPIIntent) (reconcileReply, error) {
	p := start.Row
	mut := p.Mutation
	r, err := c.rowCall(ctx, i, start, orchestration.RowReconcile, p.reconcileArgs(start.ID), "")
	if err != nil {
		return reconcileReply{}, err
	}
	if err := c.checkPrepare(ctx, i, start); err != nil {
		return reconcileReply{}, err
	}
	receipt, err := ownerReceipt(r.Body, mut.RequestHash)
	if err == ErrUnavailable && receipt.Status == "UNKNOWN" && intent.Refused {
		// The answer came back and the owner kept nothing of it.
		if mut.Operation == "PROPOSE" {
			return receipt, proposalRefused{ErrConflict}
		}
		return receipt, ErrUnavailable
	}
	if err == ErrUnavailable && receipt.Status == "UNKNOWN" && intent.AdmissionKey != "" && !intent.Recoverable {
		// Our own dispatch may still be on its way: only maintenance can close it.
		return receipt, start.rowPause(time.Time{})
	}
	if err == ErrUnavailable && receipt.Status == "UNKNOWN" && intent.Recoverable {
		b := &orchestration.SourceAPIReadBudget{Attempts: intent.Generation, Deadline: intent.Deadline}
		b.Schedule(time.Now(), 10*time.Second, &orchestration.Problem{}, nil)
		if !b.Exhausted {
			if e := c.Service.Admission.(orchestration.SourceAPIIntents).AdvanceSourceAPI(ctx, i, mut.CommandKey, intent.AdmissionKey, b.NotBefore); e != nil {
				return receipt, e
			}
		}
		return receipt, b
	}
	if err != nil && !(err == ErrConflict && receipt.Status == "REJECTED") {
		return receipt, err
	}
	if err == nil && (receipt.PracticeRef == p.ModelID || p.PracticeRef != "" && (receipt.PracticeRef != p.PracticeRef || receipt.Version <= p.ProposalVersion)) {
		return receipt, ErrConflict
	}
	if intent.AdmissionKey != "" {
		outcome := orchestration.AttemptOutcome{Success: err == nil, Code: receipt.Status}
		if outcome.Success && mut.Operation == "PROJECT" {
			outcome.ResultID = rowProjectRef(r.Body)
		}
		settler, ok := store.(interface {
			SettleSourceAPIDispatch(context.Context, orchestration.Identity, string, string, orchestration.AttemptOutcome) error
		})
		if !ok {
			return receipt, ErrUnavailable
		}
		if settleErr := settler.SettleSourceAPIDispatch(ctx, i, mut.CommandKey, intent.AdmissionKey, outcome); settleErr != nil {
			return receipt, settleErr
		}
	}
	if err == ErrConflict && receipt.Status == "REJECTED" {
		var refusal error = rowRejection{receipt.Code}
		if len(p.CodelistProposals) > 0 {
			refusal = ErrCSVVocabulary
		}
		if mut.Operation == "PROPOSE" {
			refusal = proposalRefused{refusal}
		}
		return receipt, refusal
	}
	return receipt, err
}
