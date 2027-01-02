package analysis

import (
	"context"
	"encoding/json"
	"errors"

	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type TableAssessInput struct {
	AnalysisID       string            `json:"analysisId"`
	ExpectedRevision int64             `json:"expectedRevision"`
	Candidate        TableCandidateRef `json:"candidate,omitzero"`
	Target           TableTarget       `json:"target"`
}

type TableCandidateRef struct {
	RequestID   string `json:"requestId,omitempty"`
	CandidateID string `json:"candidateId,omitempty"`
	TermRef     string `json:"termRef,omitempty"`
}

// TableAssessmentBinding is derived by MCP from the verified profile and mandate.
// The owner binds these values alongside the target context in its receipt.
type TableAssessmentBinding struct {
	ProfileDigest           string `json:"profileDigest"`
	CatalogHash             string `json:"catalogHash"`
	RowClassRef             string `json:"rowClassRef"`
	AuthorizationGeneration int    `json:"authorizationGeneration"`
}

const TableAssessBindingStale = "SEM_ASSESS_BINDING_STALE"

func tableAssessmentBinding(start BatchStart, classRef, catalogHash string) TableAssessmentBinding {
	if start.CSV != nil {
		return TableAssessmentBinding{start.CSV.digest(), start.CSV.catalog(), classRef, start.Mandate.Generation}
	}
	p := start.Profile
	// The profile ref's fixed ASCII fields serialize in canonical key order.
	digest := Digest(map[string]any{"profileId": p.ProfileID, "profileVersion": p.Version, "schemaHash": p.SchemaHash, "unitRef": p.UnitRef})
	return TableAssessmentBinding{"sha256:" + digest, catalogHash, classRef, start.Mandate.Generation}
}

type TableAssessmentStore interface {
	ReadTableAssessmentTarget(context.Context, Scope, string, *TableAssessInput) (TableDraft, TableWorkItem, TableWorkOption, error)
	RecordTableAssessment(context.Context, Scope, string, TableAssessInput, TableCandidate, time.Time) (TableDraft, error)
	ReadTableAdoptionCandidate(context.Context, Scope, string, string, string) (TableDraft, int, TableCandidate, error)
	BeginTableAdoption(context.Context, TableDraft, string, time.Time) (fence string, reconcile bool, err error)
	FinishTableAdoption(context.Context, string, string) error
}

func (w BatchWorker) AdoptTableAssessment(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, ordinal int, candidate TableCandidate, commandKey string) (json.RawMessage, error) {
	raw, _, err := w.ResolveTableAdoption(ctx, i, sum, d, ordinal, candidate, commandKey, false)
	return raw, err
}

// ResolveTableAdoption returns the binding disposition alongside the chat
// result. Reopening can inspect an expired assessment but cannot dispatch it.
func (w BatchWorker) ResolveTableAdoption(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, ordinal int, candidate TableCandidate, commandKey string, pending bool) (json.RawMessage, orchestration.Decision, error) {
	resume := func(err error) orchestration.Decision {
		return orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeAdoption, PriorUnknown: pending, Err: passing(orchestration.Result{}, err), Clock: w.now})
	}
	if !d.Start.CurrentCatalog(d.CatalogHash) {
		return nil, resume(ErrEpochChanged), ErrEpochChanged
	}
	action := resume(nil)
	lookup := action.Action() == orchestration.Lookup
	if d.Start.CSV != nil {
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		// A pending claim is read-only. Verify the current scope before lookup,
		// then recheck the remote pin only if a receipt is actually needed.
		var err error
		if lookup {
			err = c.csvLocalAuthority(ctx, i, d.Start)
		} else {
			err = c.checkCSV(ctx, i, d.Start, sum)
		}
		if err != nil {
			if prior := orchestration.DecisionFromError(err); prior.Valid() {
				return nil, prior, err
			}
			return nil, resume(err), err
		}
	}
	job := TableReviewJob{Draft: d, Ordinal: ordinal, Disposition: TableDisposition{Preferred: &candidate}, Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: commandKey}}
	tool, args, _, _, err := reviewRequestFor(job, w.now(), action)
	if err != nil {
		return nil, resume(err), err
	}
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, tool, args, commandKey, nil, lookup, adoptionContext(job))
	decision := result.Decision
	if !decision.Valid() {
		return nil, resume(err), err
	}
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		err = ErrKeyReuse
	}
	if decision.Action() == orchestration.ReadReceipt {
		raw, readErr := w.readTableReceipt(ctx, i, sum, job, commandKey)
		proof := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.AdoptionProof, Clock: w.now, LeaseUntil: w.AdoptionLeaseUntil, Err: passing(orchestration.Result{}, readErr)})
		if proof.Action() == orchestration.Wait {
			return nil, proof, &BatchMandateError{proof}
		}
		return raw, proof, proof.Diagnosis()
	}
	if err != nil {
		return nil, decision, err
	}
	if tableReviewResponse(&job, false, result.Body) != "" {
		proof := ownerDecision(orchestration.AdoptionProof, result.Observation, ErrProfile, w.now())
		return nil, proof, proof.Diagnosis()
	}
	return result.Body, decision, nil
}

func (w BatchWorker) ReconcileTableAdoption(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, ordinal int, candidate TableCandidate, commandKey string) (json.RawMessage, error) {
	raw, _, err := w.ResolveTableAdoption(ctx, i, sum, d, ordinal, candidate, commandKey, true)
	return raw, err
}

func (w BatchWorker) readTableReceipt(ctx context.Context, i orchestration.Identity, sum string, job TableReviewJob, commandKey string) (json.RawMessage, error) {
	d := job.Draft
	if d.Start.CSV != nil {
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		if err := c.checkCSV(ctx, i, d.Start, sum); err != nil {
			return nil, err
		}
	}
	args := map[string]any{"commandKey": commandKey}
	result, err := w.callTableReview(ctx, i, sum, &d.Start, "semantic.proposal.read", args, "")
	if err != nil {
		return nil, err
	}
	if tableReviewResponse(&job, true, result.Body) != "" {
		return nil, ErrTableAdoptionReceiptRequired
	}
	var receipt struct{ Result json.RawMessage }
	if json.Unmarshal(result.Body, &receipt) != nil {
		return nil, ErrTableAdoptionReceiptRequired
	}
	return receipt.Result, nil
}

var ErrTableAdoptionReceiptRequired = orchestration.ErrReceiptRequired

func (in TableAssessInput) CSVTransformValid() bool {
	t := in.Target.Transform
	if t.typedCSV() {
		return t.Version == 1 && in.Target.Ordinal >= 0 && in.Target.Ordinal < CSVMaxColumns && ValidEvidenceJSON(t.Args) && t.proofHash() != ""
	}
	return t.csvIdentity()
}

func (t TableTransform) csvIdentity() bool {
	var args map[string]json.RawMessage
	return t.ID == textReader && t.Version == 1 && json.Unmarshal(t.Args, &args) == nil && args != nil && len(args) == 0
}

func (in TableAssessInput) Valid() bool { return in.InvalidField() == "" }

func (in TableAssessInput) InvalidField() string {
	if ValidateID(in.AnalysisID) != nil {
		return "analysisId"
	}
	if in.ExpectedRevision < 1 {
		return "expectedRevision"
	}
	if in.Target.Ordinal < 0 || in.Target.Ordinal >= 1024 {
		return "target.ordinal"
	}
	if in.Target.TargetRef != "" {
		if ValidateID(in.Target.TargetRef) == nil && in.Candidate == (TableCandidateRef{}) &&
			in.Target.SubjectRef == "" && in.Target.Path == nil && in.Target.Transform.ID == "" &&
			in.Target.Transform.Version == 0 && in.Target.Transform.Args == nil {
			return ""
		}
		return "target.targetRef"
	}
	if !ValidTableReference(in.Target.SubjectRef) {
		return "target.subjectRef"
	}
	if len(in.Target.Path) < 1 || len(in.Target.Path) > 8 {
		return "target.path"
	}
	if !ValidTableReference(in.Target.Transform.ID) || in.Target.Transform.Version < 1 || len(in.Target.Transform.Args) > 4096 ||
		len(in.Target.Transform.Args) == 0 || in.Target.Transform.Args[0] != '{' || !ValidEvidenceJSON(in.Target.Transform.Args) {
		return "target.transform"
	}
	if slices.ContainsFunc(in.Target.Path, func(p string) bool {
		return !ValidTableReference(p) && !(in.Candidate.RequestID != "" && validPropertyIRI(p))
	}) {
		return "target.path"
	}
	c := in.Candidate
	if ValidTableReference(c.TermRef) && c.RequestID == "" && c.CandidateID == "" ||
		c.TermRef == "" && CanonicalUUID(c.RequestID) && CanonicalUUID(c.CandidateID) {
		return ""
	}
	return "candidate"
}

// RecoveryInput identifies a stored assessment target at this revision.
func (in TableAssessInput) RecoveryInput() TableAssessInput {
	if in.Target.TargetRef != "" {
		return in
	}
	raw, _ := json.Marshal(in)
	ref, _ := BatchArgumentsHash(raw)
	return TableAssessInput{AnalysisID: in.AnalysisID, ExpectedRevision: in.ExpectedRevision,
		Target: TableTarget{Ordinal: in.Target.Ordinal, TargetRef: ref}}
}

func tableAssessmentArgs(in TableAssessInput, start BatchStart, binding TableAssessmentBinding, col TableWorkItem) map[string]any {
	// Keep the existing empty-list digest even for historical checkpoints.
	context := map[string]any{"ordinal": col.Ordinal, "name": col.Name, "dataType": col.Metadata.DataType, "examples": []string{}}
	return map[string]any{"analysisId": in.AnalysisID, "expectedRevision": in.ExpectedRevision, "candidate": in.Candidate,
		"target": in.Target, "profileRef": start.Profile.unitProfileRef(), "profileDigest": binding.ProfileDigest,
		"rowClassRef": binding.RowClassRef, "catalogHash": binding.CatalogHash, "authorizationGeneration": binding.AuthorizationGeneration,
		"targetContextHash": "sha256:" + Digest(context)}
}

func (c TableCandidate) AssessmentInput(id string, revision int64, ordinal int) TableAssessInput {
	return TableAssessInput{AnalysisID: id, ExpectedRevision: revision, Candidate: c.Origin,
		Target: TableTarget{Ordinal: ordinal, SubjectRef: c.SubjectRef, Path: c.Path, Transform: c.Transform}}
}

func (w BatchWorker) AssessTableTarget(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, col TableWorkItem, source TableWorkOption, in TableAssessInput) (TableCandidate, error) {
	if in.Target.SubjectRef != d.RowClass.ClassRef || !d.Start.CurrentCatalog(d.CatalogHash) {
		return TableCandidate{}, ErrEpochChanged
	}
	binding := tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)
	args := tableAssessmentArgs(in, d.Start, binding, col)
	var tc json.RawMessage
	var key string
	if csv := d.Start.CSV; csv != nil {
		if col.CSVTextOnly && in.Target.Transform.typedCSV() {
			return TableCandidate{}, ErrProfile
		}
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		// The terms journal reads the pin before and after all its columns.
		// Semantic fences the catalog on every one of them.
		check := func() error { return c.checkCSV(ctx, i, d.Start, sum) }
		if w.termsPinned {
			check = func() error { return c.csvAuthority(ctx, i, d.Start) }
		}
		if err := check(); err != nil {
			return TableCandidate{}, err
		}
		raw, context, err := csv.assessment(in, source, col.Metadata.InvalidCount)
		if err != nil {
			return TableCandidate{}, err
		}
		args, tc = previewObject(raw), context
		intent := []any{TableAssess, args, previewObject(tc)}
		if in.Target.Transform.typedCSV() {
			// Semantic binds the wire revision to OPEN. The persisted local
			// revision distinguishes renewal from replay of an expired receipt.
			intent = append(intent, in.ExpectedRevision)
		}
		key = csvCommandKey(intent)

	}
	response, err := w.callTableReview(ctx, i, sum, &d.Start, TableAssess, args, key, tc)
	if err != nil {
		// Ranked proposals and correction searches both run under the
		// pipeline pin. A direct assessment keeps its original refusal.
		if w.termsPinned && d.RowClass.Pipeline != nil && errors.Is(err, orchestration.ErrCSVShape) && response.Decision.Action() == orchestration.Stop {
			grant, ok := DecodeBatchStartBinding(d.Start.Mandate.StartBinding)
			if ok && grant.mandateVersion() == 1 && slices.Contains(grant.Scope, "ouf.semantic.discovery") &&
				d.Start.columnRefusal(grant, response.Observation.Status, response.Problem) {
				return TableCandidate{}, unreadableProof{err}
			}
		}
		if liveCSV(d.Start.CSV) && catalogConflict(response.Observation) {
			if definitionConflict(response.Problem) {
				return TableCandidate{}, definitionDiffers{ErrTableAssessBindingStale}
			}
			if p := response.Problem; p != nil && p.ConflictReason == "CANDIDATE_EXPIRED" {
				return TableCandidate{}, candidateExpired{ErrTableAssessBindingStale}
			}
			return TableCandidate{}, ErrTableAssessBindingStale
		}
		if p := response.Problem; p != nil && (p.Code == "CANDIDATE_EXPIRED" || p.ConflictReason == "CANDIDATE_EXPIRED") {
			return TableCandidate{}, candidateExpired{err}
		}
		return TableCandidate{}, err
	}
	out := TableCandidate{TermRef: source.TermRef, SubjectRef: in.Target.SubjectRef, Path: in.Target.Path, Transform: in.Target.Transform,
		Origin: in.Candidate}
	if !out.decodeAssessment(response.Body, d.Start.CSV, in.Target.Ordinal, col.Name, source.Publication, w.now()) {
		return TableCandidate{}, unreadableProof{ErrProfile}
	}
	out.AssessmentBinding = binding
	return out, nil
}
