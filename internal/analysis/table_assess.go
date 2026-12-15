package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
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
	if !d.Start.CurrentCatalog(d.CatalogHash) {
		return nil, ErrEpochChanged
	}
	if d.Start.CSV != nil {
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		if err := c.checkCSV(ctx, i, d.Start, sum); err != nil {
			return nil, err
		}
	}
	job := TableReviewJob{Draft: d, Ordinal: ordinal, Disposition: TableDisposition{Preferred: &candidate},
		Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: commandKey}}
	tool, args, _, _, err := tableReviewRequest(job, w.now())
	if err != nil {
		return nil, err
	}
	result, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, tool, args, commandKey, adoptionContext(job))
	if result.Observation.Status == http.StatusConflict && result.Observation.Code == TableAssessBindingStale {
		return nil, ErrTableAssessBindingStale
	}
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return nil, ErrKeyReuse
	}
	read := result.Replay && result.AttemptState != "FAILED" || errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) ||
		result.Observation.Status == http.StatusRequestTimeout || result.Observation.Reason == "OWNER_TIMEOUT" ||
		err != nil && result.AttemptID != uuid.Nil
	if read {
		if result.Observation.Due.After(w.now()) || result.Observation.Reason == "RETRY_WINDOW_UNAVAILABLE" {
			return nil, ErrTableAdoptionReceiptRequired
		}
		return w.ReconcileTableAdoption(ctx, i, sum, d, ordinal, candidate, commandKey)
	}
	if result.Replay && result.AttemptState == "FAILED" {
		return nil, &BatchMandateError{Observation: result.Observation}
	}
	if err != nil {
		return nil, err
	}
	if result.Problem != nil {
		return nil, &BatchMandateError{Observation: result.Observation}
	}
	if tableReviewResponse(&job, false, result.Body) != "" {
		return nil, ErrTableAdoptionReceiptRequired
	}
	return result.Body, nil
}

// ReconcileTableAdoption only reads the receipt, even after the assessment expires.
func (w BatchWorker) ReconcileTableAdoption(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, ordinal int, candidate TableCandidate, commandKey string) (json.RawMessage, error) {
	if d.Start.CSV != nil {
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		if err := c.checkCSV(ctx, i, d.Start, sum); err != nil {
			return nil, err
		}
	}
	job := TableReviewJob{Draft: d, Ordinal: ordinal, Disposition: TableDisposition{Preferred: &candidate},
		Effect: TableReviewEffect{Stage: "ADOPT", CommandKey: commandKey}}
	args := map[string]any{"commandKey": commandKey}
	raw, _ := json.Marshal(args)
	saved, err := w.Service.SavedObservation(ctx, i, "ouf.semantic.proposal.read", "READ", raw)
	if err != nil || saved.Due.After(w.now()) || saved.Reason == "RETRY_WINDOW_UNAVAILABLE" {
		return nil, ErrTableAdoptionReceiptRequired
	}
	result, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, "semantic.proposal.read", args, "")
	if err != nil || result.Problem != nil || tableReviewResponse(&job, true, result.Body) != "" {
		return nil, ErrTableAdoptionReceiptRequired
	}
	var receipt struct{ Result json.RawMessage }
	if json.Unmarshal(result.Body, &receipt) != nil {
		return nil, ErrTableAdoptionReceiptRequired
	}
	return receipt.Result, nil
}

var ErrTableAdoptionReceiptRequired = errors.New("SEMANTIC_RECEIPT_READ_REQUIRED")

func (in TableAssessInput) CSVTransformValid() bool {
	t := in.Target.Transform
	var args map[string]json.RawMessage
	return t.ID == "IDENTITY" && t.Version == 1 && json.Unmarshal(t.Args, &args) == nil && args != nil && len(args) == 0
}

func (in TableAssessInput) Valid() bool {
	if ValidateID(in.AnalysisID) != nil || in.ExpectedRevision < 1 || in.Target.Ordinal < 0 || in.Target.Ordinal >= 1024 {
		return false
	}
	if in.Target.TargetRef != "" {
		return ValidateID(in.Target.TargetRef) == nil && in.Candidate == (TableCandidateRef{}) &&
			in.Target.SubjectRef == "" && in.Target.Path == nil && in.Target.Transform.ID == "" &&
			in.Target.Transform.Version == 0 && in.Target.Transform.Args == nil
	}
	if !ValidTableReference(in.Target.SubjectRef) || len(in.Target.Path) < 1 || len(in.Target.Path) > 8 ||
		!ValidTableReference(in.Target.Transform.ID) || in.Target.Transform.Version < 1 || len(in.Target.Transform.Args) > 4096 ||
		len(in.Target.Transform.Args) == 0 || in.Target.Transform.Args[0] != '{' || !ValidEvidenceJSON(in.Target.Transform.Args) {
		return false
	}
	if slices.ContainsFunc(in.Target.Path, func(p string) bool { return !ValidTableReference(p) }) {
		return false
	}
	c := in.Candidate
	return ValidTableReference(c.TermRef) && c.RequestID == "" && c.CandidateID == "" ||
		c.TermRef == "" && CanonicalUUID(c.RequestID) && CanonicalUUID(c.CandidateID)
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
	context := map[string]any{"ordinal": col.Ordinal, "name": col.Name, "dataType": col.Metadata.DataType, "examples": col.Metadata.Examples}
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
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		if err := c.checkCSV(ctx, i, d.Start, sum); err != nil {
			return TableCandidate{}, err
		}
		raw, context, err := csv.assessment(in, source, col.Metadata.InvalidCount)
		if err != nil {
			return TableCandidate{}, err
		}
		args, tc = previewObject(raw), context
		key = csvCommandKey([]any{TableAssess, args, previewObject(tc)})

	}
	response, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, TableAssess, args, key, tc)
	if err != nil {
		return TableCandidate{}, err
	}
	if response.Problem != nil {
		return TableCandidate{}, &BatchMandateError{Observation: response.Observation}
	}
	out := TableCandidate{TermRef: source.TermRef, SubjectRef: in.Target.SubjectRef, Path: in.Target.Path, Transform: in.Target.Transform,
		Origin: in.Candidate}
	if !ValidEvidenceJSON(response.Body) || json.Unmarshal(response.Body, &out.TableAssessment) != nil || !validTableAssessment(out.TableAssessment, w.now()) {
		return TableCandidate{}, ErrProfile
	}
	out.AssessmentBinding = binding
	return out, nil
}
