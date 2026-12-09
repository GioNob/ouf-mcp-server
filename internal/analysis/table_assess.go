package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type TableAssessInput struct {
	AnalysisID       string            `json:"analysisId"`
	ExpectedRevision int64             `json:"expectedRevision"`
	Candidate        TableCandidateRef `json:"candidate"`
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
	p := start.Profile
	// The profile ref's fixed ASCII fields serialize in canonical key order.
	digest := Digest(map[string]any{"profileId": p.ProfileID, "profileVersion": p.Version, "schemaHash": p.SchemaHash, "unitRef": p.UnitRef})
	return TableAssessmentBinding{"sha256:" + digest, catalogHash, classRef, start.Mandate.Generation}
}

type TableAssessmentStore interface {
	ReadTableAssessmentTarget(context.Context, Scope, string, TableAssessInput) (TableDraft, TableWorkItem, TableWorkOption, error)
	RecordTableAssessment(context.Context, Scope, string, TableAssessInput, TableCandidate, time.Time) (TableDraft, error)
	ReadTableAdoptionCandidate(context.Context, Scope, string, string, string) (TableDraft, int, TableCandidate, error)
	BeginTableAdoption(context.Context, TableDraft, time.Time) (string, error)
	FinishTableAdoption(context.Context, string, string) error
}

func (w BatchWorker) AdoptTableAssessment(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, ordinal int, candidate TableCandidate, commandKey string) (json.RawMessage, error) {
	if d.CatalogHash != TableCatalogHash() {
		return nil, ErrEpochChanged
	}
	job := TableReviewJob{Draft: d, Ordinal: ordinal, Disposition: TableDisposition{Preferred: &candidate},
		Effect: TableReviewEffect{Stage: "ADOPT"}}
	tool, args, _, _, err := tableReviewRequest(job, w.now())
	if err != nil {
		return nil, err
	}
	result, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, tool, args, commandKey)
	if result.Observation.Status == http.StatusConflict && result.Observation.Code == TableAssessBindingStale {
		return nil, ErrTableAssessBindingStale
	}
	if errors.Is(err, orchestration.ErrIdempotencyConflict) {
		return nil, ErrKeyReuse
	}
	if result.Replay && result.AttemptState == "FAILED" {
		return nil, &BatchMandateError{Observation: result.Observation}
	}
	read := result.Replay && result.AttemptState == "SUCCEEDED" || errors.Is(err, orchestration.ErrIdempotencyOutcomeUnknown) ||
		result.Observation.Reason == "OWNER_TIMEOUT"
	if read {
		if result.Observation.Due.After(w.now()) || result.Observation.Reason == "RETRY_WINDOW_UNAVAILABLE" {
			return nil, ErrTableAdoptionReceiptRequired
		}
		result, err = w.callTableReview(ctx, i, sum, d.Start.Epoch, "semantic.proposal.read", map[string]any{"commandKey": commandKey}, "")
	}
	if err != nil {
		return nil, err
	}
	if result.Problem != nil {
		return nil, &BatchMandateError{Observation: result.Observation}
	}
	if tableReviewResponse(&job, read, result.Body) != "" {
		return nil, ErrTableAdoptionReceiptRequired
	}
	if read {
		var receipt struct{ Result json.RawMessage }
		if json.Unmarshal(result.Body, &receipt) != nil {
			return nil, ErrProfile
		}
		return receipt.Result, nil
	}
	return result.Body, nil
}

var ErrTableAdoptionReceiptRequired = errors.New("SEMANTIC_RECEIPT_READ_REQUIRED")

func (in TableAssessInput) Valid() bool {
	if ValidateID(in.AnalysisID) != nil || in.ExpectedRevision < 1 || in.Target.Ordinal < 0 || in.Target.Ordinal >= 1024 ||
		!ValidTableReference(in.Target.SubjectRef) || len(in.Target.Path) < 1 || len(in.Target.Path) > 8 ||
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
	if in.Target.SubjectRef != d.RowClass.ClassRef || d.CatalogHash != TableCatalogHash() {
		return TableCandidate{}, ErrEpochChanged
	}
	binding := tableAssessmentBinding(d.Start, d.RowClass.ClassRef, d.CatalogHash)
	response, err := w.callTableReview(ctx, i, sum, d.Start.Epoch, TableAssess, tableAssessmentArgs(in, d.Start, binding, col), "")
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
