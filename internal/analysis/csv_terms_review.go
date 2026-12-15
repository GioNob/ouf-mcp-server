package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type csvOutcomes struct{ Published, Rejected, ChangesRequested, Expired, NotReady int }

type csvReviewBatch struct {
	Version                                                        string
	AllowedActions                                                 []string
	Kind, State, ReviewContextRef, ReviewBatchID, RemainingBatchID string
	MaxItems, ItemCount, RemainingCount, ItemsOffset               int
	NextItemsOffset                                                *int
	Limits                                                         struct{ MaxItems int }
	Counts                                                         csvOutcomes
	CurrentChallenge                                               struct {
		ChallengeID, ChallengeStatus string
		ExpiresAt                    time.Time
	}
	Items []struct {
		RevisionID, SemanticID, ArtifactType, ItemState string
		Publication                                     struct{ PublicationSetID, SemanticVersion string }
	}
}

func (j *CSVTerms) observeBatch(d TableDraft, raw []byte) error {
	var b csvReviewBatch
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &b) != nil || b.ReviewContextRef != d.AnalysisID {
		return ErrProfile
	}
	if b.MaxItems == 0 {
		b.MaxItems = b.Limits.MaxItems
	}
	if b.MaxItems < 1 {
		return ErrProfile
	}
	if j.Stage == "CONTEXT" {
		// These are observation actions. Authority is checked on each command.
		if b.Kind != "REVIEW_BATCH" || len(b.AllowedActions) != 1 {
			return ErrProfile
		}
		switch b.State {
		case "NONE":
			if b.ItemCount != 0 || len(b.Items) != 0 || b.ReviewBatchID != "" || b.AllowedActions[0] != "NONE" {
				return ErrConflict
			}
		case "DECIDED":
			if !CanonicalUUID(b.ReviewBatchID) || b.ItemCount < 1 || b.AllowedActions[0] != "NONE" && b.AllowedActions[0] != "REVISE_ITEMS" {
				return ErrConflict
			}
		default:
			return ErrConflict
		}
		j.Limit = min(100, b.MaxItems)
		j.Stage = "ADOPT"
		return nil
	}
	if b.Kind != "REVIEW_BATCH" || !CanonicalUUID(b.ReviewBatchID) || j.BatchID != "" && b.ReviewBatchID != j.BatchID || min(100, b.MaxItems) != j.Limit {
		return ErrConflict
	}
	if j.Stage == "CHECK" {
		// Check the entire collection, including after an ADD whose response
		// was lost. A context count alone does not establish membership.
		if b.State != "COLLECTING" || b.ItemCount != len(j.Missing)-j.Submitted || b.ItemsOffset != j.Offset || len(b.Items) == 0 {
			return ErrConflict
		}
		if !ValidBatchHash(b.Version) || j.Offset > 0 && j.PageVersion != b.Version {
			return ErrConflict
		}
		j.PageVersion = b.Version
		if j.Checked == nil {
			j.Checked = map[string]bool{}
		}
		for _, item := range b.Items {
			if j.Checked[item.RevisionID] || item.ItemState != "COLLECTED" {
				return ErrConflict
			}
			for _, t := range j.Missing {
				if !t.Approved && item.RevisionID == t.RevisionID && item.SemanticID == t.SemanticID && item.ArtifactType == t.ArtifactType {
					j.Checked[item.RevisionID] = true
					break
				}
			}
			if !j.Checked[item.RevisionID] {
				return ErrConflict
			}
		}
		j.Offset += len(b.Items)
		if b.NextItemsOffset != nil {
			if *b.NextItemsOffset != j.Offset || j.Offset >= b.ItemCount {
				return ErrProfile
			}
			return nil
		}
		if j.Offset != b.ItemCount {
			return ErrProfile
		}
		j.Offset, j.Checked, j.Stage, j.PageVersion = 0, nil, "SUBMIT", ""
		return nil
	}
	if j.Stage == "ADD" {
		if b.State != "COLLECTING" || b.ItemCount != j.Index+1 {
			return ErrConflict
		}
		j.BatchID = b.ReviewBatchID
		j.Index++
		j.Added = j.Index
		j.Effect = TableReviewEffect{}
		j.Stage = "ADOPT"
		if j.Index == len(j.Missing) {
			j.Stage = "CHECK"
		}
		return nil
	}
	if b.ItemCount <= 0 || b.ItemCount > j.Limit || j.Submitted+b.ItemCount > len(j.Missing) {
		return ErrProfile
	}
	if j.Stage == "SUBMIT" {
		if b.RemainingCount != len(j.Missing)-j.Submitted-b.ItemCount || b.RemainingCount > 0 && (!CanonicalUUID(b.RemainingBatchID) || b.RemainingBatchID == j.BatchID) || b.RemainingCount == 0 && b.RemainingBatchID != "" {
			return ErrConflict
		}
		j.RemainingBatchID, j.Remaining = b.RemainingBatchID, b.RemainingCount
		j.BatchNumber++
		j.Stage = "REVIEW"
	}
	if j.Submitted+b.ItemCount+j.Remaining != len(j.Missing) {
		return ErrConflict
	}
	switch b.State {
	case "UNDER_REVIEW":
		if b.CurrentChallenge.ChallengeID != j.BatchID || b.CurrentChallenge.ChallengeStatus != "OPEN" || b.CurrentChallenge.ExpiresAt.IsZero() {
			return ErrProfile
		}
		j.ChallengeEnd = b.CurrentChallenge.ExpiresAt
		return nil
	case "DECIDED", "EXPIRED":
		if !ValidBatchHash(b.Version) || j.Offset > 0 && j.PageVersion != b.Version {
			return ErrConflict
		}
		j.PageVersion = b.Version
	default:
		return ErrConflict
	}
	if b.ItemsOffset != j.Offset || len(b.Items) == 0 {
		return ErrProfile
	}
	for _, item := range b.Items {
		found := false
		for n, t := range j.Missing {
			if t.RevisionID != item.RevisionID {
				continue
			}
			if t.Outcome != "" || t.Approved || item.SemanticID != t.SemanticID || item.ArtifactType != t.ArtifactType {
				return ErrConflict
			}
			switch item.ItemState {
			case "PUBLISHED":
				if b.State != "DECIDED" || item.Publication.SemanticVersion != t.Version || !CanonicalUUID(item.Publication.PublicationSetID) {
					return ErrConflict
				}
				j.Missing[n].Approved = true
			case "REJECTED", "CHANGES_REQUESTED":
				if b.State != "DECIDED" {
					return ErrConflict
				}
			case "EXPIRED", "NOT_READY":
				if b.State != "EXPIRED" {
					return ErrConflict
				}
			default:
				return ErrConflict
			}
			j.Missing[n].Outcome = item.ItemState
			found = true
			break
		}
		if !found {
			return ErrConflict
		}
	}
	j.Offset += len(b.Items)
	if b.NextItemsOffset != nil {
		if *b.NextItemsOffset != j.Offset || j.Offset >= b.ItemCount {
			return ErrProfile
		}
		return nil
	}
	if j.Offset != b.ItemCount {
		return ErrProfile
	}
	j.Offset, j.PageVersion = 0, ""
	var got csvOutcomes
	first := -1
	for _, t := range j.Missing {
		switch t.Outcome {
		case "PUBLISHED":
			got.Published++
		case "REJECTED":
			got.Rejected++
		case "CHANGES_REQUESTED":
			got.ChangesRequested++
		case "EXPIRED":
			got.Expired++
		case "NOT_READY":
			got.NotReady++
		}
		if first < 0 && t.Outcome != "" && !t.Approved {
			first = t.Ordinal
		}
	}
	got.Published -= j.Submitted
	if got != b.Counts {
		return ErrConflict
	}
	if first >= 0 {
		j.Stage, j.Reason, j.Index = "CHANGE", "CSV_TERMS_REJECTED", first
		return nil
	}
	j.Submitted += b.ItemCount
	j.Stage = "PIN"
	j.AwaitPin = true
	if j.Remaining > 0 {
		j.Stage, j.BatchID = "CHECK", j.RemainingBatchID
	}
	return nil
}

func (j *CSVTerms) reviewJob(d TableDraft, items []TableReviewItem) TableReviewJob {
	d.MappingHash = Digest([]any{j.Command.CommandKey, d.CatalogHash, j.BatchID})
	job := TableReviewJob{Draft: d, Effect: j.Effect}
	job.Effect.Stage = j.Stage
	job.Effect.BatchID = j.BatchID
	if j.Index < len(j.Missing) {
		t := j.Missing[j.Index]
		job.Ordinal = t.Ordinal
		if j.Stage == "ADOPT" {
			c := *items[t.Ordinal].Disposition.Preferred
			if refreshed, ok := j.Refreshed[t.Ordinal]; ok {
				c = refreshed
			}
			c.AssessRef, c.BindingHash = t.AssessRef, t.BindingHash
			job.Disposition.Preferred = &c
			job.Effect.CommandKey = tableEffectKey(job, "ADOPT", t.AssessRef)
		}
	}
	return job
}

func (j *CSVTerms) adopted(raw []byte, read bool, items []TableReviewItem) error {
	if !ValidEvidenceJSON(raw) {
		return ErrProfile
	}
	if read {
		var r struct {
			Operation                                     string
			HistoricalSnapshot, OwnerStateMustBeRechecked bool
			Result                                        json.RawMessage
		}
		if json.Unmarshal(raw, &r) != nil || r.Operation != "ADOPT" || !r.HistoricalSnapshot || !r.OwnerStateMustBeRechecked {
			return ErrConflict
		}
		raw = r.Result
	}
	var a struct {
		RequestID, CandidateID, ArtifactID, RevisionID, SemanticID, SemanticVersion, Status, Origin, AssessRef, BindingHash string
		ExpectedRowVersion                                                                                                  *int64
		TargetOrdinal                                                                                                       *int
		Provenance                                                                                                          struct{ CanonicalURI, ProviderID string }
	}
	t := &j.Missing[j.Index]
	if json.Unmarshal(raw, &a) != nil || a.Status != "DRAFT" || a.Origin != "DISCOVERY" || a.AssessRef != t.AssessRef || a.BindingHash != t.BindingHash || a.TargetOrdinal == nil || *a.TargetOrdinal != t.Ordinal || a.SemanticID != t.SemanticID || a.SemanticVersion == "" || !CanonicalUUID(a.ArtifactID) || !CanonicalUUID(a.RevisionID) || !CanonicalUUID(a.RequestID) || !CanonicalUUID(a.CandidateID) || a.ExpectedRowVersion == nil || *a.ExpectedRowVersion < 0 || *a.ExpectedRowVersion > 1<<53-1 || a.Provenance.CanonicalURI != t.SemanticID || a.Provenance.ProviderID != "ONTOPIA_MIRROR" {
		return ErrProfile
	}
	if c := items[t.Ordinal].Disposition.Preferred; t.Role == "COLUMN" && (a.RequestID != c.Origin.RequestID || a.CandidateID != c.Origin.CandidateID) {
		return ErrConflict
	}
	t.RevisionID, t.Version = a.RevisionID, a.SemanticVersion
	j.Effect = TableReviewEffect{Stage: "VALIDATE", RevisionID: a.RevisionID, Version: *a.ExpectedRowVersion}
	j.Stage = "VALIDATE"
	return nil
}

func (j *CSVTerms) semantic(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) error {
	job := j.reviewJob(d, items)
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview, PriorUnknown: j.Effect.Sent})
	read := resume.Action() == orchestration.ReadReceipt
	// An expired proof may already have been consumed just before a crash.
	// Only an empty admission ledger permits replacement of its assessment.
	if j.Stage == "ADOPT" && !read && !time.Now().Before(job.Disposition.Preferred.ExpiresAt) {
		resume = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeAdoption, PriorUnknown: true})
	}
	lookup := resume.Action() == orchestration.Lookup
	var tool, key string
	var args csvObject
	var mutation bool
	var err error
	if j.Stage == "CHECK" || j.Stage == "REVIEW" || read && j.Stage == "SUBMIT" {
		tool, args = "semantic.proposal.read", csvObject{"reviewBatchId": j.BatchID, "itemsOffset": j.Offset}
	} else {
		tool, args, key, mutation, err = reviewRequestFor(job, time.Now(), resume)
		if err != nil {
			return err
		}
	}
	op := orchestration.ReadOwner
	if mutation {
		op = orchestration.CSVReview
		if j.Stage != "ADOPT" {
			w.csvReviewAttempt = j.Slot + 1
		}
	}
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, tool, args, key, ErrConflict, lookup, adoptionContext(job))
	if lookup && errors.Is(err, orchestration.ErrAttemptNotFound) {
		return ErrTableAssessmentExpired
	}
	decision := result.Decision
	if !decision.Valid() {
		decision = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: result, Err: err})
	}
	switch decision.Action() {
	case orchestration.ReadReceipt:
		j.Effect.Sent = true
		return nil
	case orchestration.Wait:
		if mutation && decision.State() != orchestration.Running {
			j.Effect.Sent = decision.Uncertain()
			if !j.Effect.Sent && j.Stage != "ADOPT" {
				j.Slot++
			}
		}
		return &BatchMandateError{decision}
	case orchestration.Accept, orchestration.Proceed:
	default:
		return attemptFailure(decision, err)
	}
	if err != nil || result.Problem != nil {
		return ErrConflict
	}
	j.Slot = 0
	j.Effect.Sent = false
	switch j.Stage {
	case "ADOPT":
		return j.adopted(result.Body, read, items)
	case "VALIDATE":
		if code := tableReviewResponse(&job, read, result.Body); code != "" {
			return ErrProfile
		}
		j.Effect = job.Effect
		j.Effect.Sent = false
		j.Stage = j.Effect.Stage
		return nil
	default:
		return j.observeBatch(d, result.Body)
	}
}
