package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type csvOutcomes struct{ Published, Rejected, ChangesRequested, Expired, NotReady int }

type csvReviewBatch struct {
	SuccessorBatchID                                               string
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
		CurrentValidationRunID                          string
		RowVersion                                      *int64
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
	if b.Kind != "REVIEW_BATCH" {
		return ErrConflict
	}
	if (j.Stage == "CONTEXT" && j.ExpiredID != "") || j.Stage == "RESUBMIT" {
		return j.observeRenewal(b)
	}
	if j.Stage == "CONTEXT" {
		// These are observation actions. Authority is checked on each command.
		if len(b.AllowedActions) != 1 {
			return ErrProfile
		}
		switch b.State {
		case "COLLECTING":
			if j.Added+len(j.Obsolete) <= 0 || b.ItemCount != j.Added+len(j.Obsolete) || b.ReviewBatchID != j.BatchID || !CanonicalUUID(j.BatchID) || b.AllowedActions[0] != "SUBMIT_REVIEW" || min(100, b.MaxItems) != j.Limit {
				return ErrConflict
			}
			// The context read itself contains page zero of the collection.
			j.transitionTerms(contextCollected)
		case "NONE":
			if b.ItemCount != 0 || len(b.Items) != 0 || b.ReviewBatchID != "" || b.AllowedActions[0] != "NONE" {
				return ErrConflict
			}
		case "EXPIRED":
			if !validExpiry(b) || b.SuccessorBatchID != "" || b.ReviewBatchID != j.Effect.PreviousBatchID || b.ItemCount != len(j.Expired) || b.Version != j.ExpiredVersion {
				return ErrConflict
			}
		case "DECIDED":
			if !CanonicalUUID(b.ReviewBatchID) || b.ItemCount < 1 || b.AllowedActions[0] != "NONE" && b.AllowedActions[0] != "REVISE_ITEMS" {
				return ErrConflict
			}
		default:
			return ErrConflict
		}
		if b.State != "COLLECTING" {
			if j.Added != 0 || len(j.Obsolete) != 0 || j.BatchID != "" {
				return ErrConflict
			}
			j.Limit = min(100, b.MaxItems)
			j.transitionTerms(contextEmpty)
			return nil
		}
	}
	if !CanonicalUUID(b.ReviewBatchID) || j.BatchID != "" && b.ReviewBatchID != j.BatchID || min(100, b.MaxItems) != j.Limit {
		return ErrConflict
	}
	if j.Stage == "REMOVE" {
		if len(j.Obsolete) == 0 || b.ItemsOffset != 0 || !ValidBatchHash(b.Version) {
			return ErrConflict
		}
		left := j.Added + len(j.Obsolete) - 1
		if b.ItemCount != left {
			return ErrConflict
		}
		if left == 0 {
			if b.State != "DISCARDED" || len(b.Items) != 0 || b.NextItemsOffset != nil || !slices.Equal(b.AllowedActions, []string{"NONE"}) {
				return ErrConflict
			}
			j.transitionTerms(discardedCollection)
			return nil
		}
		if b.State != "COLLECTING" {
			return ErrConflict
		}
		j.transitionTerms(removedTerm)
	}
	if j.Stage == "CHECK" {
		// Check the entire collection, including after an ADD whose response
		// was lost. A context count alone does not establish membership.
		expected := j.Missing
		if j.Submitted == 0 && (j.Added > 0 || len(j.Obsolete) > 0) {
			if j.Added > len(j.Missing) {
				return ErrConflict
			}
			expected = slices.Concat(j.Missing[:j.Added], j.Obsolete)
		}
		count := len(expected) - j.Submitted
		if b.State != "COLLECTING" || b.ItemCount != count || b.ItemsOffset != j.Offset || len(b.Items) == 0 {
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
			// REMOVE only needs the immutable revision identity. Readiness
			// remains mandatory for everything that will be submitted.
			removable := item.ItemState == "NOT_READY" && slices.ContainsFunc(j.Obsolete, func(t CSVTermUse) bool { return t.RevisionID == item.RevisionID })
			if !CanonicalUUID(item.RevisionID) || j.Checked[item.RevisionID] || item.ItemState != "COLLECTED" && !removable {
				return ErrConflict
			}
			for _, t := range expected {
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
			j.transitionTerms(continuePage)
			return nil
		}
		if j.Offset != b.ItemCount {
			return ErrProfile
		}
		if len(j.Obsolete) > 0 {
			j.transitionTerms(removeTerm)
			return nil
		}
		if j.Added == 0 {
			j.Added = len(j.Missing)
		}
		j.transitionTerms(checkedBatch)
		return nil
	}
	if j.Stage == "ADD" {
		if b.State != "COLLECTING" || b.ItemCount != j.Index+1 {
			return ErrConflict
		}
		j.BatchID = b.ReviewBatchID
		j.transitionTerms(addedTerm)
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
		j.transitionTerms(submittedBatch)
	}
	if len(j.ReviewIDs) > 0 {
		// A successor only covers the expired card. The original collecting
		// tail still belongs to the parent and is checked separately.
		if b.RemainingCount != 0 || b.RemainingBatchID != "" || b.ItemCount != len(j.ReviewIDs) {
			return ErrConflict
		}
		b.RemainingCount, b.RemainingBatchID = j.Remaining, j.RemainingBatchID
	}
	if j.Stage != "REVIEW" || j.Remaining != b.RemainingCount || j.RemainingBatchID != b.RemainingBatchID || j.Submitted+b.ItemCount+j.Remaining != len(j.Missing) {
		return ErrConflict
	}
	switch b.State {
	case "UNDER_REVIEW":
		if b.CurrentChallenge.ChallengeID != j.BatchID || b.CurrentChallenge.ChallengeStatus != "OPEN" || b.CurrentChallenge.ExpiresAt.IsZero() {
			return ErrProfile
		}
		if len(j.ReviewIDs) > 0 {
			if len(b.Items) == 0 || b.ItemsOffset != j.Offset || !ValidBatchHash(b.Version) || j.Offset > 0 && j.PageVersion != b.Version {
				return ErrConflict
			}
			if j.Checked == nil {
				j.Checked = map[string]bool{}
			}
			for _, item := range b.Items {
				if j.Checked[item.RevisionID] || item.ItemState != "UNDER_REVIEW" || !j.reviewMember(item.RevisionID, item.SemanticID, item.ArtifactType) {
					return ErrConflict
				}
				j.Checked[item.RevisionID] = true
			}
			j.Offset += len(b.Items)
			if b.NextItemsOffset != nil {
				if *b.NextItemsOffset != j.Offset || j.Offset >= b.ItemCount {
					return ErrConflict
				}
				j.PageVersion = b.Version
				j.transitionTerms(continuePage)
				return nil
			}
			if j.Offset != b.ItemCount {
				return ErrConflict
			}
		}
		j.transitionTerms(awaitReview)
		j.ChallengeEnd = b.CurrentChallenge.ExpiresAt
		return nil
	case "DECIDED", "EXPIRED":
		if j.Checked != nil {
			// A decision arrived during the successor identity scan. Start
			// the terminal observation at page zero on the next owner read.
			j.Offset, j.PageVersion, j.Checked = 0, "", nil
			j.transitionTerms(continuePage)
			return nil
		}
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
			if len(j.ReviewIDs) > 0 && !slices.Contains(j.ReviewIDs, item.RevisionID) || t.Outcome != "" || t.Approved || item.SemanticID != t.SemanticID || item.ArtifactType != t.ArtifactType {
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
				if item.ItemState == "EXPIRED" {
					if !CanonicalUUID(item.CurrentValidationRunID) || item.RowVersion == nil || *item.RowVersion < 0 || *item.RowVersion > 1<<53-1 {
						return ErrProfile
					}
					j.Missing[n].ValidationRun, j.Missing[n].RowVersion = item.CurrentValidationRunID, *item.RowVersion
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
		j.transitionTerms(continuePage)
		return nil
	}
	if j.Offset != b.ItemCount {
		return ErrProfile
	}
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
	if b.State == "EXPIRED" {
		if got.Expired+got.NotReady != b.ItemCount || first < 0 || !validExpiry(b) {
			return ErrConflict
		}
		if b.SuccessorBatchID != "" {
			if got.NotReady != 0 {
				return ErrConflict
			}
			j.ReviewIDs = nil
			for n, t := range j.Missing {
				if t.Outcome == "EXPIRED" {
					j.ReviewIDs = append(j.ReviewIDs, t.RevisionID)
					j.Missing[n].Outcome = ""
				}
			}
			j.BatchID = b.SuccessorBatchID
			j.transitionTerms(followReview)
			return nil
		}
		j.Index = first
		j.transitionTerms(expiredReview)
		return nil
	}
	event := approvedBatch
	if first >= 0 {
		j.Index = first
		event = partialBatch
		if got.Published == 0 {
			event = refusedBatch
		}
		if j.Remaining > 0 {
			event = partialWithTail
		}
	}
	j.transitionTerms(event)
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
	j.transitionTerms(adoptedTerm)
	return nil
}

func (j *CSVTerms) semantic(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) error {
	if j.Stage == "ADOPT" && !j.Effect.Sent && !j.LookupAdoption && j.Index < len(j.Missing) {
		t := j.Missing[j.Index]
		if t.ValidationRun != "" {
			j.Effect = TableReviewEffect{Stage: "ADD", RevisionID: t.RevisionID, ValidationRun: t.ValidationRun, Version: t.RowVersion}
			j.transitionTerms(reuseTerm)
			return nil
		}
	}
	job := j.reviewJob(d, items)
	if j.Stage == "RESUBMIT" {
		job.Effect.PreviousBatchID = j.ExpiredID
		job.Effect.CommandKey = tableEffectKey(job, "RESUBMIT", j.ExpiredID)
	}
	resume := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeReview, PriorUnknown: j.Effect.Sent})
	read := resume.Action() == orchestration.ReadReceipt
	// An expired proof may already have been consumed just before a crash.
	// Only an empty admission ledger permits replacement of its assessment.
	if j.Stage == "ADOPT" && !read && (j.LookupAdoption || !time.Now().Before(job.Disposition.Preferred.ExpiresAt)) {
		resume = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeAdoption, PriorUnknown: true})
	}
	lookup := resume.Action() == orchestration.Lookup
	var tool, key string
	var args csvObject
	var mutation bool
	var err error
	if j.Stage == "CONTEXT" && j.ExpiredID != "" {
		tool, args = "semantic.proposal.read", csvObject{"reviewBatchId": j.ExpiredID}
	} else if j.Stage == "REMOVE" && !read {
		if len(j.Obsolete) == 0 || !CanonicalUUID(j.BatchID) {
			return ErrConflict
		}
		id := j.Obsolete[0].RevisionID
		tool, key, mutation = "semantic.approval.request", tableEffectKey(job, "REMOVE", id), true
		args = csvObject{"batchAction": "REMOVE", "reviewContextRef": d.AnalysisID, "commandKey": key, "item": csvObject{"revisionId": id}}
	} else if j.Stage == "CHECK" || j.Stage == "REVIEW" || read && (j.Stage == "SUBMIT" || j.Stage == "REMOVE") {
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
		if j.LookupAdoption {
			return ErrConflict
		}
		return ErrTableAssessmentExpired
	}
	decision := result.Decision
	if !decision.Valid() {
		decision = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: result, Err: err})
	}
	switch decision.Action() {
	case orchestration.ReadReceipt:
		if j.transitionTerms(readTermReceipt) != saveTerms {
			return ErrConflict
		}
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
		if j.Stage == "RESUBMIT" && !read && decision.Observation().Status == 409 && decision.Observation().Code == "SEM_REVIEW_BATCH_ALREADY_RESUBMITTED" {
			j.transitionTerms(readTermReceipt)
			return nil
		}
		if j.Stage == "ADOPT" && !read && !decision.Uncertain() && catalogConflict(decision.Observation()) {
			event := catalogConflict409
			if decision.Observation().Status == 404 {
				event = referenceGone
			}
			if errors.Is(decision.Diagnosis(), ErrTableAssessBindingStale) {
				event = successor
			}
			if j.transitionTerms(event) == saveTerms {
				return nil
			}
		}
		return attemptFailure(decision, err)
	}
	if err != nil || result.Problem != nil {
		return ErrConflict
	}
	j.Slot = 0
	switch j.Stage {
	case "ADOPT":
		return j.adopted(result.Body, read, items)
	case "VALIDATE":
		if code := tableReviewResponse(&job, read, result.Body); code != "" {
			return ErrProfile
		}
		j.Effect = job.Effect
		if j.Effect.Stage != "ADD" {
			return ErrProfile
		}
		j.transitionTerms(validatedTerm)
		return nil
	default:
		return j.observeBatch(d, result.Body)
	}
}

func validExpiry(b csvReviewBatch) bool {
	action := "NONE"
	if b.Counts.Expired > 0 && b.SuccessorBatchID == "" {
		action = "RESUBMIT_REVIEW"
	}
	return b.State == "EXPIRED" && ValidBatchHash(b.Version) && CanonicalUUID(b.ReviewBatchID) &&
		b.CurrentChallenge.ChallengeID == b.ReviewBatchID && b.CurrentChallenge.ChallengeStatus == "EXPIRED" && !b.CurrentChallenge.ExpiresAt.IsZero() &&
		(b.SuccessorBatchID == "" || CanonicalUUID(b.SuccessorBatchID) && b.SuccessorBatchID != b.ReviewBatchID) &&
		slices.Equal(b.AllowedActions, []string{action})
}
func (j CSVTerms) reviewMember(id, semantic, kind string) bool {
	return slices.Contains(j.ReviewIDs, id) && slices.ContainsFunc(j.Missing, func(t CSVTermUse) bool {
		return t.RevisionID == id && t.SemanticID == semantic && t.ArtifactType == kind
	})
}

// A second PROPOSE authorizes renewal. Re-read the parent by ID: the
// context lookup can instead return a collecting tail or a newer card.
func (j *CSVTerms) observeRenewal(b csvReviewBatch) error {
	if min(100, b.MaxItems) != j.Limit || !CanonicalUUID(j.ExpiredID) {
		return ErrConflict
	}
	if j.Stage == "RESUBMIT" && !j.Effect.Sent {
		if !CanonicalUUID(b.ReviewBatchID) || b.ReviewBatchID == j.ExpiredID || b.ItemCount != len(j.ReviewIDs) || b.State != "UNDER_REVIEW" && b.State != "DECIDED" && b.State != "EXPIRED" {
			return ErrConflict
		}
		// Check the successor link on the parent even on a direct success.
		j.Effect.BatchID = b.ReviewBatchID
		j.transitionTerms(readTermReceipt)
		return nil
	}
	if b.ReviewBatchID != j.ExpiredID || !validExpiry(b) || b.ItemCount != len(j.Expired) || b.ItemCount == 0 {
		return ErrConflict
	}
	if j.Stage == "RESUBMIT" {
		if b.SuccessorBatchID == "" || j.Effect.BatchID != "" && j.Effect.BatchID != b.SuccessorBatchID {
			return ErrConflict
		}
		j.BatchID = b.SuccessorBatchID
		j.transitionTerms(followReview)
		return nil
	}
	if b.SuccessorBatchID == "" && b.Version != j.ExpiredVersion {
		return ErrConflict
	}
	// A changed plan can reuse ready drafts, but cannot resubmit omitted
	// items. Recollect only its selected rows with their validation receipts.
	var ids []string
	for _, old := range j.Expired {
		if old.Outcome != "EXPIRED" {
			continue
		}
		for n := j.Added; n < len(j.Missing); n++ {
			t := &j.Missing[n]
			if t.SemanticID == old.SemanticID && t.ArtifactType == old.ArtifactType {
				t.RevisionID, t.Version, t.ValidationRun, t.RowVersion = old.RevisionID, old.Version, old.ValidationRun, old.RowVersion
				ids = append(ids, t.RevisionID)
				break
			}
		}
	}
	if len(ids) != len(j.Expired) || j.Added+len(ids) != len(j.Missing) || len(j.Obsolete) != 0 {
		if b.SuccessorBatchID != "" {
			return ErrConflict
		}
		j.Effect.PreviousBatchID = j.ExpiredID
		j.transitionTerms(rebuildReview)
		return nil
	}
	j.ReviewIDs = ids
	j.Remaining, j.RemainingBatchID = j.Added, j.BatchID
	j.Added = len(j.Missing)
	if b.SuccessorBatchID != "" {
		j.BatchID = b.SuccessorBatchID
		j.transitionTerms(followReview)
	} else {
		j.transitionTerms(resubmitReview)
	}
	return nil
}
