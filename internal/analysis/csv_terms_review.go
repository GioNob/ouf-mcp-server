package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

var errTermsChanged = errors.New("CSV owner observation changed")

// A verified terminal observation belongs to the revision. The working
// journal can disappear between two corrections of the same CSV.
type CSVTermBatch struct {
	State, Version, Successor string
	Items                     []CSVTermUse
}

func (j *CSVTerms) restoreRevision(r CSVRevision) {
	j.Started, j.Attempts, j.AssessmentRevision = r.Started, r.chargedAttempts(), r.AssessmentRevision
	j.History, j.Recoveries, j.ServiceWait = maps.Clone(r.TermHistory), r.Recoveries, r.ServiceWait
	for _, batch := range j.History {
		for _, t := range batch.Items {
			switch t.Outcome {
			case "PUBLISHED":
				j.PreviousApprovals = append(j.PreviousApprovals, t)
			case "REJECTED", "CHANGES_REQUESTED":
				j.Refused = append(j.Refused, t)
			}
		}
	}
	j.checkRefusals()
}

func sameMembers(a, b []CSVTermUse) bool {
	if len(a) != len(b) {
		return false
	}
	for _, t := range a {
		if !slices.ContainsFunc(b, func(u CSVTermUse) bool {
			return t.RevisionID == u.RevisionID && t.SemanticID == u.SemanticID && t.ArtifactType == u.ArtifactType && t.Version == u.Version
		}) {
			return false
		}
	}
	return true
}

// A superseded card can acquire a successor after the journal has
// disappeared. Observe the old members independently of today's selection.
func (j *CSVTerms) recheckHistory(b csvReviewBatch, prior CSVTermBatch) error {
	scan := &CSVTerms{Stage: "REVIEW", Detached: true, BatchNumber: 1, BatchID: b.ReviewBatchID, Limit: min(100, b.MaxItems), Missing: slices.Clone(prior.Items), Remaining: b.RemainingCount, RemainingBatchID: b.RemainingBatchID}
	for n := range scan.Missing {
		scan.Missing[n].Outcome = ""
		scan.Missing[n].Approved = false
	}
	j.Recheck = scan
	j.transitionTerms(reconcileTerms)
	return nil
}

func (j *CSVTerms) discardPage() {
	j.Offset, j.PageVersion, j.Checked, j.Partial = 0, "", nil, nil
}

// Context prefers a live or newer card to its expired predecessor. Its
// members narrow the search, but only the predecessor can attest the link.
func (j *CSVTerms) findPredecessor(b csvReviewBatch) error {
	if !CanonicalUUID(b.ReviewBatchID) || !ValidBatchHash(b.Version) || b.ItemsOffset != 0 || len(b.Items) == 0 || b.ItemCount < len(b.Items) {
		return ErrConflict
	}
	var parents []string
	for id, prior := range j.History {
		if prior.State != "EXPIRED" || !CanonicalUUID(id) || len(prior.Items) < b.ItemCount {
			continue
		}
		if _, seen := j.History[prior.Successor]; seen {
			continue
		}
		matches := true
		for _, item := range b.Items {
			if !slices.ContainsFunc(prior.Items, func(t CSVTermUse) bool {
				return item.RevisionID == t.RevisionID && item.SemanticID == t.SemanticID && item.ArtifactType == t.ArtifactType
			}) {
				matches = false
				break
			}
		}
		if matches {
			parents = append(parents, id)
		}
	}
	if len(parents) == 0 {
		return ErrConflict
	}
	slices.Sort(parents)
	j.ContextTarget, j.Parents = b.ReviewBatchID, parents
	return nil
}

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
	if j.Offset > 0 && ValidBatchHash(b.Version) && j.PageVersion != b.Version && b.ReviewBatchID == j.BatchID {
		j.transitionTerms(reconcileTerms)
		return nil
	}
	if (j.Stage == "CONTEXT" && j.ExpiredID != "") || j.Stage == "RESUBMIT" {
		return j.observeRenewal(b)
	}
	if j.Stage == "CONTEXT" {
		if len(j.Parents) > 0 {
			id := j.Parents[0]
			prior := j.History[id]
			if b.ReviewBatchID != id || !validExpiry(b) || b.ItemCount != len(prior.Items) || prior.Successor != "" && prior.Successor != b.SuccessorBatchID {
				return ErrConflict
			}
			j.Parents = j.Parents[1:]
			if b.SuccessorBatchID != "" {
				return j.recheckHistory(b, prior)
			}
			if len(j.Parents) == 0 {
				return ErrConflict
			}
			return nil
		}
		// These are observation actions. Authority is checked on each command.
		if len(b.AllowedActions) != 1 {
			return ErrProfile
		}
		if _, known := j.History[b.ReviewBatchID]; !known && (b.State == "UNDER_REVIEW" || b.State == "DECIDED" || b.State == "EXPIRED") {
			return j.findPredecessor(b)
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
		case "EXPIRED", "DECIDED":
			history, known := j.History[b.ReviewBatchID]
			if !known || history.State != b.State || b.ItemCount != len(history.Items) || !CanonicalUUID(b.ReviewBatchID) || !ValidBatchHash(b.Version) {
				return ErrConflict
			}
			if b.State == "EXPIRED" && !validExpiry(b) || b.State == "DECIDED" && b.AllowedActions[0] != "NONE" && b.AllowedActions[0] != "REVISE_ITEMS" {
				return ErrConflict
			}
			if history.Version != b.Version || history.Successor != b.SuccessorBatchID {
				return j.recheckHistory(b, history)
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
	if j.Effect.Sent && j.Stage == "ADD" && j.Index == 0 && j.BatchID == "" {
		// Context always prefers a collection. The last known closed card
		// can therefore also prove the absence of the first addition.
		previous, known := j.History[b.ReviewBatchID]
		empty := b.State == "NONE" && b.ReviewBatchID == "" && b.ItemCount == 0 && len(b.Items) == 0 && slices.Equal(b.AllowedActions, []string{"NONE"})
		closed := known && (b.State == "EXPIRED" || b.State == "DECIDED") && previous.State == b.State && previous.Version == b.Version && previous.Successor == b.SuccessorBatchID
		if empty || closed {
			return j.resolveTerm(termCommands[j.Stage].absent)
		}
	}
	if !CanonicalUUID(b.ReviewBatchID) || j.BatchID != "" && b.ReviewBatchID != j.BatchID || min(100, b.MaxItems) != j.Limit {
		return ErrConflict
	}
	if j.Effect.Sent && b.State == "COLLECTING" && (j.Stage == "SUBMIT" || j.Stage == "REMOVE" && b.ItemCount == j.Added+len(j.Obsolete) || j.Stage == "ADD" && b.ItemCount == j.Index) {
		// Verify the entire pre-command collection, including every page.
		// Count alone cannot prove that a concurrent writer left it intact.
		if !slices.Equal(b.AllowedActions, []string{"SUBMIT_REVIEW"}) {
			return ErrConflict
		}
		if err := j.checkCollection(b); err != nil || b.NextItemsOffset != nil {
			return err
		}
		return j.resolveTerm(termCommands[j.Stage].absent)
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
	if j.Stage == "CHECK" && (b.State == "UNDER_REVIEW" || b.State == "DECIDED" || b.State == "EXPIRED") {
		// Another authorized caller submitted the exact collecting batch.
		if len(j.Obsolete) != 0 || j.Added != len(j.Missing) {
			return ErrConflict
		}
		j.transitionTerms(checkedBatch)
	}
	if j.Stage == "CHECK" {
		if err := j.checkCollection(b); err != nil || b.NextItemsOffset != nil {
			return err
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
	return j.observeReview(b)
}

func (j *CSVTerms) resolveTerm(event termEvent) error {
	if event == resumeTerms || j.transitionTerms(event) != saveTerms {
		return errTermsChanged
	}
	return nil
}

func (j *CSVTerms) checkCollection(b csvReviewBatch) error {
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
		return nil
	}
	if j.Offset != b.ItemCount {
		return ErrProfile
	}
	return nil
}

func (j *CSVTerms) observeReview(b csvReviewBatch) error {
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
	tail := j.Remaining
	if j.Detached {
		tail = 0
	}
	if j.Stage != "REVIEW" || j.Remaining != b.RemainingCount || j.RemainingBatchID != b.RemainingBatchID || len(j.ReviewIDs) == 0 && j.Submitted+b.ItemCount != len(j.Missing)-tail {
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
			j.transitionTerms(reconcileTerms)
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
	if j.Partial == nil {
		j.Partial = map[int]CSVTermUse{}
	}
	for _, item := range b.Items {
		found := false
		for n, t := range j.Missing {
			if t.RevisionID != item.RevisionID {
				continue
			}
			if _, seen := j.Partial[n]; seen {
				return ErrConflict
			}
			if len(j.ReviewIDs) > 0 && !slices.Contains(j.ReviewIDs, item.RevisionID) || t.Outcome != "" || t.Approved || item.SemanticID != t.SemanticID || item.ArtifactType != t.ArtifactType {
				return ErrConflict
			}
			switch item.ItemState {
			case "PUBLISHED":
				if b.State != "DECIDED" || item.Publication.SemanticVersion != t.Version || !CanonicalUUID(item.Publication.PublicationSetID) {
					return ErrConflict
				}
				t.Approved = true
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
					t.ValidationRun, t.RowVersion = item.CurrentValidationRunID, *item.RowVersion
				}
			default:
				return ErrConflict
			}
			t.Outcome = item.ItemState
			j.Partial[n] = t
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
	batch := CSVTermBatch{State: b.State, Version: b.Version, Successor: b.SuccessorBatchID}
	for n := range j.Missing {
		t, ok := j.Partial[n]
		if !ok {
			continue
		}
		batch.Items = append(batch.Items, t)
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
	if len(batch.Items) != b.ItemCount || got != b.Counts {
		return ErrConflict
	}
	if b.State == "EXPIRED" && (got.Expired+got.NotReady != b.ItemCount || first < 0 || !validExpiry(b) || b.SuccessorBatchID != "" && got.Expired == 0) {
		return ErrConflict
	}
	if j.History == nil {
		j.History = map[string]CSVTermBatch{}
	}
	if prior, ok := j.History[b.ReviewBatchID]; ok && !sameMembers(prior.Items, batch.Items) {
		return ErrConflict
	}
	j.History[b.ReviewBatchID] = batch
	for n, t := range j.Partial {
		j.Missing[n] = t
	}
	j.Partial = nil
	if b.State == "EXPIRED" {
		if b.SuccessorBatchID != "" {
			if _, cycle := j.History[b.SuccessorBatchID]; cycle {
				return ErrConflict
			}
			// Semantic transfers only ready members. The full predecessor
			// stays in history, including any NOT_READY rows.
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
	if j.Detached {
		j.Remaining, j.RemainingBatchID = 0, ""
	} else if first < 0 && len(j.ReviewIDs) > 0 {
		for _, t := range j.Missing {
			if t.Outcome == "NOT_READY" {
				// The successor approved only a subset. The remaining rows
				// need a fresh choice, never mark them as published.
				j.Index = t.Ordinal
				j.transitionTerms(expiredReview)
				j.ExpiredID, j.ExpiredVersion = "", ""
				return nil
			}
		}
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

func (j *CSVTerms) adopted(raw []byte, read bool, items []TableReviewItem, pipeline *CSVPipeline) error {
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
	provider := "ONTOPIA_MIRROR"
	if t.Ordinal < 0 || t.Ordinal >= len(items) || t.Role == "COLUMN" && items[t.Ordinal].Disposition.Preferred == nil {
		return ErrProfile
	}
	if t.Role == "COLUMN" && pipeline != nil && pipeline.Columns[t.Ordinal] != nil {
		if id := pipeline.Columns[t.Ordinal].Live.provider(items[t.Ordinal].Disposition.Preferred.Origin); id != "" {
			provider = id
		}
	}
	if json.Unmarshal(raw, &a) != nil || a.Status != "DRAFT" || a.Origin != "DISCOVERY" || a.AssessRef != t.AssessRef || a.BindingHash != t.BindingHash || a.TargetOrdinal == nil || *a.TargetOrdinal != t.Ordinal || a.SemanticID != t.SemanticID || a.SemanticVersion == "" || !CanonicalUUID(a.ArtifactID) || !CanonicalUUID(a.RevisionID) || !CanonicalUUID(a.RequestID) || !CanonicalUUID(a.CandidateID) || a.ExpectedRowVersion == nil || *a.ExpectedRowVersion < 0 || *a.ExpectedRowVersion > 1<<53-1 || a.Provenance.CanonicalURI != t.SemanticID || a.Provenance.ProviderID != provider {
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
	if scan := j.Recheck; scan != nil {
		if !scan.Detached || scan.Stage != "REVIEW" || scan.Recheck != nil {
			return ErrConflict
		}
		// Read-only scan. Never resubmit or adopt for the superseded plan.
		if err := scan.semantic(ctx, w, i, sum, d, items); err != nil {
			return err
		}
		if j.ContextTarget != "" {
			if _, visited := scan.History[j.ContextTarget]; visited || scan.BatchID == j.ContextTarget {
				j.ContextTarget, j.Parents = "", nil
			} else if !scan.ChallengeEnd.IsZero() || scan.Stage != "REVIEW" && scan.Pending == "" {
				j.Recheck = nil
				if len(j.Parents) == 0 {
					return ErrConflict
				}
				return nil
			}
		}
		if scan.Stage == "REVIEW" {
			return nil
		}
		if scan.Pending != "" {
			scan.transitionTerms(pinCurrent)
			j.transitionTerms(reconcileTerms)
			return nil
		}
		for id, b := range scan.History {
			if old, ok := j.History[id]; ok && !sameMembers(old.Items, b.Items) {
				return ErrConflict
			}
			j.History[id] = b
		}
		for _, t := range scan.Missing {
			switch t.Outcome {
			case "PUBLISHED":
				j.PreviousApprovals = append(j.PreviousApprovals, t)
			case "REJECTED", "CHANGES_REQUESTED":
				j.Refused = append(j.Refused, t)
			}
		}
		j.Recheck = nil
		j.transitionTerms(reconcileTerms)
		return nil
	}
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
	// Only a chain with no effect permits replacement of its assessment.
	expired := j.Stage == "ADOPT" && !read && !time.Now().Before(job.Disposition.Preferred.ExpiresAt)
	renew := func() error {
		j.LookupAdoption, j.Slot, j.Effect = false, 0, TableReviewEffect{}
		if j.Renew {
			// The pin changed too. Every column is due for a new check.
			return ErrTableAssessmentExpired
		}
		j.AssessmentRevision++
		j.RenewProof = true
		return nil
	}
	if expired || j.Stage == "ADOPT" && !read && j.LookupAdoption {
		resume = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.ResumeAdoption, PriorUnknown: true})
	}
	lookup := resume.Action() == orchestration.Lookup
	var tool, key string
	var args csvObject
	var mutation bool
	var err error
	if j.Stage == "CONTEXT" && len(j.Parents) > 0 {
		tool, args = "semantic.proposal.read", csvObject{"reviewBatchId": j.Parents[0]}
	} else if j.Stage == "CONTEXT" && j.ExpiredID != "" {
		tool, args = "semantic.proposal.read", csvObject{"reviewBatchId": j.ExpiredID, "itemsOffset": j.Offset}
	} else if read {
		tool = "semantic.proposal.read"
		switch termCommands[j.Stage].uncertain {
		case "commandKey":
			args = csvObject{"commandKey": j.Effect.CommandKey}
		case "reviewContextRef":
			args = csvObject{"reviewContextRef": d.AnalysisID}
			if j.Offset > 0 {
				args = csvObject{"reviewBatchId": j.BatchID, "itemsOffset": j.Offset}
			}
		case "reviewBatchId":
			args = csvObject{"reviewBatchId": j.BatchID, "itemsOffset": j.Offset}
		case "predecessor":
			args = csvObject{"reviewBatchId": j.ExpiredID, "itemsOffset": j.Offset}
		default:
			return ErrConflict
		}
		w.termsReceipt = true
	} else if j.Stage == "REMOVE" {
		if len(j.Obsolete) == 0 || !CanonicalUUID(j.BatchID) {
			return ErrConflict
		}
		id := j.Obsolete[0].RevisionID
		tool, key, mutation = "semantic.approval.request", tableEffectKey(job, "REMOVE", id), true
		args = csvObject{"batchAction": "REMOVE", "reviewContextRef": d.AnalysisID, "commandKey": key, "item": csvObject{"revisionId": id}}
	} else if j.Stage == "CHECK" || j.Stage == "REVIEW" {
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
		if err := j.reviewSlot(&w); err != nil {
			return err
		}
		if j.Effect.CommandKey != "" && j.Effect.CommandKey != key {
			return ErrConflict
		}
		j.Effect.CommandKey = key
	}
	w.termsLookup = lookup
	// The journal owns the selector and page position, including on restart.
	w.savedReviewPage = tool == "semantic.proposal.read" && j.Offset >= 0 &&
		(j.Offset == 0 || ValidBatchHash(j.PageVersion)) && (read || j.Stage == "CHECK" || j.Stage == "REVIEW" || j.Stage == "CONTEXT")
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, tool, args, key, ErrConflict, lookup, adoptionContext(job))
	if result.CSVSemanticAttempt > w.csvReviewAttempt {
		j.Slot += result.CSVSemanticAttempt - w.csvReviewAttempt
	}
	decision := result.Decision
	if !decision.Valid() {
		decision = orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: result, Err: passing(result, err)})
	}
	switch decision.Action() {
	case orchestration.Retry:
		if !read {
			return ErrConflict
		}
		if j.Offset != 0 {
			// A negative read halfway through a collection cannot undo
			// evidence already seen on its first page.
			return errTermsChanged
		}
		return j.resolveTerm(termCommands[j.Stage].absent)
	case orchestration.Correct:
		if !lookup {
			return ErrConflict
		}
		return renew()
	case orchestration.ReadReceipt:
		j.Confirmed = decision.State() == orchestration.Succeeded
		if j.transitionTerms(readTermReceipt) != saveTerms {
			return ErrConflict
		}
		return nil
	case orchestration.Wait:
		if mutation && decision.State() != orchestration.Running {
			j.Confirmed = decision.State() == orchestration.Succeeded
			j.Effect.Sent = decision.Uncertain()
			if !j.Effect.Sent && j.Stage != "ADOPT" {
				j.Slot++
			}
		}
		return &BatchMandateError{decision}
	case orchestration.Accept, orchestration.Proceed:
	default:
		if decision.Denied() {
			return orchestration.ErrUnauthorized
		}
		obs := decision.Observation()
		if !read && !decision.Uncertain() && catalogConflict(obs) {
			// Reopening has walked every admission for this key. An explicit
			// non-delivery is the only permission to replace an adoption proof.
			if j.Stage == "ADOPT" && !time.Now().Before(job.Disposition.Preferred.ExpiresAt) {
				return renew()
			}
			j.LookupAdoption, j.Slot = false, 0
			j.Effect.CommandKey = ""
			j.RequireSuccessor = obs.Status == 404
			return ErrTableAssessBindingStale
		}
		if mutation && !decision.Uncertain() && obs.Status == 409 {
			if event, ok := termCommands[j.Stage].conflict409[obs.Code]; ok {
				if j.transitionTerms(event) != saveTerms {
					return ErrConflict
				}
				return nil
			}
		}
		return attemptFailure(decision, err)
	}
	if err != nil || result.Problem != nil {
		return ErrConflict
	}
	// A receipt read may prove no effect. Keep its slot until we know.
	if !read || j.Stage == "ADOPT" || j.Stage == "VALIDATE" {
		j.Slot, j.Confirmed = 0, false
	}
	switch j.Stage {
	case "ADOPT":
		return j.adopted(result.Body, read, items, d.RowClass.Pipeline)
	case "VALIDATE":
		if code := tableReviewResponse(&job, read, result.Body); code != "" {
			return ErrProfile
		}
		j.Effect = job.Effect
		j.Effect.CommandKey = ""
		if j.Effect.Stage != "ADD" {
			return ErrProfile
		}
		j.transitionTerms(validatedTerm)
		return nil
	default:
		stage := j.Stage
		err := j.observeBatch(d, result.Body)
		if err == nil && j.Stage != stage && !j.Effect.Sent {
			j.Slot, j.Confirmed = 0, false
		}
		return err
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

// The preflight count is not a promise. Semantic freezes readiness only
// when it creates a successor. Scan every page of the predecessor against
// its immutable members, independently of the current selection and tail.
func (j *CSVTerms) renewalPage(b csvReviewBatch) (CSVTermBatch, error) {
	if j.Offset > 0 && b.Version != j.PageVersion {
		j.discardPage()
		return CSVTermBatch{}, nil
	}
	scan := CSVTerms{Stage: "REVIEW", Detached: true, Limit: j.Limit, BatchID: j.ExpiredID,
		Remaining: b.RemainingCount, RemainingBatchID: b.RemainingBatchID,
		Missing: slices.Clone(j.Expired), Offset: j.Offset, PageVersion: j.PageVersion, Partial: j.Partial}
	for n := range scan.Missing {
		t := &scan.Missing[n]
		t.Outcome, t.ValidationRun, t.RowVersion = "", "", 0
	}
	if err := scan.observeReview(b); err != nil {
		return CSVTermBatch{}, err
	}
	j.Offset, j.PageVersion, j.Partial = scan.Offset, scan.PageVersion, scan.Partial
	return scan.History[j.ExpiredID], nil
}

func (j *CSVTerms) observeRenewal(b csvReviewBatch) error {
	if min(100, b.MaxItems) != j.Limit || !CanonicalUUID(j.ExpiredID) {
		return ErrConflict
	}
	if j.Stage == "RESUBMIT" && !j.Effect.Sent {
		if !CanonicalUUID(b.ReviewBatchID) || b.ReviewBatchID == j.ExpiredID || b.ItemCount <= 0 || b.ItemCount > len(j.Expired) || b.State != "UNDER_REVIEW" && b.State != "DECIDED" && b.State != "EXPIRED" {
			return ErrConflict
		}
		// The response binds the successor ID, never its expected members.
		j.Effect.BatchID, j.Confirmed = b.ReviewBatchID, true
		j.transitionTerms(readTermReceipt)
		return nil
	}
	if b.ReviewBatchID != j.ExpiredID || !validExpiry(b) || b.ItemCount != len(j.Expired) || b.ItemCount == 0 {
		return ErrConflict
	}
	prior, known := j.History[j.ExpiredID]
	if prior.Successor != "" && prior.Successor != b.SuccessorBatchID || j.Effect.BatchID != "" && b.SuccessorBatchID != "" && j.Effect.BatchID != b.SuccessorBatchID {
		return ErrConflict
	}
	if _, cycle := j.History[b.SuccessorBatchID]; b.SuccessorBatchID != "" && cycle {
		return ErrConflict
	}
	if j.Stage == "RESUBMIT" && b.SuccessorBatchID != "" {
		// Even a partial page proves the link. Retain it across a crash
		// or a lagging read, but expose no members until the last page.
		j.Effect.BatchID, j.Confirmed = b.SuccessorBatchID, true
	}
	parent, err := j.renewalPage(b)
	if err != nil || parent.State == "" {
		return err
	}
	if known && !sameMembers(prior.Items, parent.Items) {
		return ErrConflict
	}
	if j.Stage == "RESUBMIT" && parent.Successor == "" {
		if j.Effect.BatchID != "" || j.Confirmed {
			return errTermsChanged
		}
		if b.Counts.Expired > 0 {
			return j.resolveTerm(termCommands[j.Stage].absent)
		}
	}
	if j.History == nil {
		j.History = map[string]CSVTermBatch{}
	}
	j.History[j.ExpiredID] = parent
	// A changed plan can reuse ready drafts, but cannot resubmit omitted
	// items. Recollect only its selected rows with their validation receipts.
	start := j.Added
	if j.Stage == "RESUBMIT" {
		start = j.Remaining
	}
	var ids []string
	matched := 0
	for _, old := range parent.Items {
		for n := start; n < len(j.Missing); n++ {
			t := &j.Missing[n]
			if t.SemanticID != old.SemanticID || t.ArtifactType != old.ArtifactType {
				continue
			}
			if j.Stage == "RESUBMIT" && t.RevisionID != "" && (t.RevisionID != old.RevisionID || t.Version != old.Version) {
				return ErrConflict
			}
			matched++
			if old.Outcome == "EXPIRED" {
				t.RevisionID, t.Version, t.ValidationRun, t.RowVersion = old.RevisionID, old.Version, old.ValidationRun, old.RowVersion
				ids = append(ids, t.RevisionID)
			} else if parent.Successor != "" || j.Effect.Sent {
				t.RevisionID, t.Version, t.Outcome = old.RevisionID, old.Version, "NOT_READY"
				t.ValidationRun, t.RowVersion = "", 0
			}
			break
		}
	}
	if matched != len(parent.Items) || start+matched != len(j.Missing) || len(j.Obsolete) != 0 {
		if j.Stage == "RESUBMIT" {
			return ErrConflict
		}
		if parent.Successor != "" {
			j.ExpiredID, j.ExpiredVersion, j.Expired = "", "", nil
			return j.recheckHistory(b, parent)
		}
		j.transitionTerms(rebuildReview)
		return nil
	}
	if len(ids) == 0 {
		return j.resolveTerm(termCommands[j.Stage].unavailable)
	}
	if j.Stage == "CONTEXT" {
		j.Remaining, j.RemainingBatchID = j.Added, j.BatchID
		j.Added = len(j.Missing)
	}
	if parent.Successor != "" {
		j.ReviewIDs, j.BatchID = ids, parent.Successor
		j.transitionTerms(followReview)
	} else {
		j.Expired, j.ExpiredVersion = parent.Items, parent.Version
		j.transitionTerms(resubmitReview)
	}
	return nil
}
