package analysis

import "slices"

// Events describe verified facts, never raw replies. A checkpoint is saved
// before executing the next effect. Only resume can dispatch owner work.
type termEvent uint8

const (
	resumeTerms termEvent = iota
	replayTerms
	changeColumn
	changeClass
	changePlan
	referenceGone
	catalogConflict409
	successor
	expiredProof
	pinCurrent
	pinAssess
	needContext
	fitChoice
	proofsComplete
	noFit
	unprovenTerm
	stillRefused
	contextEmpty
	contextCollected
	adoptedTerm
	validatedTerm
	addedTerm
	expiredReview
	resubmitReview
	rebuildReview
	followReview
	reuseTerm
	continuePage
	awaitReview
	removeTerm
	removedTerm
	discardedCollection
	checkedBatch
	submittedBatch
	approvedBatch
	partialBatch
	refusedBatch
	partialWithTail
	readTermReceipt
	pauseTerms
	stopTerms
)

type termEffect uint8

const (
	rejectEvent termEffect = iota
	returnProgress
	saveTerms
	readPin
	assessChoice
	querySemantic
	reconcileTerm
	prepareCSV
	recollect
)

// transitionTerms is the single writer of the journal phase after creation.
// The receiver is the working copy of the checkpoint. No clock, I/O, attempt
// increment or selection change is implicit in a transition.
func (j *CSVTerms) transitionTerms(event termEvent) termEffect {
	stage := j.Stage
	switch stage {
	case "PIN", "ASSESS", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "REMOVE", "SUBMIT", "RESUBMIT", "REVIEW", "READY", "CHANGE", "HELD":
	default:
		return rejectEvent
	}
	if event == replayTerms {
		return returnProgress
	}
	if event == resumeTerms {
		switch stage {
		case "CHANGE", "HELD":
			return returnProgress
		case "PIN":
			return readPin
		case "ASSESS":
			return assessChoice
		case "READY":
			return prepareCSV
		default:
			if j.Effect.Sent || j.LookupAdoption {
				return reconcileTerm
			}
			return querySemantic
		}
	}
	if stage == "HELD" {
		return rejectEvent
	}
	if stage == "CHANGE" {
		switch event {
		case changeColumn, changeClass, changePlan:
			return recollect
		default:
			return rejectEvent
		}
	}
	switch event {
	case stopTerms:
		j.Stage = "HELD"
	case pauseTerms:
		if stage == "READY" {
			j.Stage, j.Renew = "PIN", true
		}
	case readTermReceipt:
		switch stage {
		case "ADOPT", "VALIDATE", "ADD", "REMOVE", "SUBMIT", "RESUBMIT":
		default:
			return rejectEvent
		}
		j.Effect.Sent = true
	case referenceGone, catalogConflict409, successor, expiredProof:
		// A receipt beats a stale pin. Neither a publication nor expiry may
		// replace a possibly consumed adoption. Reopen its exact admission first.
		if j.Effect.Sent {
			return rejectEvent
		}
		switch stage {
		case "ADOPT":
			if !j.LookupAdoption && event != expiredProof {
				j.LookupAdoption = true
				return saveTerms
			}
		case "ASSESS", "READY", "CONTEXT", "PIN":
		default:
			return rejectEvent
		}
		j.CheckPin = stage == "ADOPT" && j.LookupAdoption && event == successor
		j.LookupAdoption = false
		j.RequireSuccessor = event == referenceGone || event == catalogConflict409
		j.Stage, j.Renew = "PIN", true
	case pinCurrent, pinAssess:
		if stage != "PIN" {
			return rejectEvent
		}
		j.RequireSuccessor, j.AwaitPin, j.CheckPin = false, false, false
		j.Stage = "CONTEXT"
		if event == pinAssess {
			j.Stage, j.Index = "ASSESS", 0
			j.Refreshed = map[int]TableCandidate{}
		}
	case fitChoice:
		if stage != "ASSESS" {
			return rejectEvent
		}
		j.Index++
	case needContext, proofsComplete:
		if stage != "ASSESS" {
			return rejectEvent
		}
		j.Renew = false
		j.Stage = "READY"
		if event == needContext {
			j.Stage, j.Index = "CONTEXT", j.Added
		}
	case noFit, unprovenTerm, stillRefused:
		if stage != "PIN" && stage != "ASSESS" {
			return rejectEvent
		}
		j.Stage, j.Reason = "CHANGE", "NO_FIT_CANDIDATE"
		if event == unprovenTerm {
			j.Reason, j.Index = "CSV_TERM_PROOF_REQUIRED", -1
		} else if event == stillRefused {
			j.Reason = "CSV_TERMS_REJECTED"
		}
	case continuePage:
		if stage != "CHECK" && stage != "REVIEW" {
			return rejectEvent
		}
	case awaitReview:
		if stage != "REVIEW" {
			return rejectEvent
		}
		j.Offset, j.Checked, j.PageVersion = 0, nil, ""
	case expiredReview:
		if stage != "REVIEW" {
			return rejectEvent
		}
		j.ExpiredID, j.ExpiredVersion = j.BatchID, j.PageVersion
		j.Offset, j.PageVersion = 0, ""
		j.Stage, j.Reason = "CHANGE", "CSV_TERMS_EXPIRED"
	case rebuildReview:
		if stage != "CONTEXT" {
			return rejectEvent
		}
		j.ExpiredID = ""
		if len(j.Missing)+len(j.Obsolete) == 0 {
			j.Stage, j.Index = "ASSESS", 0
		}
	case resubmitReview:
		if stage != "CONTEXT" {
			return rejectEvent
		}
		j.Stage = "RESUBMIT"
	case followReview:
		if stage != "REVIEW" && stage != "RESUBMIT" && stage != "CONTEXT" {
			return rejectEvent
		}
		if stage != "REVIEW" {
			j.BatchNumber++
		}
		j.Stage, j.Effect, j.Offset, j.PageVersion = "REVIEW", TableReviewEffect{}, 0, ""
		j.ExpiredID, j.ExpiredVersion, j.Expired = "", "", nil
	case reuseTerm:
		if stage != "ADOPT" {
			return rejectEvent
		}
		j.Stage = "ADD"
	case contextEmpty, contextCollected:
		if stage != "CONTEXT" {
			return rejectEvent
		}
		j.Stage = "ADOPT"
		if event == contextCollected {
			j.Stage = "CHECK"
		}
	case adoptedTerm:
		if stage != "ADOPT" {
			return rejectEvent
		}
		j.Stage, j.LookupAdoption, j.Effect.Sent = "VALIDATE", false, false
	case validatedTerm:
		if stage != "VALIDATE" {
			return rejectEvent
		}
		j.Stage, j.Effect.Sent = "ADD", false
	case addedTerm:
		if stage != "ADD" {
			return rejectEvent
		}
		j.Index++
		j.Added, j.Effect = j.Index, TableReviewEffect{}
		j.Stage = "ADOPT"
		if j.Index == len(j.Missing) {
			j.Stage = "CHECK"
		}
	case removeTerm:
		if stage != "CHECK" {
			return rejectEvent
		}
		j.Offset, j.Checked, j.PageVersion = 0, nil, ""
		j.Stage = "REMOVE"
	case removedTerm, discardedCollection:
		if stage != "REMOVE" || len(j.Obsolete) == 0 {
			return rejectEvent
		}
		j.Obsolete = j.Obsolete[1:]
		j.Effect = TableReviewEffect{}
		j.Stage = "CHECK"
		if event == discardedCollection {
			j.BatchID = ""
			j.Stage, j.Index = "ADOPT", 0
			if len(j.Missing) == 0 {
				j.Stage = "ASSESS"
				j.Index = 0
			}
		}
	case checkedBatch:
		if stage != "CHECK" {
			return rejectEvent
		}
		j.Offset, j.Checked, j.PageVersion = 0, nil, ""
		j.Stage = "SUBMIT"
		if j.Added < len(j.Missing) && j.Submitted == 0 {
			j.Stage, j.Index = "ADOPT", j.Added
		}
	case submittedBatch:
		if stage != "SUBMIT" {
			return rejectEvent
		}
		j.BatchNumber++
		j.ReviewIDs, j.Expired = nil, nil
		j.Stage, j.Effect.Sent = "REVIEW", false
	case approvedBatch, partialBatch, refusedBatch, partialWithTail:
		if stage != "REVIEW" {
			return rejectEvent
		}
		j.Offset, j.PageVersion = 0, ""
		if event != approvedBatch {
			j.Stage, j.Reason = "CHANGE", "CSV_TERMS_REJECTED"
		} else {
			j.Submitted = len(j.Missing) - j.Remaining
			j.Stage, j.AwaitPin = "PIN", true
			if j.Remaining > 0 {
				j.Stage, j.BatchID = "CHECK", j.RemainingBatchID
			}
		}
	default:
		return rejectEvent
	}
	return saveTerms
}

// Match by immutable identity, not by position. New choices can sort before
// existing revisions. The collected prefix is checked at the owner in full
// before a new adoption or submission.
func (j *CSVTerms) restoreCollection(terms, collected []CSVTermUse) error {
	byID := make(map[string]CSVTermUse, len(terms))
	for _, t := range terms {
		byID[t.SemanticID] = t
	}
	ordered := make([]CSVTermUse, 0, len(terms))
	var obsolete []CSVTermUse
	seen := map[string]bool{}
	for _, receipt := range collected {
		t, ok := byID[receipt.SemanticID]
		if seen[receipt.SemanticID] || !CanonicalUUID(receipt.RevisionID) || receipt.Version == "" || receipt.Outcome != "" {
			return ErrConflict
		}
		seen[receipt.SemanticID] = true
		if !ok {
			// Only a new authorized plan can retire receipts inherited from
			// CHANGE. A repin alone must never delete a collected revision.
			if len(j.PriorIntents) == 0 || slices.Contains(j.Required, receipt.SemanticID) || !CanonicalUUID(j.BatchID) ||
				!slices.ContainsFunc(j.Retained, func(old CSVTermUse) bool {
					return old.SemanticID == receipt.SemanticID && old.ArtifactType == receipt.ArtifactType && old.RevisionID == receipt.RevisionID && old.Version == receipt.Version
				}) {
				return ErrConflict
			}
			obsolete = append(obsolete, receipt)
			continue
		}
		if t.ArtifactType != receipt.ArtifactType {
			return ErrConflict
		}
		t.RevisionID, t.Version = receipt.RevisionID, receipt.Version
		ordered = append(ordered, t)
		delete(byID, t.SemanticID)
	}
	for _, t := range terms {
		if _, ok := byID[t.SemanticID]; ok {
			ordered = append(ordered, t)
		}
	}
	j.Missing, j.Added, j.Obsolete = ordered, len(collected)-len(obsolete), obsolete
	return nil
}

// Keep receipts across repeated clarifications, even when the new plan
// itself still needs clarification and collection has not finished yet.
func (j *CSVTerms) inherit(old CSVTerms) error {
	j.Started, j.Attempts, j.Serial = old.Started, old.Attempts, old.Serial
	j.AssessmentRevision = max(old.AssessmentRevision, j.AssessmentRevision)
	j.PreviousApprovals = slices.Clone(old.PreviousApprovals)
	j.ExpiredID, j.ExpiredVersion, j.Expired = old.ExpiredID, old.ExpiredVersion, slices.Clone(old.Expired)
	j.Refused = slices.Clone(old.Refused)
	j.Retained = slices.Clone(old.Retained)
	j.Pin, j.AwaitPin = old.Pin, old.AwaitPin
	j.BatchID, j.Limit = old.BatchID, old.Limit
	j.PriorIntents = make(map[string]string, len(old.PriorIntents)+1)
	for key, intent := range old.PriorIntents {
		j.PriorIntents[key] = intent
	}
	j.PriorIntents[old.Command.CommandKey] = old.Intent
	if old.BatchNumber > 0 {
		j.BatchID, j.Retained = old.RemainingBatchID, nil
		for _, t := range old.Missing {
			switch {
			case t.Approved:
				j.PreviousApprovals = append(j.PreviousApprovals, t)
				// A no-FIT after a full approval is already on the successor.
				j.AwaitPin = old.Reason == "CSV_TERMS_REJECTED" || old.Reason == "CSV_TERMS_EXPIRED"
			case t.Outcome == "EXPIRED" || t.Outcome == "NOT_READY":
				j.Expired = append(j.Expired, t)
			case t.Outcome == "REJECTED" || t.Outcome == "CHANGES_REQUESTED":
				j.Refused = append(j.Refused, t)
			default:
				j.Retained = append(j.Retained, t)
			}
		}
		if len(j.Retained) != old.Remaining {
			return ErrConflict
		}
	} else if old.Added > 0 || len(old.Obsolete) > 0 {
		if old.Added > len(old.Missing) {
			return ErrConflict
		}
		j.Retained = slices.Concat(old.Missing[:old.Added], old.Obsolete)
	}
	j.Renew = j.Renew || old.Renew || len(j.PreviousApprovals) > 0 || len(j.Retained) > 0 || j.ExpiredID != ""
	j.checkRefusals()
	return nil
}

func (j *CSVTerms) checkRefusals() {
	if j.Stage == "CHANGE" {
		return
	}
	for n, t := range j.Missing {
		for _, r := range j.Refused {
			if t.SemanticID == r.SemanticID {
				j.Missing[n].Outcome = r.Outcome
				if j.Stage != "CHANGE" {
					j.Index = t.Ordinal
					j.transitionTerms(stillRefused)
				}
			}
		}
	}
}
