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
	proofsComplete
	noFit
	unprovenTerm
	stillRefused
	contextEmpty
	contextCollected
	adoptedTerm
	validatedTerm
	addedTerm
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
	case "PIN", "ASSESS", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "SUBMIT", "REVIEW", "READY", "CHANGE", "HELD":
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
		case "ADOPT", "VALIDATE", "ADD", "SUBMIT":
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
		j.LookupAdoption = false
		j.RequireSuccessor = event == referenceGone || event == catalogConflict409
		j.Stage, j.Renew = "PIN", true
	case pinCurrent, pinAssess:
		if stage != "PIN" {
			return rejectEvent
		}
		j.RequireSuccessor, j.AwaitPin = false, false
		j.Stage = "CONTEXT"
		if event == pinAssess {
			j.Stage, j.Index = "ASSESS", 0
			j.Refreshed = map[int]TableCandidate{}
		}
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
	for _, receipt := range collected {
		t, ok := byID[receipt.SemanticID]
		if !ok || t.ArtifactType != receipt.ArtifactType || !CanonicalUUID(receipt.RevisionID) || receipt.Version == "" || receipt.Outcome != "" {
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
	j.Missing, j.Added = ordered, len(collected)
	return nil
}

// Keep receipts across repeated clarifications, even when the new plan
// itself still needs clarification and collection has not finished yet.
func (j *CSVTerms) inherit(old CSVTerms) error {
	j.Started, j.Attempts, j.Serial = old.Started, old.Attempts, old.Serial
	j.AssessmentRevision = max(old.AssessmentRevision, j.AssessmentRevision)
	j.PreviousApprovals = slices.Clone(old.PreviousApprovals)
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
				j.AwaitPin = old.Reason == "CSV_TERMS_REJECTED"
			case t.Outcome != "":
				j.Refused = append(j.Refused, t)
			default:
				j.Retained = append(j.Retained, t)
			}
		}
		if len(j.Retained) != old.Remaining {
			return ErrConflict
		}
	} else if old.Added > 0 {
		if old.Added > len(old.Missing) {
			return ErrConflict
		}
		j.Retained = slices.Clone(old.Missing[:old.Added])
	}
	j.Renew = j.Renew || old.Renew || len(j.PreviousApprovals) > 0 || len(j.Retained) > 0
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
