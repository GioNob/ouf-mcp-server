package analysis

import (
	"maps"
	"slices"
	"time"
)

// Events describe verified facts, never raw replies. A checkpoint is saved
// before executing the next effect. Only resume can dispatch owner work.
type termEvent uint8

const (
	resumeTerms termEvent = iota
	replayTerms
	changeColumn
	changeClass
	changePlan
	reconcileTerms
	pinCurrent
	pinAssess
	needContext
	fitChoice
	proofsComplete
	noFit
	unprovenTerm
	stillRefused
	severalFits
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
	confirmedTermReceipt
	termNotApplied
	noTransferableTerms
	discoverCatalog
	pauseTerms
	stopTerms
	searchCatalog
	expandCatalog
	assessCatalog
	incompleteCatalog
	discoverRelation
	acceptCatalogChoice
	refutedKey
)

type termEffect uint8

// The conflict selects a read, never the outcome of that read. Only a
// complete observation can distinguish a retry from an empty predecessor.
var closedReviewConflicts = map[string]termEvent{
	"SEM_REVIEW_BATCH_ALREADY_RESUBMITTED": confirmedTermReceipt,
	"SEM_REVIEW_BATCH_NOT_COLLECTING":      confirmedTermReceipt,
}

var termCommands = map[string]struct {
	uncertain   string
	conflict409 map[string]termEvent
	absent      termEvent
	unavailable termEvent
}{
	"CONTEXT":  {unavailable: rebuildReview},
	"ADOPT":    {uncertain: "commandKey", conflict409: closedReviewConflicts, absent: termNotApplied},
	"VALIDATE": {uncertain: "commandKey", conflict409: closedReviewConflicts, absent: termNotApplied},
	"ADD":      {uncertain: "reviewContextRef", conflict409: closedReviewConflicts, absent: termNotApplied},
	"REMOVE":   {uncertain: "reviewBatchId", conflict409: closedReviewConflicts, absent: termNotApplied},
	"SUBMIT":   {uncertain: "reviewBatchId", conflict409: closedReviewConflicts, absent: termNotApplied},
	"RESUBMIT": {
		uncertain: "predecessor", absent: termNotApplied, unavailable: noTransferableTerms,
		conflict409: map[string]termEvent{
			"SEM_REVIEW_BATCH_ALREADY_RESUBMITTED": confirmedTermReceipt,
			"SEM_REVIEW_BATCH_NOT_COLLECTING":      confirmedTermReceipt,
			"SEM_REVIEW_BATCH_EMPTY":               readTermReceipt,
		},
	},
}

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
	walkCatalog
	findMirrorLink
	finishCatalog
)

// A search belongs to one accepted proposal and one catalog version.
// Reconciliation parks the interrupted column before PIN. A newer pin
// can refer to an already visited publication, even after a restart.
func (j *CSVTerms) discardFrontier() {
	if f := j.Frontier; f != nil {
		j.saveLinkBudget(f)
	}
	j.Frontier, j.Mirror = nil, nil
}

func (j *CSVTerms) saveLinkBudget(f *csvCatalogFrontier) {
	if j.LinkBudgets == nil {
		j.LinkBudgets = map[int]csvLinkBudget{}
	}
	j.LinkBudgets[f.Ordinal] = f.csvLinkBudget
}

func (j CSVTerms) catalogBudgets(pin CSVPin) map[string]csvCatalogBudget {
	if j.Frontier != nil {
		j.LinkBudgets = maps.Clone(j.LinkBudgets)
		j.saveLinkBudget(j.Frontier)
	}
	history := maps.Clone(j.PastCatalogs)
	if len(j.LinkBudgets) > 0 || j.CatalogReads > 0 || j.CatalogChecks > 0 {
		if history == nil {
			history = map[string]csvCatalogBudget{}
		}
		history[pin.SearchVersion()] = csvCatalogBudget{j.LinkBudgets, j.CatalogReads, j.CatalogChecks}
	}
	return history
}

// A proposal can change several columns or none. Keep the per-version
// history even for excluded columns, which can later be reopened.
func (j *CSVTerms) renewCatalog(history map[string]csvCatalogBudget, pin CSVPin) {
	j.resumeCatalog(history, pin)
	j.CatalogReads, j.CatalogChecks = 0, 0
	for ordinal, b := range j.LinkBudgets {
		b.RenewPending = true
		j.LinkBudgets[ordinal] = b
	}
}

// Restore only expenditure. Results from another publication cannot be reused.
func (j *CSVTerms) resumeCatalog(history map[string]csvCatalogBudget, pin CSVPin) {
	j.PastCatalogs = maps.Clone(history)
	version := pin.SearchVersion()
	b := j.PastCatalogs[version]
	delete(j.PastCatalogs, version)
	j.LinkBudgets, j.CatalogReads, j.CatalogChecks = maps.Clone(b.Columns), b.Reads, b.Checks
}

func (j *CSVTerms) bindCatalog(previous, pin CSVPin) {
	j.pinChanged(previous, pin)
	before, after := previous.SearchVersion(), pin.SearchVersion()
	if before != after {
		j.discardFrontier()
		j.resumeCatalog(j.catalogBudgets(previous), pin)
		j.CatalogCache, j.CatalogLabels, j.CatalogMeanings = nil, nil, nil
		j.Unverifiable = ""
	}
	j.Pin = &pin
}

func (j *CSVTerms) endLinkSearch() {
	j.Due = time.Time{}
	if j.Stage != "ASSESS" {
		j.transitionTerms(assessCatalog)
	}
	j.transitionTerms(incompleteCatalog)
}

func (j CSVTerms) linkExpired() bool {
	f := j.Frontier
	return f != nil && j.Stage != "PIN" && j.LinkWork() && (f.Turns >= csvLinkTurns || f.Spent >= csvLinkWindow)
}

// Charge successful search, discovery and assessment steps only. A FIT
// can have retired its frontier during the step.
func (j *CSVTerms) worked(f *csvCatalogFrontier, elapsed time.Duration) {
	f.Turns++
	f.Spent += elapsed
	if j.Frontier == nil {
		j.saveLinkBudget(f)
	}
}

// transitionTerms is the single writer of the journal phase after creation.
// The receiver is the working copy of the checkpoint. No clock, I/O, attempt
// increment or selection change is implicit in a transition.
func (j *CSVTerms) transitionTerms(event termEvent) termEffect {
	stage := j.Stage
	switch stage {
	case "PIN", "SEARCH", "EXPAND", "ASSESS", "CHOICE", "DISCOVERY", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "REMOVE", "SUBMIT", "RESUBMIT", "REVIEW", "READY", "CHANGE", "HELD":
	default:
		return rejectEvent
	}
	if event == replayTerms {
		return returnProgress
	}
	if event == resumeTerms {
		if j.linkExpired() {
			return finishCatalog
		}
		switch stage {
		case "CHANGE", "CHOICE", "HELD":
			return returnProgress
		case "PIN":
			return readPin
		case "SEARCH", "EXPAND":
			return walkCatalog
		case "DISCOVERY":
			return findMirrorLink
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
	if event == reconcileTerms {
		// The pin fences new work. A frozen admission or an identified batch
		// must be observed before any assessment can replace its evidence.
		if stage == "HELD" {
			stage = j.StoppedAt
			j.StoppedAt = ""
		}
		j.discardPage()
		if j.Recheck != nil {
			j.Recheck.discardPage()
			j.Recheck.ChallengeEnd = time.Time{}
			j.Pending = "CONTEXT"
		}
		j.ChallengeEnd = time.Time{}
		j.Reason, j.RenewProof = "", false
		switch stage {
		case "SUBMIT", "REMOVE":
			// With no open admission, derive the action from a fresh collection.
			j.Pending = "CHECK"
			if j.Effect.Sent || j.Effect.CommandKey != "" {
				j.Pending = stage
			}
		case "RESUBMIT":
			j.Pending = stage
			if !j.Effect.Sent && j.Effect.CommandKey == "" {
				j.Pending = "CONTEXT"
				j.Added, j.BatchID = j.Remaining, j.RemainingBatchID
			}
		case "REVIEW", "CHECK", "VALIDATE", "ADD":
			j.Pending = stage
		case "ADOPT":
			if j.Effect.Sent || j.LookupAdoption || j.Effect.CommandKey != "" {
				j.Pending = stage
			}
		case "ASSESS", "SEARCH", "EXPAND", "DISCOVERY", "CHANGE", "CHOICE":
			j.Refreshed = nil
			j.Index = 0
			// PIN must verify the version even after exhausting the old one.
			if f := j.Frontier; f != nil {
				j.PinColumn = new(f.Ordinal)
			}
			j.discardFrontier()
			j.Tried, j.Fits = 0, nil
		}
		j.Stage, j.Renew = "PIN", true
		return saveTerms
	}
	if stage == "HELD" {
		return rejectEvent
	}
	if !j.Active() {
		switch event {
		case acceptCatalogChoice:
			if !j.canChooseCatalog() {
				return rejectEvent
			}
			j.Command.ExpectedRevision++
			j.Repeated = nil
			j.discardFrontier()
			j.Fits = nil
			j.Stage, j.Reason = "ASSESS", ""
			j.Index++
			return saveTerms
		case stopTerms, pauseTerms:
			if !j.WatchesCatalog(j.Command.ExpectedRevision) {
				return rejectEvent
			}
			if event == stopTerms {
				j.StoppedAt, j.Stage = "CHANGE", "HELD"
			}
			return saveTerms
		case discoverCatalog:
			if j.Reason != "NO_FIT_CANDIDATE" {
				return rejectEvent
			}
			j.CatalogDiscovery = true
			j.Stage, j.Reason = "PIN", ""
			return saveTerms
		case changeColumn, changeClass, changePlan:
			return recollect
		default:
			return rejectEvent
		}
	}
	switch event {
	case searchCatalog:
		if stage != "ASSESS" {
			return rejectEvent
		}
		if f := j.Frontier; f != nil && f.Outcome != "" {
			j.Stage, j.Reason = "CHANGE", f.Outcome
			return saveTerms
		}
		j.Stage = "SEARCH"
	case expandCatalog, incompleteCatalog, discoverRelation:
		if stage != "ASSESS" {
			return rejectEvent
		}
		switch event {
		case expandCatalog:
			j.Stage = "EXPAND"
		case incompleteCatalog:
			j.Stage, j.Reason = "CHANGE", CSVSearchIncomplete
			if j.Frontier != nil {
				j.Frontier.Outcome = j.Reason
			}
		case discoverRelation:
			j.Stage = "DISCOVERY"
		}
	case assessCatalog:
		if stage != "SEARCH" && stage != "EXPAND" && stage != "DISCOVERY" {
			return rejectEvent
		}
		j.Stage = "ASSESS"
	case stopTerms:
		if stage == "ADOPT" && !j.Effect.Sent {
			j.LookupAdoption = true
		}
		j.StoppedAt = stage
		j.Stage = "HELD"
	case pauseTerms:
		// A wait never discards verified work. Real changes use reconcileTerms.
	case readTermReceipt, confirmedTermReceipt:
		if termCommands[stage].uncertain == "" || event == confirmedTermReceipt && j.Effect.CommandKey == "" {
			return rejectEvent
		}
		j.Effect.Sent = true
		if event == confirmedTermReceipt {
			j.Confirmed = true
			return j.transitionTerms(reconcileTerms)
		}
	case termNotApplied, noTransferableTerms:
		cmd := termCommands[stage]
		if event != cmd.absent && event != cmd.unavailable || !j.Effect.Sent || j.Effect.CommandKey == "" || j.Confirmed ||
			cmd.uncertain == "predecessor" && j.Effect.BatchID != "" {
			return rejectEvent
		}
		if event == noTransferableTerms {
			if j.Remaining < 0 || j.Remaining >= len(j.Missing) {
				return rejectEvent
			}
			// Keep the verified expiry in history. Only the collecting tail
			// may be inherited as collected by the next authorized choice.
			j.Index = j.Missing[j.Remaining].Ordinal
			j.Added, j.BatchID = j.Remaining, j.RemainingBatchID
			j.ExpiredID, j.ExpiredVersion, j.Expired = "", "", nil
			j.Effect, j.Slot, j.ReviewIDs = TableReviewEffect{}, 0, nil
			j.discardPage()
			j.Stage, j.Reason = "CHANGE", "CSV_TERMS_EXPIRED"
			return saveTerms
		}
		// Advance only the local transport slot. The command, its inputs
		// and its key remain frozen across this checkpoint.
		j.discardPage()
		j.Effect.Sent, j.LookupAdoption = false, false
		j.Slot++
	case pinCurrent, pinAssess:
		if stage != "PIN" {
			return rejectEvent
		}
		j.PinColumn = nil
		j.discardFrontier()
		j.RequireSuccessor, j.AwaitPin = false, false
		if j.Pending != "" {
			j.Stage, j.Pending = j.Pending, ""
			return saveTerms
		}
		j.Stage = "CONTEXT"
		if event == pinAssess {
			j.Repeated = nil
			j.Stage, j.Index = "ASSESS", 0
			j.Refreshed, j.Renewed = map[int]TableCandidate{}, nil
			j.Tried, j.Fits = 0, nil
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
		if j.Reason == CSVMeaningLookup {
			j.Stage = "CHANGE"
		}
		if event == needContext {
			j.Stage, j.Index = "CONTEXT", j.Added
		}
	case refutedKey:
		if stage != "READY" {
			return rejectEvent
		}
		j.Stage, j.Reason, j.Index = "CHANGE", ErrCSVRowKey.Error(), -1
		j.discardFrontier()
	case noFit, unprovenTerm, stillRefused, severalFits:
		finalConflict := stage == "READY" && event == noFit && len(j.Repeated) == 2
		if !finalConflict && stage != "ASSESS" && (stage != "PIN" || event == severalFits) {
			return rejectEvent
		}
		j.Stage, j.Reason = "CHANGE", "NO_FIT_CANDIDATE"
		if event == noFit && len(j.Repeated) == 2 {
			j.Index, j.Reason = j.Repeated[1].Ordinal, ErrCSVPropertyRepeated.Error()
			j.discardFrontier()
			return saveTerms
		}
		if event == noFit && j.Frontier != nil {
			j.Frontier.Outcome = j.Reason
		}
		if j.Unverifiable != "" {
			j.Reason = CSVTermUnverifiable
		}
		if event == unprovenTerm {
			j.Reason, j.Index = "CSV_TERM_PROOF_REQUIRED", -1
		} else if event == stillRefused {
			j.Reason = "CSV_TERMS_REJECTED"
		} else if event == severalFits {
			j.Reason = CSVLinkedChoice
			if j.Frontier != nil {
				j.Stage = "CHOICE"
			}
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
		j.ExpiredID, j.ExpiredVersion, j.Expired = "", "", nil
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
		j.Retained = slices.Concat(j.Missing[:j.Added], j.Obsolete)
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
		j.Stage, j.Effect = "REVIEW", TableReviewEffect{}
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
			if j.ClassReview && len(j.Missing) == 1 && j.Missing[0].Approved && j.Remaining == 0 {
				j.PreviousApprovals = append(j.PreviousApprovals, j.Missing[0])
				j.Missing, j.Retained, j.ReviewIDs = nil, nil, nil
				j.ClassReview, j.Renew = false, true
				j.BatchID, j.RemainingBatchID = "", ""
				j.Submitted, j.Added, j.Index = 0, 0, 0
				j.Effect = TableReviewEffect{}
			}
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
	j.History, j.Recoveries, j.ServiceWait = old.History, old.Recoveries, old.ServiceWait
	j.Started, j.Attempts, j.Serial = old.Started, old.Attempts, old.Serial
	// Only a newly admitted explicit command reaches inherit.
	if old.Pin != nil {
		j.renewCatalog(old.catalogBudgets(*old.Pin), *old.Pin)
	} else {
		// An early clarification can precede the first PIN.
		j.LinkBudgets, j.PastCatalogs = maps.Clone(old.LinkBudgets), maps.Clone(old.PastCatalogs)
	}
	j.CatalogDepth = old.CatalogDepth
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
				if len(old.ReviewIDs) == 0 || old.ExpiredID != "" && slices.Contains(old.ReviewIDs, t.RevisionID) {
					j.Expired = append(j.Expired, t)
				}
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
