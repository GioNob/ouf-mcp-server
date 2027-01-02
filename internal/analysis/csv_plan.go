package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Chat supplies interpretations, not a basis, a publication or a verdict.
type CSVReading struct {
	ValueMaps []json.RawMessage `json:"valueMaps,omitempty"`
	Grain     string            `json:"grain"`
	Dataset   string            `json:"dataset,omitempty"` // Private copy for the legacy command digest only.
	Key       []string          `json:"key,omitempty"`
	// RowNumbers asks OUF to number the rows of a list without a code.
	RowNumbers bool                `json:"rowNumbers,omitempty"`
	Reason     string              `json:"reason"`
	Answer     string              `json:"answer,omitempty"`
	Groups     []CSVGroup          `json:"groups,omitempty"`
	Nodes      json.RawMessage     `json:"nodes,omitempty"`
	Fields     map[string]CSVField `json:"fields,omitempty"`
}
type CSVField struct {
	Target          json.RawMessage `json:"target,omitempty"`
	Reader          string          `json:"reader,omitempty"`
	Constructor     json.RawMessage `json:"constructor,omitempty"`
	Transformations []string        `json:"transformations,omitempty"`
	NativeList      json.RawMessage `json:"nativeList,omitempty"`
	Codelist        json.RawMessage `json:"codelist,omitempty"`
	Node            string          `json:"node,omitempty"`
	Reason          string          `json:"reason,omitempty"`
	DependsOn       []string        `json:"dependsOn,omitempty"`
}
type CSVCondition struct {
	Field string   `json:"field"`
	In    []string `json:"in"`
}
type CSVGroup struct {
	ID       string         `json:"id"`
	Action   string         `json:"action"`
	When     []CSVCondition `json:"when"`
	Key      []string       `json:"key,omitzero"` // Empty and not nil: OUF numbers the rows.
	Scope    string         `json:"scope,omitempty"`
	ClassIRI string         `json:"classIri,omitempty"`
	Reason   string         `json:"reason"`
}
type CSVFeedback struct {
	Reason     string `json:"reason,omitempty"`
	Note       string `json:"note,omitempty"`
	SearchHint string `json:"searchHint,omitempty"`
	Section    string `json:"section"`
	Target     string `json:"target"`
	Comment    string `json:"comment"`
}

const (
	CSVPrepared  = "PREPARED"
	CSVUncertain = "SENT_UNCERTAIN"
	// Delivery is persisted independently of the public verification phase.
	DeliveryPrepared    = "PREPARATA"
	DeliveryUncertain   = "INVIATA CON ESITO INCERTO"
	CSVReceived         = "RICEVUTA"
	DeliveryRefused     = "RIFIUTATA PRIMA DELL'EFFETTO"
	CSVRefused          = "REJECTED_BEFORE_EFFECT"
	CSVExecutionBlocked = "EXECUTION_BLOCKED"
)

// RevisionScope follows the source of Revision. A model can also carry Terms.
func (r CSVRevision) RevisionScope() string {
	if r.fromTableDraft {
		return "TABLE_DRAFT"
	}
	return "ROW_MODEL"
}

type CSVRevision struct {
	RenewedProofs            []csvProofRenewal              `json:",omitempty"`
	TargetReuse              *targetReuseProgress           `json:",omitempty"`
	MeaningTargets           *meaningTargets                `json:",omitempty"`
	TargetOrigin             *CSVRevision                   `json:",omitempty"`
	TargetWaitSince          time.Time                      `json:",omitzero"`
	TargetIncident           bool                           `json:",omitempty"`
	MeaningHint              string                         `json:",omitempty"`
	TargetDispatches         int                            `json:",omitempty"`
	TargetRequest            string                         `json:",omitempty"`
	TargetReplacementVersion int64                          `json:",omitempty"`
	TargetReplacement        string                         `json:",omitempty"`
	TargetHeld               bool                           `json:",omitempty"`
	TargetStop               string                         `json:",omitempty"`
	TargetFits               []csvCatalogFit                `json:",omitempty"`
	RefreshedBy              string                         `json:",omitempty"`
	Continuation             *orchestration.CSVContinuation `json:",omitempty"`
	RowOutcome               *orchestration.RowDecision     `json:",omitempty"`
	LoadOutcome              *orchestration.LoadDecision    `json:",omitempty"`
	FailedRules              []orchestration.FailedRule     `json:",omitempty"`
	VersionCounts            *CSVVersionCounts              `json:",omitempty"`
	DuplicateLink            string                         `json:"-"`
	MeaningOffers            *CSVMeaningOffers              `json:",omitempty"`
	MeaningOffersHash        string                         `json:",omitempty"`
	Meaning                  *csvMeaningHistory             `json:",omitempty"`
	MeaningReview            *CSVMeaningProgress            `json:",omitempty"`
	// One durable open incident for this revision, cleared on recovery.
	VocabularyIncident time.Time `json:",omitzero"`
	// Vocabularies that did not recognize the values of a column.
	VocabularyMisses []vocabularyMiss `json:",omitempty"`
	// Keep search expenditure through automatic revalidation of a prepared proposal.
	CatalogBudgets                map[string]csvCatalogBudget `json:",omitempty"`
	fromTableDraft                bool
	CodelistSummaries             []CodelistSummary       `json:",omitempty"`
	UnrecognizedColumns           []int                   `json:",omitempty"` // Every ordinal of the same refusal. The summary names one.
	TableReviewID                 string                  `json:"-"`
	TermHistory                   map[string]CSVTermBatch `json:",omitempty"`
	Recoveries                    []CSVTermRecovery       `json:",omitempty"`
	Terms                         *CSVTerms               `json:"-"`
	Reading                       *CSVReading             `json:",omitempty"`
	DraftRevision                 int64                   `json:",omitempty"`
	Repeated                      []CSVNodeKey            `json:",omitempty"`
	NodeChoices                   *CSVNodeChoices         `json:"-"`
	Access                        *csvAccessHistory       `json:",omitempty"`
	Delivery                      string
	Serial                        int64
	Dispatches                    int
	DispatchOpen, EarlierUnknown  bool
	Verified                      []string
	AssessmentRevision            int64 `json:",omitempty"`
	LastPublication               string
	Comparison                    string       `json:",omitempty"`
	ComparisonEnd                 time.Time    `json:",omitzero"`
	Releases                      int          `json:",omitempty"`
	Confirmed                     time.Time    `json:",omitzero"` // First read that showed the approval.
	StoppedAt                     string       `json:",omitempty"`
	StoppedReasons                []string     `json:",omitempty"`
	Correction                    *CSVRevision `json:",omitempty"`
	PublicationRef, CanonicalType string
	Outcome                       *CSVOutcome `json:",omitempty"` // Counts of the finished load. An older checkpoint has none.
	PreviousPin                   *CSVPin     `json:",omitempty"`
	ReplacementPin                *CSVPin     `json:"-"`
	// Only the practice link survives a restart. Challenge links require a fresh read.
	ReasonsURL string `json:",omitempty"`
	// The question of the owner about the keys, and the reasons already asked. See csv_key_return.go.
	KeyReturn   *orchestration.KeyReturn `json:",omitempty"`
	KeyAsked    []string                 `json:",omitempty"`
	KeyBinding  string                   `json:",omitempty"`
	ReaderDraft int64                    `json:",omitempty"` // Original selector when the same proposal is presented again.
	KeyAgain    bool                     `json:",omitempty"` // The person has already confirmed this key: the same proposal goes again.
	KeyOffer    *CSVKeyOffer             `json:"-"`
	// Approval challenges always require a fresh owner read.
	LiveChallenge, LiveConfiguration                  string        `json:"-"`
	ReviewURL                                         string        `json:"-"`
	ReviewRows                                        CSVReviewRows `json:"-"`
	ReviewEnd                                         time.Time     `json:"-"`
	ChallengeRenewable                                bool
	Started, Due                                      time.Time
	Attempts                                          int
	AdmissionWaits                                    int       `json:",omitempty"` // Included in Attempts for the proposal fence, excluded from the retry budget.
	WindowEnd                                         time.Time `json:",omitzero"`  // Equal to Due while our own window holds the work, see csv_settle.go.
	ConsecutiveFailures                               int       `json:",omitempty"`
	ServiceWait                                       bool      `json:",omitempty"` // Held up by a service: only the mandate ends the work.
	OwnerWait                                         bool      `json:",omitempty"` // The owner declares the wait, see csv_settle.go.
	Unexplained                                       int       `json:",omitempty"` // Refusals without a reason for this command, see csv_settle.go.
	Looks                                             int       `json:",omitempty"` // Waits since a dispatch without an answer, see csv_receipt.go.
	ResendAt                                          time.Time `json:",omitzero"`  // The same command is not sent again before.
	StaleProofs                                       int       `json:",omitempty"` // Outdated proofs in a row before this proposal, see csv_stale_proof.go.
	Revision, OwnerVersion                            int64
	State, CommandKey, Intent, BasisHash, RequestHash string
	Basis                                             json.RawMessage
	Feedback                                          []CSVFeedback
	ExecutionStop                                     string `json:",omitempty"` // Set only while the owner declares a stop, see csv_owner_stop.go.
	OwnerCause                                        string `json:",omitempty"` // What a held practice waits for, as a code.
	Recheck, Nodes, Reasons                           []string
	Receipt                                           string
}

// Serial fences progress updates within the same local proposal.
func (r CSVRevision) NewProposal() bool {
	return r.State == CSVPrepared && r.Serial == 0 && r.Delivery == DeliveryPrepared
}
func (r CSVRevision) NextRevision() int64 {
	if r.State == CSVRefused {
		return r.Revision
	}
	return r.Revision + 1
}

func (r CSVRevision) CanAdvance(next CSVRevision) bool {
	if r.Closed() || !r.validOffers() || !next.validOffers() {
		return false
	}
	if r.unsentMeanings() {
		if next.State == "CHANGES_REQUESTED" && r.RefreshedBy != "" && orchestration.ValidTargetStop(next.TargetStop) {
			return r.TargetOrigin != nil && Digest(r.stoppedTarget(next.TargetStop)) == Digest(next)
		}
		if len(next.RenewedProofs) == len(r.RenewedProofs)+1 && next.State == CSVPrepared {
			if err := r.replaceProof(next.RenewedProofs[len(r.RenewedProofs)]); err != nil || !unitHash.MatchString(next.RequestHash) || next.RequestHash == r.RequestHash {
				return false
			}
			// Delivery recomputes this digest with the locked practice binding.
			r.RequestHash = next.RequestHash
			r.Serial++
			return Digest(r) == Digest(next)
		}
	}
	if !slices.Equal(r.RenewedProofs, next.RenewedProofs) || r.MeaningOffersHash != next.MeaningOffersHash {
		return false
	}
	if r.State == "HELD" && next.State == CSVRefused {
		return r.heldProposal() && Digest(r.propertyRefusal()) == Digest(next)
	}
	if r.reopens() && Digest(r.reopened()) == Digest(next) {
		return true
	}
	// A confirmed resume restores the stopped state and nothing else.
	if key := r.RecoveryKey(); key != "" && len(next.Recoveries) == len(r.Recoveries)+1 {
		session := next.Recoveries[len(r.Recoveries)]
		return session.DecisionRef == key && session.PriorAttempts == r.chargedAttempts() && Digest(r.resumed(session)) == Digest(next)
	}
	if r.State == CSVRefused && next.State == r.State && next.Serial == r.Serial+1 && (r.KeyAgain || r.identicalQuestion() || r.waitingRows()) {
		if r.waitingRows() && next.Closed() && next.Continuation.For(r.Continuation.SourceID, r.Continuation.PracticeRef, r.Continuation.ProfileHash) && next.Continuation.Revision == r.Continuation.Revision && next.OwnerVersion >= r.OwnerVersion {
			r.Continuation, r.OwnerVersion, r.ReasonsURL = next.Continuation, next.OwnerVersion, ""
		}
		return r.returnProgress(next)
	}
	// A proven refusal consumes no owner revision. Rebinding its version
	// must leave the refused command and its entire checkpoint intact.
	if r.State == CSVRefused && next.State == r.State && r.Delivery == DeliveryRefused && r.Reading != nil && !r.DispatchOpen && next.OwnerVersion > r.OwnerVersion && next.Serial == r.Serial+1 {
		r.OwnerVersion, r.Serial = next.OwnerVersion, next.Serial
		return Digest(r) == Digest(next)
	}
	if r.RefreshedBy != next.RefreshedBy || Digest(r.TargetOrigin) != Digest(next.TargetOrigin) {
		return false
	}
	if r.MeaningTargets == nil && next.MeaningTargets != nil && (next.State != "CHANGES_REQUESTED" || len(next.Feedback) != 0 || next.Delivery != CSVReceived || next.Revision != next.MeaningTargets.OriginRevision || strings.TrimPrefix(next.BasisHash, "sha256:") != next.MeaningTargets.OriginBasisHash) {
		return false
	}
	reopened := r.MeaningTargets != nil && r.TargetStop != "" && r.TargetDispatches > 0 && next.State == "IN_REVIEW" && next.MeaningTargets == nil && next.OwnerVersion > r.OwnerVersion
	if r.MeaningTargets != nil {
		if r.TargetHeld || next.TargetDispatches < r.TargetDispatches || next.TargetDispatches > r.TargetDispatches+1 ||
			r.TargetStop != "" && next.TargetStop != r.TargetStop || next.TargetStop != "" && !orchestration.ValidTargetStop(next.TargetStop) ||
			next.TargetDispatches > r.TargetDispatches && (r.TargetStop == "" || r.TargetReplacement != "" || next.Due.IsZero() || reopened) ||
			r.TargetReplacement != "" && r.TargetReplacement != next.TargetReplacement ||
			next.TargetReplacement != "" && (!CanonicalUUID(next.TargetReplacement) || r.TargetDispatches == 0) {
			return false
		}
		if reopened {
			if next.TargetRequest != r.MeaningTargets.RequestID || next.TargetReplacementVersion != r.OwnerVersion+1 || next.TargetReplacement == "" ||
				next.Revision != r.Revision || next.TargetHeld || len(next.TargetFits) != 0 {
				return false
			}
		} else {
			// A terminal decision freezes the positive checks, even for
			// a worker that has since reloaded the current serial.
			n := len(r.TargetFits)
			if Digest(r.MeaningTargets) != Digest(next.MeaningTargets) ||
				len(next.TargetFits) < n || len(next.TargetFits) > len(r.MeaningTargets.Columns) ||
				next.TargetStop != "" && len(next.TargetFits) != n ||
				n > 0 && Digest(r.TargetFits) != Digest(next.TargetFits[:n]) {
				return false
			}
		}
	}
	progress := reopened || r.transition(next.State)
	if r.MeaningTargets != nil && r.State == "CHANGES_REQUESTED" && next.State == r.State && next.OwnerVersion == r.OwnerVersion {
		progress = r.reuseAdvanced(next) || next.TargetHeld || next.TargetStop != "" && (r.TargetStop == "" || next.TargetDispatches > r.TargetDispatches || next.TargetReplacement != r.TargetReplacement || next.Attempts > r.Attempts) || len(next.TargetFits) == len(r.TargetFits)+1 || next.Due.After(r.Due)
	}
	if r.State == "PASS" && next.State == "PASS" && next.OwnerVersion == r.OwnerVersion && next.Receipt == r.Receipt {
		progress = next.Comparing() && next.Due.After(r.Due) && next.Releases == r.Releases ||
			next.Comparison == "READY" && ((r.Comparing() || r.AwaitsPage()) && next.Releases == r.Releases || next.Releases == r.Releases+1)
	}
	if next.AdmissionWaits != r.AdmissionWaits {
		if r.Delivery == "" || next.AdmissionWaits != r.AdmissionWaits+1 || next.Attempts != r.Attempts+1 ||
			next.ConsecutiveFailures != r.ConsecutiveFailures || next.ServiceWait != r.ServiceWait ||
			next.EarlierUnknown != r.EarlierUnknown || next.Due.IsZero() && next.State != "HELD" {
			return false
		}
		// Only a closed window on an open reservation can return its unused
		// slot. Never release an earlier dispatch whose outcome is unknown.
		if next.Delivery != r.Delivery {
			if r.State != CSVUncertain || !r.DispatchOpen || r.EarlierUnknown || next.DispatchOpen ||
				next.Delivery != DeliveryPrepared || r.Dispatches < 1 || next.Dispatches != r.Dispatches-1 {
				return false
			}
		} else if next.Dispatches != r.Dispatches || next.DispatchOpen != r.DispatchOpen || next.State != r.State && next.State != "HELD" {
			return false
		}
	} else if r.Delivery != "" && (next.Dispatches < r.Dispatches || next.Dispatches > r.Dispatches+1) {
		return false
	}
	if r.Delivery != "" {
		if next.Serial != r.Serial+1 || !next.Started.Equal(r.Started) || next.Attempts < r.Attempts || next.Attempts > r.Attempts+1 || len(next.Verified) < len(r.Verified) || !slices.Equal(next.Verified[:len(r.Verified)], r.Verified) {
			return false
		}
		// The verification phase can advance only after an owner receipt.
		switch next.State {
		case CSVPrepared:
			if next.Delivery != DeliveryPrepared || r.State == CSVUncertain && (next.EarlierUnknown || next.Attempts != r.Attempts+1) {
				return false
			}
		case CSVUncertain:
			if next.Delivery != DeliveryUncertain {
				return false
			}
		case CSVRefused:
			if next.Delivery != DeliveryRefused {
				return false
			}
		case "HELD":
			unsent := r.DispatchOpen && !r.EarlierUnknown && !next.DispatchOpen && next.Delivery == DeliveryPrepared
			if next.Delivery != r.Delivery && !unsent {
				return false
			}
		default:
			if next.Delivery != CSVReceived || r.Delivery != DeliveryUncertain && r.Delivery != CSVReceived {
				return false
			}
		}
		if next.State == r.State && (r.State == CSVPrepared || r.State == CSVUncertain) {
			// A fenced lease renewal or an active ledger replay reopens the
			// same slot without consuming a second transport attempt.
			sameSlot := r.DispatchOpen && next.DispatchOpen && r.State == CSVUncertain && next.Dispatches == r.Dispatches && next.EarlierUnknown == r.EarlierUnknown && !next.Due.IsZero()
			progress = sameSlot || len(next.Verified) > len(r.Verified) || next.Dispatches == r.Dispatches+1
			// Also accept a clock-only checkpoint written before AdmissionWaits.
			progress = progress || r.State == CSVPrepared && next.Attempts == r.Attempts && next.Due.After(r.Due)
			progress = progress || r.looksAgain(next)
		}
	}
	if r.State == "VISIBLE" && next.State == r.State && (next.OwnerVersion > r.OwnerVersion || r.anomaliesResolved(next)) {
		progress = true
	}
	if r.State == "IN_REVIEW" && next.State == r.State {
		progress = next.OwnerVersion > r.OwnerVersion || next.OwnerVersion == r.OwnerVersion && (next.ChallengeRenewable && !r.ChallengeRenewable || r.termsWaitChanged(next))
	}
	if r.observing() {
		progress = progress || next.State == "HELD" || next.State == r.State && next.Attempts == r.Attempts+1
		// Same phase seen again: only the clock moves, without spending an attempt.
		progress = progress || next.State == r.State && next.State != "VISIBLE" && slices.Contains(csvPublicationStates, next.State) && next.Attempts == r.Attempts && next.Due.After(r.Due)
	}
	if next.CommandKey != r.CommandKey || next.Intent != r.Intent || next.RequestHash != r.RequestHash || next.OwnerVersion < r.OwnerVersion || r.PublicationRef != "" && (r.PublicationRef != next.PublicationRef || r.CanonicalType != next.CanonicalType) {
		return false
	}
	if next.Revision != r.Revision {
		if r.MeaningOffers != nil {
			return r.meaningAdvance(next)
		}
		return r.accessAdvance(next)
	}
	if r.MeaningOffers != nil {
		if !r.sameMeaning(next) {
			return false
		}
		if r.Receipt != "" && next.Receipt != r.Receipt {
			return false
		}
	}
	if !r.sameAccess(next) {
		return false
	}
	if r.State == "VERIFYING" && r.humanRevision() && next.State != "VERIFYING" && next.State != "HELD" && next.State != "STALE" {
		progress = next.OwnerVersion > r.OwnerVersion && next.attestedProgress()
	}
	if next.State == r.State && (r.State == "VERIFYING" || r.State == "PASS" && r.humanRevision()) && next.Due.After(r.Due) {
		progress = true
	}
	// A useful answer in the same phase only clears the failure ladder.
	if next.State == r.State && r.observing() && r.ConsecutiveFailures > 0 && next.ConsecutiveFailures == 0 && next.Attempts == r.Attempts {
		progress = true
	}
	return progress && next.BasisHash == r.BasisHash
}

// Sent tells whether the practice may hold a proposal of this analysis. An
// unconfirmed dispatch counts as sent. A proven refusal does not.
func (r CSVRevision) Sent() bool {
	return r.Revision > 1 || r.Delivery != DeliveryPrepared && r.Delivery != DeliveryRefused
}

// A refusal describes the rows. Only the owner can close a current practice.
func (r CSVRevision) AllRowsQuarantined() bool {
	return r.ExecutionStop == CSVAllRowsQuarantined ||
		(r.State == CSVRefused || r.State == "BLOCKED") && slices.Contains(r.Reasons, CSVAllRowsQuarantined)
}

// CSVEditable is shared by the draft, assessment and locked proposal paths.
func CSVEditable(state string) bool {
	return state == CSVRefused || state == "CHANGES_REQUESTED" || state == "BLOCKED" || state == "STALE"
}

func (r CSVRevision) Admit(key, intent string) error {
	if t := r.MeaningTargets; t != nil && (r.TargetHeld || key != t.RequestID || intent != Digest(t) || r.TargetStop != "" || len(r.TargetFits) != len(t.Columns)) {
		return ErrConflict
	}
	if key == r.CommandKey {
		if r.Intent != intent {
			return ErrKeyReuse
		}
		return nil
	}
	if r.Closed() || !CSVEditable(r.State) || slices.Contains(r.Reasons, CSVAllRowsQuarantined) {
		return ErrConflict
	}
	return nil
}

func (s csvSource) identity(groups []CSVGroup) (map[string]bool, error) {
	return s.groupKeys(groups, false)
}

func (s csvSource) groupKeys(groups []CSVGroup, local bool) (map[string]bool, error) {
	keys, ids := map[string]bool{}, map[string]bool{}
	numbered := numberedRows(groups)
	var marginal error
	if len(groups) == 1 && !local && s.rowKeyFault(groups, groups[0].Key) != 0 {
		marginal = ErrCSVRowKey
	}
	for _, g := range groups {
		if ids[g.ID] || strings.TrimSpace(g.Reason) == "" {
			return nil, ErrInvalid
		}
		ids[g.ID] = true
		for _, condition := range g.When {
			if s.Projection.Columns[condition.Field].Type == "" {
				return nil, ErrProfile
			}
		}
		if g.Action == "EXCLUDE" {
			continue
		}
		if len(g.Key) < 1 && !numbered || len(g.Key) > 3 || g.Scope != "LOT" {
			return nil, ErrInvalid
		}
		// A unique raw component can lose uniqueness after trim. Only
		// Semantic can decide minimality of a local tuple.
		seen := map[string]bool{}
		for _, k := range g.Key {
			_, ok := s.Projection.Columns[k]
			if !ok || seen[k] {
				return nil, ErrProfile
			}
			keys[k], seen[k] = true, true
		}
	}
	if len(keys) == 0 && !numbered {
		return nil, ErrProfile
	}
	// A non-nil key set has valid bindings. Let the caller diagnose missing
	// properties before reporting marginal counts on an unresolved key.
	return keys, marginal
}

type csvObject = map[string]any

const CSVKeyPropertyRequired = "CSV_KEY_PROPERTY_REQUIRED"

// Keep the diagnostic separate from profile drift. Only the column and
// executable corrections may leave the authorized snapshot.
type CSVKeyPropertyError struct {
	ReviewScope                  *CSVReviewScope `json:"-"`
	Cause                        error
	AlternativeFailures          []string
	Search                       CSVSearchSummary
	Combinable                   bool
	ClassSearch                  bool
	Column                       string
	Ordinal                      int
	Excluded, CanSearch          bool
	Repeated                     []CSVColumnRef
	ReviewID, Intent, OtherClass string
	OtherPlan                    *CSVReading
	OmitOther                    bool
	LocalPlan                    *CSVReading
	NodeColumns                  []CSVColumnRef
	NodePlan                     *CSVReading
	RowKey                       *CSVRowKey
	// Revision is that of the draft when the command itself has moved it.
	Revision int64
}

func (e *CSVKeyPropertyError) Unwrap() error { return e.Cause }
func (e *CSVKeyPropertyError) Error() string {
	if e.RowKey != nil && e.RowKey.Question != nil {
		return "CSV_PLAN_REQUIRED"
	}
	if e.Cause != nil {
		return SafeError(e.Cause)
	}
	return CSVKeyPropertyRequired
}

func (e *CSVKeyPropertyError) searchOptions(d TableDraft, items []TableReviewItem, prev *CSVRevision) *CSVReviewScope {
	if prev != nil {
		d.ReviewScope = prev.TableScope()
	}
	e.ReviewID = d.ReviewID
	e.OtherClass = d.CSVAlternativeClass()
	e.ClassSearch = d.CSVClassSearch()
	now := time.Now()
	for _, item := range items {
		remaining := item.Search.RemainingSearches(now)
		if !d.ReviewScope.allows(item.Ordinal) {
			remaining = 0
		}
		e.Search.Observe(d.Start.CSV, item.Ordinal, item.Name, item.Disposition, remaining)
	}
	return d.ReviewScope
}

func (e *CSVKeyPropertyError) localAlternative(d TableDraft, items []TableReviewItem, item TableReviewItem, reading CSVReading, prev *CSVRevision) {
	if d.Start.CSV.allowsLocal() && canChooseLocal(item) {
		local, changed := reading.withLocalKeys(d.Start.CSV, items)
		if !changed {
			e.Cause = ErrLocalKeyInvalid
		} else if _, err := buildCSV(d, items, local, prev, liveCSV(d.Start.CSV)); err != nil {
			e.Cause = err
			var same *csvRepeatedProperty
			if errors.As(err, &same) {
				e.Repeated = same.columns
			}
		} else {
			e.LocalPlan = &local
		}
	}
}

func (e *CSVKeyPropertyError) alternatives(d TableDraft, items []TableReviewItem, reading CSVReading, prev *CSVRevision) {
	if e.NodePlan != nil {
		return
	}
	*e = CSVKeyPropertyError{Column: e.Column, Ordinal: e.Ordinal, Excluded: e.Excluded}
	scope := e.searchOptions(d, items, prev)
	item := items[e.Ordinal]
	item.Search.SearchedIntents = item.Search.CSVHistory(item.Name)
	if p := d.RowClass.Pipeline; p != nil && p.Columns[e.Ordinal] != nil && p.Columns[e.Ordinal].KeyFor != "" {
		item.Search.SearchedIntents = append(item.Search.SearchedIntents, keyIntent)
	}
	e.localAlternative(d, items, item, reading, prev)
	if (e.Cause == nil || e.Excluded) && d.RowClass.ClassRef != "" && scope.allows(item.Ordinal) {
		e.CanSearch = item.Search.RemainingSearches(time.Now()) > 0
		for _, intent := range []string{keyIntent, "codice identificativo", "identifier"} {
			if item.Search.CanReformulate(intent, time.Now()) {
				e.Intent = intent
				break
			}
		}
	}
	if e.Excluded && e.Cause == nil {
		e.Cause = ErrCSVKeyExcluded
	}
	if len(reading.Key) != 1 {
		return
	}
	e.Combinable = d.Start.CSV.combinable(d.Start.CSV.snapshot(), items)
	e.otherKey(d, items, reading, prev, e.Ordinal)
}

// otherKey tries one locally unique published field in place of the refused
// key. Never infer joint uniqueness or rewrite conditional groups.
func (e *CSVKeyPropertyError) otherKey(d TableDraft, items []TableReviewItem, reading CSVReading, prev *CSVRevision, refused int) {
	if len(reading.Key) == 0 {
		return
	}
	src := d.Start.CSV.snapshot()
	for _, candidate := range items {

		disp, _ := d.Start.CSV.csvColumn(candidate.Disposition)
		if candidate.Ordinal == refused || !d.Start.CSV.role(candidate.Disposition, CSVField{}).hasProperty() || disp.Kind == "CODELIST" || !src.unique(candidate.Name) {
			continue
		}
		reading.Key = []string{candidate.Name}
		if _, err := buildCSV(d, items, reading, prev, liveCSV(d.Start.CSV)); err != nil {
			// A later unique column may work. Keep each distinct diagnosis
			// without copying a rejected plan into the response.
			if code := SafeError(err); !slices.Contains(e.AlternativeFailures, code) {
				e.AlternativeFailures = append(e.AlternativeFailures, code)
			}
			continue
		}
		e.OtherPlan = &reading
		break
	}
}

func csvTarget(node, role, iri string) csvObject {
	return csvObject{"node": node, "propertyIri": iri, "role": role, "direction": "FORWARD"}
}
func (b CSVBinding) csvLeaf(item TableReviewItem, f CSVField, key bool) (csvObject, error) {
	d, published := b.csvColumn(item.Disposition)
	if d.Kind != item.Disposition.Kind || d.Preferred != item.Disposition.Preferred {
		if f.Reader != "" && f.Reader != "IDENTITY" || len(f.NativeList)+len(f.Transformations)+len(f.Constructor) > 0 {
			return nil, ErrCSVVocabulary
		}
		if d.Kind == "OPEN" {
			if len(f.DependsOn) != 0 || f.Node != "" && f.Node != "record" {
				return nil, ErrCSVVocabulary
			}
			f.Reader = ""
		}
		f.Reason = d.Reason
	}
	return b.resolvedLeaf(item, d, published, f, key)
}

func (b CSVBinding) leafAccess(item TableReviewItem, deps []string) (csvObject, error) {
	policy, label := b.Pin.AccessPolicyRef, item.AccessLabel
	if label == "" {
		label = "RESTRICTED"
	}
	leaf := csvObject{"field": item.Name, "dependsOn": deps, "dataAccessLabel": label, "accessReason": "Classificazione del profilo o restrizione cautelativa.", "evidenceRefs": []string{"file"}}
	if policy != "" {
		if policy != csvAccessPolicy || label != "RESTRICTED" && label != "OPEN" && label != "ANONYMOUS" {
			return nil, ErrInvalid
		}
		leaf["dataAccessLabel"], leaf["accessReason"], leaf["policyRef"] = "RESTRICTED", csvRestrictedReason, policy
	}
	return leaf, nil
}

// resolvedLeaf receives the disposition already decided by csvLeaf, or the
// provisional one of a dry run that precedes adoption.
func (b CSVBinding) resolvedLeaf(item TableReviewItem, d TableDisposition, published bool, f CSVField, key bool) (csvObject, error) {
	policy := b.Pin.AccessPolicyRef
	if f.DependsOn == nil {
		f.DependsOn = []string{}
	}
	if f.Node == "" {
		f.Node = "record"
	}
	role := "PROPERTY"
	if f.Node == "dataset" {
		if d.Kind == "CODELIST" || len(f.NativeList) != 0 {
			return nil, ErrInvalid
		}
		role = "METADATA"
	}
	if key {
		role = "IDENTITY"
		if d.Publication == nil || d.Kind != "PUBLISHED" && d.Kind != "NATIVE_KEY" {
			return nil, &CSVKeyPropertyError{Column: item.Name, Ordinal: item.Ordinal, Excluded: d.Kind == "EXCLUDE"}
		}
		if f.Node != "record" {
			return nil, ErrInvalid
		}
	}
	reason := strings.TrimSpace(d.Reason)
	// Preserve the historical plan digest for untouched drafts without a policy.
	if reason == "" && d.Kind == "OPEN" && (policy != "" || item.Search.Reformulations > 0) {
		reason = CSVUnmatchedReason
	}
	if reason == "" {
		reason = d.ReasonCode
	}
	if d.Kind == "EXCLUDE" && strings.TrimSpace(d.Reason) == "" {
		return nil, ErrInvalid
	}
	if strings.TrimSpace(f.Reason) != "" && d.ReasonCode != CSVMeaningExcluded {
		reason = f.Reason
	}
	leaf, err := b.leafAccess(item, f.DependsOn)
	if err != nil {
		return nil, err
	}
	alternatives := []csvObject{}
	seen := map[string]bool{}
	for _, a := range d.Alternatives {
		if a.TermRef == "" || seen[a.TermRef] || d.Publication != nil && a.TermRef == d.Publication.SemanticID {
			continue
		}
		seen[a.TermRef] = true
		why := "Alternativa della discovery " + strings.Join(a.ReasonCodes, ", ")
		if d.Kind == "OPEN" && (policy != "" || item.Search.Reformulations > 0) {
			why = "La ricerca non ha confermato questa corrispondenza."
		}
		alternatives = append(alternatives, csvObject{"target": csvTarget(f.Node, role, a.TermRef), "fact": item.Name, "scope": "LOT", "unknown": "Compatibilità da verificare", "reason": why})
	}
	leaf["alternatives"] = alternatives
	if len(f.NativeList) != 0 && previewObject(f.NativeList)["kind"] == "LIST" {
		if key || f.Reader != "" && f.Reader != "IDENTITY" || len(f.Transformations)+len(f.Constructor)+len(f.Codelist) != 0 ||
			d.Kind != "PUBLISHED" && d.Kind != "OPEN" && d.Kind != "CANDIDATE" {
			return nil, ErrInvalid
		}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "IDENTITY"
		leaf["nativeList"], leaf["target"] = f.NativeList, csvTarget(f.Node, "CONCEPT", csvListIdentifier)
		leaf["alternatives"], leaf["reason"] = []csvObject{}, "Identificativo della lista locale."
		if f.Reason != "" {
			leaf["reason"] = f.Reason
		}
		return leaf, nil
	}
	switch d.Kind {
	case "CODELIST":
		c := d.Preferred
		if key || !published || len(f.Codelist) == 0 {
			return nil, ErrProfile
		}
		list := c.Codelist
		meta := previewObject(f.Codelist)
		ref := fmt.Sprintf("assessment-%d", item.Ordinal)
		if meta["assessmentRef"] != c.AssessRef || meta["evidenceRef"] != ref || meta["codelistRef"] != list.CodelistRef || meta["propertyIri"] != list.Property.SemanticID {
			return nil, ErrProfile
		}
		leaf["evidenceRefs"] = []string{"file", ref}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "VALUE_MAP_V2"
		leaf["target"] = csvTarget(f.Node, "CONCEPT", list.Property.SemanticID)
		leaf["codelist"], leaf["valueMapRef"] = f.Codelist, list.ValueMap.SemanticID+"@"+list.ValueMap.PublicationSetID
		if reason == "" {
			reason = "Vocabolario controllato verificato dalla discovery."
		}
	case "PUBLISHED", "NATIVE_KEY":
		if !published {
			return nil, ErrProfile
		}
		if reason == "" {
			// Only the internal shape preview can lack a selected meaning.
			reason = "Verifica preliminare della struttura."
		}
		leaf["action"], leaf["verdict"], leaf["reader"] = "INCLUDE", "FIT", "IDENTITY"
		if c := d.Preferred; b.Pin.TypedColumns != nil && c != nil && c.Verdict == "FIT" && (negotiateReaders() || c.Transform.typedCSV()) {
			if f.Reader != "" && f.Reader != c.Transform.ID || c.Transform.typedCSV() && (key || !negotiateReaders()) {
				return nil, ErrProfile
			}
			if c.Transform.typedCSV() {
				leaf["reader"] = c.Transform.ID
			} else if !c.textReceipt() {
				return nil, ErrProfile
			}
		} else if f.Reader != "" {
			leaf["reader"] = f.Reader
		}
		if len(f.NativeList) > 0 {
			if key {
				return nil, ErrInvalid
			}
			role = "CONCEPT"
			leaf["nativeList"] = f.NativeList
		}
		if len(f.Constructor) > 0 {
			leaf["constructor"] = f.Constructor
		}
		if len(f.Transformations) > 0 {
			leaf["transformations"] = f.Transformations
		}
		leaf["target"] = csvTarget(f.Node, role, d.Publication.SemanticID)
		if d.Preferred != nil {
			leaf["evidenceRefs"] = []string{"file", fmt.Sprintf("assessment-%d", item.Ordinal)}
		}
	case "EXCLUDE", "OPEN", "CANDIDATE", "PROPOSE":
		if key || len(f.DependsOn) > 0 || f.Node != "record" || f.Reader != "" || len(f.Constructor)+len(f.Transformations)+len(f.Codelist)+len(f.NativeList) > 0 {
			return nil, ErrProfile
		}
		if reason == "" {
			reason = "Nessuna destinazione pubblicata verificata."
		}
		leaf["action"], leaf["verdict"] = "EXCLUDE", "ABSTAIN"
	default:
		return nil, ErrTableMappingUnsupported
	}
	leaf["reason"] = reason
	return leaf, nil
}

// OriginalProperty recovers the publication of this exact assessed option,
// even if a later candidate was examined before the preferred one was chosen.
func (b CSVBinding) OriginalProperty(c TableCandidate, sources []TableWorkOption) *PublishedMatch {
	for _, s := range sources {
		if p := s.Publication; p != nil && b.accepts(*p) && p.SemanticID == s.TermRef && s.TermRef == c.TermRef && c.Origin.TermRef == p.RevisionID {
			return p
		}
	}
	if c.Origin.RequestID != "" && c.Origin.CandidateID != "" {
		p, _ := b.livePublication(c.Published, c.TermRef)
		return p
	}
	return nil
}

// csvColumn resolves only the evidence available before a reading is supplied.
// Key suitability and the reading's own value maps still need BuildCSV.
func (b CSVBinding) csvColumn(d TableDisposition) (TableDisposition, bool) {
	d = b.originalValue(d)
	switch d.Kind {
	case "PUBLISHED", "NATIVE_KEY":
		p, c := d.Publication, d.Preferred
		return d, p != nil && b.accepts(*p) && (c == nil || c.Verdict == "FIT" && c.TermRef == p.SemanticID && (c.Origin.TermRef == p.RevisionID || c.matchesCSVPublication(p)))
	case "CODELIST":
		c := d.Preferred
		return d, c != nil && c.Codelist != nil && c.Codelist.Executable() && b.accepts(*c.Codelist.Property)
	}
	return d, false
}

// An unclassified vocabulary is not evidence for a concept or a value map.
// Keep only the published property and pass it through the ordinary final
// publication check. Work on a copy so the discovery checkpoint is intact.
func (b CSVBinding) originalValue(d TableDisposition) TableDisposition {
	if len(b.Pin.Classifications) > 0 || d.Kind == "EXCLUDE" || d.Kind != "CODELIST" && (d.Preferred == nil || d.Preferred.Codelist == nil) {
		return d
	}
	if d.Publication == nil && d.Preferred != nil && d.Preferred.Codelist != nil {
		p := d.Preferred.Codelist.Property
		if p != nil && b.accepts(*p) && (d.Preferred.TermRef == "" || d.Preferred.TermRef == p.SemanticID) {
			d.Publication = p
		}
	}
	d.Preferred = nil
	if d.Publication == nil {
		d.Kind = "OPEN"
		d.Reason = "Destinazione da chiarire, vocabolario non ancora verificato. Il valore resta nel file originale."
		return d
	}
	d.Kind = "PUBLISHED"
	d.Reason = "Valore originale, vocabolario non ancora verificato."
	return d
}

// BuildCSV uses the complete private checkpoint in ordinal order, never a
// truncated chat page or the historical flat mapping.
func BuildCSV(d TableDraft, items []TableReviewItem, r CSVReading, previous *CSVRevision) (CSVRevision, error) {
	return buildCSV(d, items, r, previous, false)
}

func buildCSV(d TableDraft, items []TableReviewItem, r CSVReading, previous *CSVRevision, preview bool) (CSVRevision, error) {
	var out CSVRevision
	b := d.Start.CSV
	if b == nil || d.Phase != "DRAFT" || d.Reason != "" || d.AdoptionPending || !d.Start.CurrentCatalog(d.CatalogHash) || d.Start.ID != d.AnalysisID || strings.TrimSpace(r.Grain) == "" || strings.TrimSpace(r.Reason) == "" {
		return out, ErrConflict
	}
	var meanings meaningPlan
	if b.ReviewMeanings() && !preview {
		var err error
		meanings, err = d.prepareMeanings(items, r, previous, false)
		if err != nil {
			return out, err
		}
		items, r = meanings.items, meanings.reading
		out.MeaningOffers = meanings.offers
		out.MeaningHint = d.meaningHint(out.MeaningOffers, items)
		out.VocabularyMisses = meanings.misses
		out.MeaningOffersHash, err = meaningHash(out.MeaningOffers)
		if err != nil {
			return CSVRevision{}, err
		}
		out.MeaningReview = &CSVMeaningProgress{Total: len(items)}
	}
	if d.RowClass.Pipeline.planPending(items) || pendingMeaning(items) {
		return out, ErrConflict
	}
	if err := r.numbersFault(); err != nil {
		return out, err
	}
	local := r.hasLocalChoice()
	if local && (!b.allowsLocal() || d.Start.FileContracts != rowV2Contracts()) {
		if !manifest.CSVLocalKeyEnabled() {
			return out, ErrInvalid
		}
		return out, ErrLocalKeyInvalid
	}
	if len(b.Pin.Classifications) == 0 {
		if len(r.ValueMaps) != 0 {
			return out, ErrCSVVocabulary
		}
		for _, f := range r.Fields {
			if !f.proposed() && (len(f.Codelist) > 0 || f.Reader == "VALUE_MAP_V2") {
				return out, ErrCSVVocabulary
			}
		}
	}
	raw, err := json.Marshal(r)
	if local {
		if err != nil || !ValidEvidenceJSON(raw) || ValidateCSVPlanInput(previewObject(raw)) != nil {
			return out, ErrLocalKeyInvalid
		}
	} else {
		readingSchema := manifest.ReadingSchema
		if r.RowNumbers {
			readingSchema = manifest.NumberedReadingSchema
		}
		schemaInput, e := readingSchema(false)
		if err != nil || e != nil || !ValidEvidenceJSON(raw) || schemaInput.Validate(previewObject(raw)) != nil {
			return out, ErrInvalid
		}
	}
	src := b.snapshot()
	if len(items) != len(src.Projection.Header) {
		return out, ErrProfile
	}
	groups := r.Groups
	if len(groups) == 0 {
		g := CSVGroup{ID: "all", Action: "INCLUDE", Key: r.Key, Scope: "LOT", ClassIRI: d.RowClass.ClassRef, Reason: r.Reason}
		g.When = []CSVCondition{}
		groups = []CSVGroup{g}
	} else if len(r.Key) != 0 {
		return out, ErrInvalid
	}
	if r.RowNumbers {
		groups = withoutKeys(groups)
	}
	// A missing property is actionable even when local keys are disabled.
	// Verify the complete snapshot before reporting a column to the caller.
	for n, item := range items {
		if item.Ordinal != n || src.Projection.Header[n] != item.Name {
			return out, ErrProfile
		}
		if p := item.Disposition.Publication; p != nil && r.Fields[item.Name].Target == nil && !b.accepts(*p) {
			return out, ErrProfile
		}
	}
	keys, keyErr := src.groupKeys(groups, local)
	if keyErr != nil && (keys == nil || local) {
		if local {
			return out, ErrLocalKeyUsage
		}
		return out, keyErr
	}
	for name := range r.Fields {
		if src.Projection.Columns[name].Type == "" {
			if local {
				return out, ErrLocalKeyUsage
			}
			return out, ErrProfile
		}
	}
	if r.Nodes == nil {
		r.Nodes = json.RawMessage("[]")
	}
	if r.ValueMaps == nil {
		r.ValueMaps = []json.RawMessage{}
	}
	maps := map[string]string{}
	for _, v := range r.ValueMaps {
		var pin struct{ ValueMapRef, RevisionID string }
		if json.Unmarshal(v, &pin) != nil || maps[pin.ValueMapRef] != "" {
			return out, ErrProfile
		}
		maps[pin.ValueMapRef] = pin.RevisionID
	}
	if preview {
		items = d.provisional(r, items)
	}
	usedMaps := map[string]bool{}
	leaves := make([]csvObject, len(items))
	detail := b.Pin.FileHash
	proofs, err := b.readers(src)
	if err != nil {
		return out, err
	}
	if b.Pin.public() {
		detail = ""
	} else if b.Pin.TypedColumns != nil {
		detail = proofs.FileHash
	} else if b.Pin.reduced() {
		if local {
			return out, ErrLocalKeyInvalid
		}
		detail = b.Pin.ProfileHash
	}
	evidence := []csvObject{{"id": "file", "kind": "OBSERVED", "ref": b.Pin.Unit.UnitRef, "detail": detail}}
	if b.Pin.TypedColumns != nil {
		evidence = append(evidence, csvObject{"id": readerMarker, "kind": "DECLARED", "ref": b.Pin.readerContract(), "detail": b.Pin.TypedColumns.ProofHash})
	}
	if b.Pin.public() {
		for _, e := range evidence {
			delete(e, "detail")
		}
	}
	receipts := map[string]bool{}
	for n, item := range items {
		leaf, extra, err := d.planLeaf(r, item, keys[item.Name], preview, proofs, receipts)
		if err != nil {
			return out, err
		}
		if option, ok := meanings.selected[n]; ok {
			// A field correction reuses the previously offered proof byte for byte.
			// Current proof and publication checks above still apply to this path.
			leaf = previewObject(option.Leaf)
			extra = nil
			for _, raw := range option.Evidence {
				e := previewObject(raw)
				if e["id"] != readerMarker {
					extra = append(extra, e)
				}
			}
		}
		evidence = append(evidence, extra...)
		if ref, ok := leaf["valueMapRef"].(string); ok {
			if item.Disposition.Kind != "CODELIST" || maps[ref] != item.Disposition.Preferred.Codelist.ValueMap.RevisionID {
				return out, ErrProfile
			}
			usedMaps[ref] = true
		}
		leaves[n] = leaf
	}
	if keyErr != nil {
		return out, keyErr
	}
	if len(usedMaps) != len(maps) {
		return out, ErrProfile
	}
	if err = repeatedProperty(items, leaves, src); err != nil {
		return out, err
	}
	if r.RowNumbers && !describesRow(leaves) {
		return out, ErrRecordPropertyRequired
	}
	r.Nodes, err = r.nodeEvidence(leaves, evidence)
	if err != nil {
		return out, err
	}
	plan := csvObject{"grain": r.Grain, "roots": map[string]string{"record": d.RowClass.ClassRef, "dataset": csvDataset}, "groups": groups, "nodes": r.Nodes, "leaves": leaves, "valueMaps": r.ValueMaps}
	out.Revision = 1
	out.OwnerVersion = b.PracticeVersion
	if previous != nil && previous.State == CSVRefused {
		out.Revision, out.OwnerVersion = previous.Revision, previous.OwnerVersion
		previous = previous.Correction
		// The refused proposal retains the original THS request for audit.
		// It is actionable only at that exact owner revision and lock version.
		if liveCSV(b) && previous != nil && (previous.Revision+1 != out.Revision || previous.OwnerVersion != out.OwnerVersion) {
			previous = nil
		}
	}
	if previous != nil && previous.MeaningTargets != nil {
		if !previous.targetsReady(d) {
			return CSVRevision{}, ErrConflict
		}
		out.Revision, out.OwnerVersion = previous.NextRevision(), previous.OwnerVersion
		out.RefreshedBy = previous.MeaningTargets.RequestID
		previous = nil
	}
	if previous != nil && previous.State == "CHANGES_REQUESTED" {
		out.Correction = previous
	}
	if previous != nil && (previous.State == "BLOCKED" || previous.State == "STALE") {
		out.Revision, out.OwnerVersion = previous.Revision+1, previous.OwnerVersion
	} else if previous != nil {
		if b.ReviewMeanings() && strings.TrimSpace(r.Answer) == "" {
			r.Answer = csvReviewAnswer
		}
		if err = out.rectify(*previous, plan, src.Projection.Header, r.Answer); err != nil {
			return CSVRevision{}, err
		}
	}
	body, err := json.Marshal(csvObject{"contract": rowV2, "tenant": b.Pin.Tenant, "analysisId": b.ModelID, "revision": out.Revision, "source": b.Source, "catalog": b.Pin.Catalog, "evidence": evidence, "plan": plan})
	resolve := contracts.RowBasisSchema
	if local {
		resolve = contracts.LocalBasisSchema
	}
	if b.Pin.reduced() && !b.Pin.public() {
		resolve = contracts.HistoricalChatBasis
		if local {
			resolve = contracts.HistoricalChatLocalBasis
		}
	} else if b.Pin.public() {
		resolve = contracts.ChatBasisSchema
		if local {
			resolve = contracts.ChatLocalBasisSchema
		}
	}
	schema, e := resolve()
	var obj csvObject
	if e != nil || err != nil || !ValidEvidenceJSON(body) || json.Unmarshal(body, &obj) != nil || schema.Validate(structuralBasis(obj)) != nil {
		if local {
			return CSVRevision{}, ErrLocalKeyInvalid
		}
		return CSVRevision{}, ErrInvalid
	}
	var m RowModel
	if json.Unmarshal(body, &m) != nil || m.validateProjection() != nil {
		return CSVRevision{}, ErrProfile
	}
	if local && validateProposalAccess(obj["plan"].(csvObject)) != nil {
		return out, ErrLocalKeyInvalid
	}
	if err = m.validateV2(previewObject(body)); err != nil {
		return CSVRevision{}, err
	}
	// Both INCLUDE and EXCLUDE groups read their conditions from the
	// included projection. A column in the source header is not enough.
	for _, group := range groups {
		for _, when := range group.When {
			if m.LeafByField[when.Field]["action"] != "INCLUDE" {
				return CSVRevision{}, ErrProfile
			}
		}
	}
	if err = validateCSVGraph(m); err != nil {
		return CSVRevision{}, err
	}
	if !preview && liveCSV(b) && d.Terms != nil {
		ids, _, err := csvPlanTerms(m, groups)
		if err != nil {
			return CSVRevision{}, ErrProfile
		}
		if !slices.Equal(ids, d.Terms.Required) {
			return CSVRevision{}, &planMoved{items: items, reading: r}
		}
	}
	// SaveCSV increments the draft revision atomically with the new proposal.
	out.DraftRevision = d.Revision + 1
	out.Basis = body
	if preview {
		return CSVRevision{}, nil
	}
	out.BasisHash, err = rowHash(previewObject(body))
	return out, err
}

func validateCSVGraph(m RowModel) error {
	fields := map[string]RowLeaf{}
	for _, l := range m.Plan.Leaves {
		fields[l.Field] = l
	}
	state := map[string]int{}
	var visit func(string) bool
	visit = func(f string) bool {
		if state[f] != 0 {
			return state[f] == 2
		}
		l := fields[f]
		if l.Action != "INCLUDE" {
			return false
		}
		state[f] = 1
		node, _ := l.Target["node"].(string)
		if m.Plan.Roots[node] == "" && len(m.Paths[node]) == 0 {
			return false
		}
		for _, k := range l.DependsOn {
			if !visit(k) {
				return false
			}
		}
		state[f] = 2
		return true
	}
	readers := m.csvReaders()
	for _, n := range m.Plan.Nodes {
		for _, step := range n.Path {
			keys, ok := step["key"].([]any)
			if !ok {
				return ErrProfile
			}
			for _, k := range keys {
				field, ok := k.(string)
				_, typed := findReader(readers, fields[field].Reader)
				if !ok || fields[field].Action != "INCLUDE" || manifest.CodelistEnabled() && typed {
					return ErrProfile
				}
			}
		}
	}
	for _, l := range m.Plan.Leaves {
		if l.Action == "INCLUDE" && !visit(l.Field) {
			return ErrProfile
		}
	}
	return nil
}

// The person answers in the card. A plan written again without an answer is
// still a complete correction.
const csvReviewAnswer = "Ho riesaminato le colonne indicate."

func (r *CSVRevision) rectify(prev CSVRevision, plan csvObject, header []string, answer string) error {
	if prev.State != "CHANGES_REQUESTED" || strings.TrimSpace(answer) == "" || len(prev.Feedback) == 0 {
		return ErrConflict
	}
	old, ok := previewObject(prev.Basis)["plan"].(csvObject)
	if !ok {
		return ErrProfile
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	fresh := previewObject(raw)
	fields, questions, err := r.impact(prev, old, fresh, header)
	if err != nil {
		return err
	}
	before, err := impactView(old, header)
	if err != nil {
		return err
	}
	after, err := impactView(fresh, header)
	if err != nil {
		return err
	}
	collisions := [][]string{}
	seen := map[string][]int{}
	for n, leaf := range after.Leaves {
		if leaf.Target == nil || leaf.Target["role"] == "LOCAL_KEY" {
			continue
		}
		key := Digest(leaf.Target)
		for _, j := range seen[key] {
			peer := before.Leaves[j].Target
			if peer == nil || Digest(peer) != Digest(before.Leaves[n].Target) {
				if len(collisions) >= 4096 {
					return ErrInvalid
				}
				collisions = append(collisions, []string{header[j], header[n]})
			}
		}
		seen[key] = append(seen[key], n)
	}
	r.Revision, r.OwnerVersion = prev.Revision+1, prev.OwnerVersion
	plan["change"] = csvObject{"event": "CHANGES_REQUESTED", "channel": "THS", "previousRevision": prev.Revision, "previousBasisHash": prev.BasisHash, "kind": "ERROR", "source": "THS", "question": strings.Join(questions, " "), "answer": answer, "fields": fields, "recheck": r.Recheck, "newCollisions": collisions}
	return nil
}

type impactPlan struct {
	Leaves []struct {
		Field     string
		Target    csvObject
		DependsOn []string
	}
	Groups []struct{ Key []string }
	Nodes  []struct {
		ID   string
		Path []struct{ Key []string }
	}
}

func impactView(p csvObject, header []string) (impactPlan, error) {
	var view impactPlan
	raw, err := json.Marshal(p)
	if err != nil || json.Unmarshal(raw, &view) != nil || len(view.Leaves) != len(header) || view.Groups == nil || view.Nodes == nil {
		return view, ErrProfile
	}
	for n, l := range view.Leaves {
		if l.Field != header[n] || l.DependsOn == nil {
			return view, ErrProfile
		}
	}
	for _, node := range view.Nodes {
		if node.ID == "" || len(node.Path) == 0 {
			return view, ErrProfile
		}
		for _, step := range node.Path {
			if step.Key == nil {
				return view, ErrProfile
			}
		}
	}
	return view, nil
}

// Compute the impact both when the operator's notes arrive and after edits.
func (r *CSVRevision) impact(prev CSVRevision, old, fresh csvObject, header []string) ([]string, []string, error) {
	r.Recheck, r.Nodes = nil, nil
	all := false
	for _, k := range []string{"grain", "roots", "groups", "nodes", "valueMaps"} {
		if Digest(old[k]) != Digest(fresh[k]) {
			all = true
		}
	}
	affected := map[string]bool{}
	var questions []string
	for _, f := range prev.Feedback {
		if f.Section != "FIELD" {
			all = true
		} else if !slices.Contains(header, f.Target) {
			return nil, nil, ErrProfile
		} else {
			affected[f.Target] = true
		}
		questions = append(questions, f.Comment)
	}
	fields := []string{}
	for _, f := range header {
		if all || affected[f] {
			fields = append(fields, f)
		}
	}
	before, err := impactView(old, header)
	if err != nil {
		return nil, nil, err
	}
	after, err := impactView(fresh, header)
	if err != nil {
		return nil, nil, err
	}
	oldLeaves, _ := old["leaves"].([]any)
	newLeaves, _ := fresh["leaves"].([]any)
	if len(oldLeaves) != len(header) || len(newLeaves) != len(header) {
		return nil, nil, ErrProfile
	}
	for n, v := range newLeaves {
		if Digest(v) != Digest(oldLeaves[n]) {
			affected[header[n]] = true
		}
	}
	// Close both directions across both versions, then check every key.
	graph := map[string][]string{}
	keys := []string{}
	for _, p := range []impactPlan{before, after} {
		for _, group := range p.Groups {
			keys = append(keys, group.Key...)
		}
		for _, node := range p.Nodes {
			for _, step := range node.Path {
				keys = append(keys, step.Key...)
			}
		}
		for _, leaf := range p.Leaves {
			for _, dep := range leaf.DependsOn {
				graph[dep] = append(graph[dep], leaf.Field)
				graph[leaf.Field] = append(graph[leaf.Field], dep)
			}
		}
	}
	var queue []string
	for k := range affected {
		queue = append(queue, k)
	}
	for len(queue) > 0 {
		f := queue[0]
		queue = queue[1:]
		for _, k := range graph[f] {
			if !affected[k] {
				affected[k] = true
				queue = append(queue, k)
			}
		}
	}
	for _, k := range keys {
		if affected[k] {
			all = true
		}
	}
	for _, f := range header {
		if all || affected[f] {
			r.Recheck = append(r.Recheck, f)
		}
	}
	if all {
		for _, p := range []impactPlan{before, after} {
			for _, node := range p.Nodes {
				if !slices.Contains(r.Nodes, node.ID) {
					r.Nodes = append(r.Nodes, node.ID)
				}
			}
		}
	}
	return fields, questions, nil
}
