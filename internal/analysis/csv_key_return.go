package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Onboarding checks the key. If it finds a better column or a linked
// object lacks its code, it sends the proposal back and
// records nothing. The person answers each question, and only the answers send
// a proposal again.
//
//	SENT_UNCERTAIN -422 with questions------> REFUSED, KeyReturn set
//	SENT_UNCERTAIN -422, key confirmed before> REFUSED, KeyAgain set
//	REFUSED, KeyAgain -the next reading-----> same proposal, new command key
//	REFUSED -a plan that leaves one open----> REFUSED, the questions again
//	REFUSED -the person confirms------------> same proposal, new command key
//	REFUSED -the person changes something---> corrected proposal
//	SENT_UNCERTAIN -the same questions again> REFUSED, an ordinary correction
//
// Identical rows are the only question of the protected page. It answers for
// the plan it shows; a plan with other keys or groups leaves it.
//
// The confirmation has one command key, derived from the refused command and
// the draft. A chat or a process that starts again finds the same key, so a
// second confirmation replays the first. KeyAsked follows the practice: a
// question that comes back is an ordinary refusal, and never a cycle.

// keyReturned keeps the question of a refused proposal, when it is one. The
// person who has already confirmed the key is not asked again.
func (r *CSVRevision) keyReturned(code string, body []byte, confirmed []string, b *CSVBinding) {
	// The owner classifies a copy question as all rows held too. Even if
	// its page cannot be used, a copy refusal permits a corrected proposal.
	if r.State == CSVRefused && code == orchestration.IdenticalRows {
		r.Reasons = []string{code}
	}
	if r.State != CSVRefused || !ValidEvidenceJSON(body) {
		return
	}
	var card struct {
		Code      string
		ReviewURL string
		KeyReturn *orchestration.KeyReturn
	}
	if json.Unmarshal(body, &card) != nil || card.Code != code {
		return
	}
	if b.Pin.public() {
		if r.waitingRows() && CSVReasonsLink(b.Pin.PracticeRef, card.ReviewURL) && r.publicOutcomes(body, b.Pin.ColumnCount) && (r.RowOutcome == nil || r.RowOutcome.Status == "ALL") {
			r.KeyReturn = &orchestration.KeyReturn{Page: true}
			r.KeyBinding = r.returnBinding()
			return
		}
		if !r.publicOutcomes(body, b.Pin.ColumnCount) || r.RowOutcome == nil || r.Reading == nil || r.RowOutcome.HasMoreQuestions {
			return
		}
		names := b.snapshot().Projection.Header
		if len(names) != b.Pin.ColumnCount {
			return
		}
		k := &orchestration.KeyReturn{}
		for _, q := range r.RowOutcome.Questions {
			var key []string
			for _, n := range q.Ordinals {
				key = append(key, names[n])
			}
			switch q.Code {
			case "KEY_UNIQUENESS_OR_MINIMALITY":
				k.Keys = append(k.Keys, orchestration.KeyCount{Key: strings.Join(key, "» e «"), Better: names[*q.AlternativeOrdinal]})
			case "KEY_INCOMPLETE":
				k.Links = append(k.Links, orchestration.LinkCount{Key: key})
			default:
				return
			}
		}
		card.KeyReturn = k
	}
	if r.Reading == nil || card.KeyReturn == nil {
		return
	}
	k := card.KeyReturn
	source := b.snapshot()
	names := source.Projection.Header
	valid := func(name string) bool { return UsableColumnName(name) && slices.Contains(names, name) }
	if k.Rows != 0 && k.Rows != source.Observed.RowCount {
		return
	}
	for _, c := range k.Keys {
		group := r.Reading.groupOf(c.Key)
		if group < 0 || !valid(c.Better) || !b.Pin.public() && (c.Rows != source.Observed.RowCount || c.Entered < 0 || c.Entered >= c.BetterRows || c.BetterRows > c.Rows) {
			return
		}
		key := r.Reading.keys()[group]
		if !slices.Equal(key, strings.Split(c.Key, "» e «")) {
			return
		}
		for _, name := range key {
			if !valid(name) {
				return
			}
		}
	}
	for _, q := range k.Links {
		if slices.ContainsFunc(q.Key, func(name string) bool { return !valid(name) }) || len(requiredElements(linkedNodes(r.Reading.Nodes))) == 0 {
			return
		}
	}
	if k.Identical > 0 || code == orchestration.IdenticalRows {
		for _, copy := range k.Copies {
			if r.Reading.groupOf(strings.Join(copy.Key, "» e «")) < 0 {
				return
			}
		}
		// A repeated rejection of the confirmed plan, or an unusable page,
		// needs a corrected draft. Neither can be answered by polling again.
		if len(k.Copies) == 0 || len(k.Keys) > 0 || len(k.Links) > 0 || !CSVReasonsLink(b.Pin.PracticeRef, card.ReviewURL) || slices.Contains(r.KeyAsked, r.copyAnswer(k)) {
			return
		}
		k.Page = true
		r.KeyReturn = k
		r.rememberReasons(b.Pin.PracticeRef, card.ReviewURL)
		r.Reasons = []string{orchestration.IdenticalRows}
		r.KeyBinding = r.returnBinding()
		return
	}
	// The owner can ask about several things under the code of the first. It
	// has no page for them: the person answers in chat.
	r.newQuestions(k)
	if len(k.Keys) == 0 && len(k.Links) == 0 {
		return
	}
	k.Page = false
	r.KeyReturn = k
	if !b.Pin.public() && len(k.Keys) == 1 && len(confirmed) > 0 && slices.Equal(r.Reading.wholeKey(), confirmed) {
		if len(k.Links) == 0 {
			// With no row at all the practice would close: the person sees it first.
			r.KeyAgain = k.Keys[0].Entered > 0
		} else {
			k.Keys = nil // Only the linked objects are still to ask.
		}
	}
	r.KeyBinding = r.returnBinding()
}

// sameAgain is the refused proposal with the command key of its confirmation.
func (r CSVRevision) sameAgain(analysis string, draft int64) CSVCommand {
	return CSVCommand{Action: "PROPOSE", AnalysisID: analysis, CommandKey: r.KeyAnswer(analysis, draft), ExpectedRevision: draft, Reading: *r.Reading}
}

// asksToRepeat reports a refusal whose answer can be the same proposal.
func (r CSVRevision) asksToRepeat() bool {
	return r.KeyReturn != nil && !r.identicalQuestion() || r.State == CSVRefused && slices.Equal(r.Reasons, []string{CSVUnexplained})
}

// keys lists the keys of the groups that enter, in the order of the plan.
func (r CSVReading) keys() [][]string {
	if len(r.Groups) == 0 {
		return [][]string{r.Key}
	}
	out := make([][]string, len(r.Groups))
	for n, g := range r.Groups {
		if g.Action != "EXCLUDE" {
			out[n] = g.Key
		}
	}
	return out
}

// groupOf finds the group whose key Onboarding has named.
func (r CSVReading) groupOf(named string) int {
	return slices.IndexFunc(r.keys(), func(key []string) bool { return len(key) > 0 && strings.Join(key, "» e «") == named })
}

// KeyAnswer is the command of the person who confirms the keys as they are.
func (r CSVRevision) KeyAnswer(analysis string, draft int64) string {
	return csvAnswerKey([]any{"CSV_KEY_RETURN", analysis, r.CommandKey, draft})
}

func linkedNodes(raw json.RawMessage) []csvObject {
	var nodes []csvObject
	_ = json.Unmarshal(raw, &nodes)
	return nodes
}

// CSVKeyOffer holds the plans that answer the question, on the current draft.
// A plan that cannot be built is absent, and the agent has to write it.
type CSVKeyOffer struct {
	Revision int64
	Other    *CSVReading // With the columns that let more rows in.
	Optional *CSVReading // With the linked objects of the questions as optional.
	Both     *CSVReading `json:",omitempty"`
	// After a page of questions: where the next one starts, the plan with the
	// answers so far, and the questions that it has already answered.
	From     int         `json:",omitempty"`
	Plan     *CSVReading `json:",omitempty"`
	Answered []bool      `json:",omitempty"`
}

func (r CSVRevision) keyOffer(d TableDraft, items []TableReviewItem) *CSVKeyOffer {
	k := r.KeyReturn
	if !r.asksToRepeat() || r.State != CSVRefused || r.Reading == nil || d.Phase != "DRAFT" || d.AdoptionPending {
		return nil
	}
	out := &CSVKeyOffer{Revision: d.Revision}
	if k == nil {
		return out
	}
	if len(k.Keys) > 0 {
		out.Other = r.otherKeys()
	}
	if len(k.Links) > 0 {
		out.Optional = r.Reading.optionalLinks(k.Links)
	}
	if out.Other != nil && out.Optional != nil {
		both := *out.Other
		both.Nodes = out.Optional.Nodes
		out.Both = &both
	}
	for _, plan := range []**CSVReading{&out.Other, &out.Optional, &out.Both} {
		if *plan != nil {
			if _, err := buildCSV(d, items, **plan, &r, true); err != nil {
				*plan = nil
			}
		}
	}
	return out
}

func (r CSVRevision) returnBinding() string {
	raw, _ := json.Marshal(r.Reading)
	return Digest([]any{r.RequestHash, r.CommandKey, r.Intent, r.BasisHash, r.OwnerVersion, r.DraftRevision, previewObject(raw), r.KeyReturn})
}

func (r CSVRevision) identicalQuestion() bool {
	return r.State == CSVRefused && slices.Equal(r.Reasons, []string{orchestration.IdenticalRows}) && r.KeyReturn != nil && r.KeyReturn.Page
}

func (r CSVRevision) copyAnswer(k *orchestration.KeyReturn) string {
	return Digest([]any{r.BasisHash, r.Reading, k.Copies})
}
func (r CSVRevision) keyAnswerForPage() string {
	reason := orchestration.IdenticalRows
	if r.waitingRows() {
		reason = CSVAllRowsQuarantined
	}
	return csvAnswerKey([]any{reason, r.CommandKey, r.KeyBinding})
}

// Only a wait, a negative page read or a withdrawn automatic confirmation
// can update a refusal. A new command always needs its own fenced insertion.
func (r CSVRevision) returnProgress(next CSVRevision) bool {
	r.Serial++
	if !next.KeyAgain {
		r.KeyAgain = false
	}
	if next.KeyReturn == nil {
		r.KeyReturn = nil
		r.KeyBinding = ""
	}
	if next.Attempts == r.Attempts+1 && !next.Due.IsZero() && (next.AdmissionWaits == r.AdmissionWaits || next.AdmissionWaits == r.AdmissionWaits+1) && (next.ConsecutiveFailures == r.ConsecutiveFailures || next.ConsecutiveFailures == r.ConsecutiveFailures+1) {
		r.Attempts++
		r.ServiceWait, r.WindowEnd, r.AdmissionWaits = next.ServiceWait, next.WindowEnd, next.AdmissionWaits
		r.ConsecutiveFailures = next.ConsecutiveFailures
	} else if next.Due.IsZero() {
		r.ConsecutiveFailures = 0
	}
	r.Due = next.Due
	return Digest(r) == Digest(next)
}

// repeatCSV consumes the confirmation by saving the exact proposal under
// its deterministic new key. Delivery rechecks the mandate, mapping and pin.
func (c Coordinator) repeatCSV(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, r CSVRevision) (CSVRevision, error) {
	s := d.Start
	store := c.Store.(CSVStore)
	save := func(next CSVRevision) (CSVRevision, error) {
		if !next.NewProposal() {
			next.Serial++
		}
		if err := store.SaveCSV(ctx, IdentityScope(i), sum, d, &r, next); err != nil {
			return CSVRevision{}, err
		}
		return next, nil
	}
	if r.Due.After(time.Now()) {
		return r, nil
	}
	next := r
	next.Due = time.Time{}
	decline := func() (CSVRevision, error) {
		next = r
		next.Due = time.Time{}
		next.KeyAgain = false
		next.ConsecutiveFailures = 0
		if r.identicalQuestion() || r.waitingRows() || r.KeyBinding != r.returnBinding() || r.DraftRevision != d.Revision {
			next.KeyReturn = nil
			next.KeyBinding = ""
		}
		return save(next)
	}
	args := r.proposal(s)
	hash, err := mutationHash("PROPOSE", args)
	if err != nil || args == nil || hash != r.RequestHash || r.KeyBinding != r.returnBinding() || r.DraftRevision != d.Revision ||
		d.Terms != nil || d.Phase != "DRAFT" || d.AdoptionPending || d.Reason != "" || r.Reading == nil || r.KeyReturn == nil || r.DispatchOpen || r.Delivery != DeliveryRefused {
		return decline()
	}
	if r.KeyAgain && (len(d.ConfirmedKey) == 0 || !slices.Equal(r.Reading.wholeKey(), d.ConfirmedKey)) {
		return decline()
	}
	if err := VerifyTableMandate(ctx, s); err != nil {
		return CSVRevision{}, err
	}
	p := s.CSV.Pin
	if r.identicalQuestion() || r.waitingRows() {
		if !CSVReasonsLink(p.PracticeRef, r.ReasonsURL) {
			return decline()
		}
		res, err := c.csvPracticeRead(ctx, i, sum, s.Epoch, p, s.CSV.ReviewMeanings())
		if err != nil {
			decision := mandateDecision(err)
			if decision.Action() != orchestration.Wait {
				return CSVRevision{}, err
			}
			next.pause(time.Now(), decision)
			next.checkDeadline(s)
			return save(next)
		}
		var owner struct {
			State, SourceID, ProfileHash, OnboardingVersionID string
			Version, LockVersion                              int64
			Revision                                          *int64
			RowOutcome, Next                                  json.RawMessage
		}
		if r.waitingRows() {
			current, valid := orchestration.ReadCSVContinuation(res.Body)
			if res.Replay || !valid || !current.For(p.SourceID, p.PracticeRef, p.ProfileHash) || current.Version < r.OwnerVersion || current.Revision != r.Continuation.Revision || current.BasisHash != r.Continuation.BasisHash || current.ReceiptRef != r.Continuation.ReceiptRef || json.Unmarshal(res.Body, &owner) != nil || owner.LockVersion != 0 && owner.LockVersion != current.Version {
				return CSVRevision{}, ErrConflict
			}
			owner.RowOutcome = orchestration.CSVOutcomeFields("rowOutcome", owner.RowOutcome)
			if current.Terminal {
				next.Continuation = current
				next.OwnerVersion = current.Version
				next.KeyReturn = nil
				next.KeyBinding = ""
				next.ReasonsURL = ""
				return save(next)
			}
			if current.Next.Actor == "HUMAN_THS" && current.Next.Reason == CSVAllRowsQuarantined {
				return r, nil
			}
			if owner.LockVersion != current.Version || current.Next.Actor != "AGENT" || current.Next.Reason != "CSV_PROPOSAL_REQUIRED" || !csvDraftState(current.State, current.Revision) || len(owner.RowOutcome) > 0 && orchestration.PublicRows(owner.RowOutcome, p.ColumnCount) == nil {
				return CSVRevision{}, ErrConflict
			}
			if rows := orchestration.PublicRows(owner.RowOutcome, p.ColumnCount); rows != nil && (rows.Status == "ALL" || rows.HasMoreQuestions || len(rows.Questions) > 0) {
				return r, nil
			}
			next.OwnerVersion = current.Version
			args["expectedVersion"] = current.Version
		} else {
			if res.Replay || !ValidEvidenceJSON(res.Body) || json.Unmarshal(res.Body, &owner) != nil || owner.Revision == nil || owner.SourceID != p.SourceID || owner.ProfileHash != p.ProfileHash || owner.OnboardingVersionID != p.PracticeRef || owner.Version != r.OwnerVersion || owner.LockVersion != owner.Version || *owner.Revision != r.Revision-1 || !rowOwnerNext(owner.Next) || !csvDraftState(owner.State, *owner.Revision) {
				return decline()
			}
			rows, ok := orchestration.ReadRowOutcome(owner.RowOutcome)
			if !ok || rows.Rows != s.CSV.snapshot().Observed.RowCount || rows.Entered == 0 || !r.KeyReturn.CopiesConfirmed(owner.RowOutcome) {
				next.ConsecutiveFailures = 0
				return save(next)
			}
		}
	}
	cmd := r.sameAgain(s.ID, d.Revision)
	if r.waitingRows() {
		cmd.CommandKey = r.keyAnswerForPage()
		next.Continuation = nil
		next.RowOutcome = nil
	} else if r.identicalQuestion() {
		cmd.CommandKey = r.keyAnswerForPage()
		next.KeyAsked = append(slices.Clone(r.KeyAsked), r.copyAnswer(r.KeyReturn))
	}
	next.CommandKey, next.Intent = cmd.CommandKey, cmd.intentHash(p, liveCSV(s.CSV))
	next.State, next.Delivery = CSVPrepared, DeliveryPrepared
	next.Serial, next.Dispatches, next.ConsecutiveFailures, next.Unexplained = 0, 0, 0, 0
	next.Verified, next.Reasons, next.KeyReturn, next.KeyAgain, next.KeyBinding = nil, nil, nil, false, ""
	next.ReviewURL, next.ReasonsURL = "", ""
	if next.ReaderDraft == 0 {
		next.ReaderDraft = r.DraftRevision
	}
	next.DraftRevision = d.Revision + 1
	args["commandKey"] = cmd.CommandKey
	next.RequestHash, err = mutationHash("PROPOSE", next.proposal(s))
	expected, e := mutationHash("PROPOSE", args)
	if err != nil || e != nil || expected != next.RequestHash {
		return decline()
	}
	return save(next)
}
