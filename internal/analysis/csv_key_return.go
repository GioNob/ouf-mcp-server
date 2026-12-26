package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Onboarding counts the rows that a key lets in. When another column would let
// more in, or a linked object lacks its code, it sends the proposal back and
// records nothing. It does so once per practice for each reason. The person
// answers, and only the answer sends a proposal again.
//
//	SENT_UNCERTAIN -422 with the counts-----> REFUSED, KeyReturn set
//	SENT_UNCERTAIN -422, key confirmed before> REFUSED, KeyAgain set
//	REFUSED, KeyAgain -the next reading-----> same proposal, new command key
//	REFUSED -any plan with the same keys----> REFUSED, the question again
//	REFUSED -the person confirms------------> same proposal, new command key
//	REFUSED -the person changes the key-----> corrected proposal
//	SENT_UNCERTAIN -the same reason again---> REFUSED, an ordinary correction
//
// With more than one group of rows the question is the same, for each key it
// names: a group that keeps its key in the answer is confirmed.
//
// Identical rows are the only question of the protected page. It answers for
// the plan it shows; a plan with other keys or groups leaves it.
//
// The confirmation has one command key, derived from the refused command and
// the draft. A chat or a process that starts again finds the same key, so a
// second confirmation replays the first. KeyAsked follows the practice: a
// reason that comes back is no longer this question, and never a cycle.

// keyReturned keeps the question of a refused proposal, when it is one. The
// person who has already confirmed the key is not asked again.
func (r *CSVRevision) keyReturned(code string, body []byte, confirmed []string, b *CSVBinding) {
	// The owner classifies a copy question as all rows held too. Even if
	// its page cannot be used, a copy refusal permits a corrected proposal.
	if r.State == CSVRefused && code == orchestration.IdenticalRows {
		r.Reasons = []string{code}
	}
	if r.State != CSVRefused || r.Reading == nil || !ValidEvidenceJSON(body) {
		return
	}
	var card struct {
		Code      string
		ReviewURL string
		KeyReturn *orchestration.KeyReturn
	}
	if json.Unmarshal(body, &card) != nil || card.Code != code || card.KeyReturn == nil {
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
		if group < 0 || !valid(c.Better) || c.Rows != source.Observed.RowCount || c.Entered < 0 || c.Entered >= c.BetterRows || c.BetterRows > c.Rows {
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
	for _, name := range k.MissingKey {
		if !valid(name) {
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
		if len(k.Copies) == 0 || len(k.Keys) > 0 || k.Missing > 0 || !CSVReasonsLink(b.Pin.PracticeRef, card.ReviewURL) || slices.Contains(r.KeyAsked, r.copyAnswer(k)) {
			return
		}
		k.Page = true
		r.KeyReturn = k
		r.rememberReasons(b.Pin.PracticeRef, card.ReviewURL)
		r.Reasons = []string{orchestration.IdenticalRows}
		r.KeyBinding = r.returnBinding()
		return
	}
	if len(k.Keys) == 0 && k.Missing == 0 || slices.Contains(r.KeyAsked, code) {
		return
	}
	// The owner has no page for these questions, however many groups the plan
	// has: the person answers in chat.
	k.Page = false
	r.KeyReturn = card.KeyReturn
	// The owner can ask both at once, under the code of the first.
	asked := slices.Clone(r.KeyAsked)
	for reason, told := range map[string]bool{"KEY_INCOMPLETE": card.KeyReturn.Missing > 0, "KEY_UNIQUENESS_OR_MINIMALITY": len(card.KeyReturn.Keys) > 0} {
		if told && !slices.Contains(asked, reason) {
			asked = append(asked, reason)
		}
	}
	slices.Sort(asked)
	r.KeyAsked = asked
	if len(card.KeyReturn.Keys) == 1 && len(confirmed) > 0 && slices.Equal(r.Reading.wholeKey(), confirmed) {
		if card.KeyReturn.Missing == 0 {
			// With no row at all the practice would close: the person sees it first.
			r.KeyAgain = card.KeyReturn.Keys[0].Entered > 0
		} else {
			card.KeyReturn.Keys = nil // Only the linked object is still to ask.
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

// keyUnanswered reports a proposal that repeats what the owner sent back
// without the answer of the person. Changing what the question names is one:
// the groups that keep their key are then confirmed.
func (r CSVRevision) keyUnanswered(cmd CSVCommand) bool {
	k := r.KeyReturn
	if r.State != CSVRefused || r.Reading == nil {
		return false
	}
	if slices.Equal(r.Reasons, []string{orchestration.IdenticalRows}) {
		// The page answers for this plan. With no usable page, a new command
		// key alone is not a correction either.
		return !r.Reading.regrouped(cmd.Reading)
	}
	if k == nil || cmd.CommandKey == r.KeyAnswer(cmd.AnalysisID, cmd.ExpectedRevision) {
		return false
	}
	return !r.changesKey(cmd.Reading) && (k.Missing == 0 || Digest(linkedNodes(cmd.Reading.Nodes)) == Digest(linkedNodes(r.Reading.Nodes)))
}

// changesKey reports a plan that changes a key named by the question. Groups
// are paired by ID, because the agent can list them in another order.
func (r CSVRevision) changesKey(plan CSVReading) bool {
	if len(r.KeyReturn.Keys) == 0 {
		return false
	}
	if len(r.Reading.Groups) != len(plan.Groups) || len(plan.Groups) == 0 {
		return Digest(plan.keys()) != Digest(r.Reading.keys())
	}
	for _, old := range r.Reading.Groups {
		named := strings.Join(old.Key, "» e «")
		if old.Action == "EXCLUDE" || !slices.ContainsFunc(r.KeyReturn.Keys, func(c orchestration.KeyCount) bool { return c.Key == named }) {
			continue
		}
		if !slices.ContainsFunc(plan.Groups, func(g CSVGroup) bool {
			return g.ID == old.ID && g.Action != "EXCLUDE" && slices.Equal(g.Key, old.Key)
		}) {
			return true
		}
	}
	return false
}

// regrouped reports a plan that identifies the rows in another way.
func (r CSVReading) regrouped(plan CSVReading) bool {
	return Digest(plan.keys()) != Digest(r.keys()) || Digest(plan.Groups) != Digest(r.Groups)
}

// otherKeys gives each key of the question the column that lets more rows in.
// Two groups can start from the same key: the owner lists them in the order of
// the plan.
func (r CSVRevision) otherKeys() *CSVReading {
	plan := *r.Reading
	plan.Groups = slices.Clone(plan.Groups)
	keys := r.Reading.keys()
	for _, c := range r.KeyReturn.Keys {
		from := slices.IndexFunc(keys, func(key []string) bool { return len(key) > 0 && strings.Join(key, "» e «") == c.Key })
		if from < 0 {
			return nil
		}
		keys[from] = nil
		if len(plan.Groups) == 0 {
			plan.Key = []string{c.Better}
		} else {
			plan.Groups[from].Key = []string{c.Better}
		}
	}
	return &plan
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
	Optional *CSVReading // With the only linked object as optional.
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
	usable := func(plan CSVReading) *CSVReading {
		if _, err := buildCSV(d, items, plan, &r, true); err != nil {
			return nil
		}
		return &plan
	}
	if len(k.Keys) > 0 {
		if out.Other = r.otherKeys(); out.Other != nil {
			out.Other = usable(*out.Other)
		}
	}
	if k.Missing > 0 {
		out.Optional = r.Reading.optionalNode()
		if out.Optional != nil {
			out.Optional = usable(*out.Optional)
		}
	}
	return out
}

// optionalNode lets the only required linked object be absent. With more than
// one, the owner does not say which: the person does.
func (r CSVReading) optionalNode() *CSVReading {
	nodes := linkedNodes(r.Nodes)
	var only csvObject
	for _, node := range nodes {
		path, _ := node["path"].([]any)
		for _, raw := range path {
			step, _ := raw.(map[string]any)
			if key, _ := step["key"].([]any); len(key) == 0 || step["optionalKey"] == true {
				continue
			}
			if only != nil {
				return nil
			}
			only = step
		}
	}
	if only == nil {
		return nil
	}
	only["optionalKey"] = true
	r.Nodes, _ = json.Marshal(nodes)
	return &r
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
	return csvAnswerKey([]any{orchestration.IdenticalRows, r.CommandKey, r.KeyBinding})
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
		if r.identicalQuestion() || r.KeyBinding != r.returnBinding() || r.DraftRevision != d.Revision {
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
	if r.identicalQuestion() {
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
		if res.Replay || !ValidEvidenceJSON(res.Body) || json.Unmarshal(res.Body, &owner) != nil || owner.Revision == nil || owner.SourceID != p.SourceID || owner.ProfileHash != p.ProfileHash || owner.OnboardingVersionID != p.PracticeRef || owner.Version != r.OwnerVersion || owner.LockVersion != owner.Version || *owner.Revision != r.Revision-1 || !rowOwnerNext(owner.Next) || !csvDraftState(owner.State, *owner.Revision) {
			return decline()
		}
		rows, ok := orchestration.ReadRowOutcome(owner.RowOutcome)
		if !ok || rows.Rows != s.CSV.snapshot().Observed.RowCount || rows.Entered == 0 || !r.KeyReturn.CopiesConfirmed(owner.RowOutcome) {
			next.ConsecutiveFailures = 0
			return save(next)
		}
	}
	cmd := r.sameAgain(s.ID, d.Revision)
	if r.identicalQuestion() {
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
