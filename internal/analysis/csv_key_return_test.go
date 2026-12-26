package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/attemptledger"
	"github.com/google/uuid"
)

const (
	keyRepeats = "KEY_UNIQUENESS_OR_MINIMALITY"
	keyAbsent  = "KEY_INCOMPLETE"
)

// Bodies written by the tests of Onboarding, on synthetic files.
func onboardingAnswer(t *testing.T, name string) []byte {
	t.Helper()
	var out map[string]json.RawMessage
	raw, err := os.ReadFile("../orchestration/testdata/onboarding-held-rows.json")
	if err != nil || json.Unmarshal(raw, &out) != nil || out[name] == nil {
		t.Fatal(name, err)
	}
	// The recorded cards are still open.
	return regexp.MustCompile(`"expiresAt": ?"[^"]+"`).ReplaceAll(out[name], []byte(`"expiresAt":"`+time.Now().Add(time.Hour).UTC().Format(time.RFC3339)+`"`))
}

// keyOwner answers with the bodies of Onboarding and keeps every request. Only
// the names of the columns are those of this file.
type keyOwner struct {
	*practiceOwner
	sent []csvObject
}

func newKeyOwner(t *testing.T) *keyOwner {
	o := &keyOwner{practiceOwner: practiceWithRows(t, 4)}
	bridge := o.run.c.Service.Gateway.(*tableAdoptionBridge)
	next := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPropose {
			o.sent = append(o.sent, previewObject(req.Arguments))
		}
		return next(req)
	}
	return o
}

func (o *keyOwner) answers(t *testing.T, name, code string) {
	body := string(onboardingAnswer(t, name))
	if strings.HasPrefix(name, "missing") {
		o.linked("via")
	}
	body = strings.NewReplacer("sigla", "codice", "titolo", "via", "aad6186f-d957-4cbe-a808-a3e8ea1a382f", o.run.store.draft.Start.CSV.Pin.PracticeRef).Replace(body)
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		response := semanticProblem(422, code)
		response.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, code, []byte(body))
		return response
	})
}

// linked gives the linked objects of the plan their keys, in order.
func (o *keyOwner) linked(keys ...string) {
	plan := &o.run.store.draft.Terms.Command.Reading
	nodes := linkedNodes(plan.Nodes)
	for n, key := range keys {
		nodes[n]["path"].([]any)[0].(csvObject)["key"] = []string{key}
	}
	plan.Nodes, _ = json.Marshal(nodes)
}

func (o *keyOwner) answersRowQuestions(body []byte, code string) {
	body = []byte(strings.NewReplacer("sigla", "codice", "titolo", "via").Replace(string(body)))
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		response := semanticProblem(422, code)
		response.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, code, body)
		return response
	})
}

// restart keeps only what the store has saved.
func (o *keyOwner) restart(t *testing.T) {
	t.Helper()
	raw, err := json.Marshal(o.run.store.rev)
	var saved CSVRevision
	if err != nil || json.Unmarshal(raw, &saved) != nil {
		t.Fatal(err)
	}
	o.run.store.rev = &saved
}

func (o *keyOwner) confirmation() *CSVCommand {
	r, d := o.run.store.rev, o.run.store.draft
	cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: o.run.cmd.AnalysisID, ExpectedRevision: d.Revision, Reading: *r.Reading}
	cmd.CommandKey = r.KeyAnswer(cmd.AnalysisID, d.Revision)
	return cmd
}

func (o *keyOwner) answer(t *testing.T, cmd *CSVCommand) CSVRevision {
	t.Helper()
	r, err := o.run.step(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestKeyReturnWaitsForThePerson(t *testing.T) {
	o := newKeyOwner(t)
	o.answers(t, "key-first", keyRepeats)
	r := o.until(t, state(CSVRefused))
	want := &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: "codice", Entered: 1, Rows: 4, Better: "via", BetterRows: 4, Groups: []int{0}}}}
	if !reflect.DeepEqual(r.KeyReturn, want) || len(r.KeyAsked) != 1 || r.KeyOffer == nil {
		t.Fatal(r.KeyReturn, r.KeyAsked, r.KeyOffer)
	}
	// Reading again, also after a restart, never answers for the person.
	for range 3 {
		o.restart(t)
		if r, err := o.step(t); err != nil || r.State != CSVRefused || r.KeyOffer == nil || len(o.keys) != 1 {
			t.Fatal(err, r.State, len(o.keys))
		}
	}
	// The agent repeats the plan without the answer: the question stays.
	again := o.confirmation()
	again.CommandKey = uuid.NewString()
	if r := o.answer(t, again); r.State != CSVRefused || r.KeyOffer == nil || len(o.keys) != 1 {
		t.Fatal(r.State, len(o.keys))
	}
	cmd := o.confirmation()
	cmd.Reading = cmd.Reading.cited() // As a wide plan is offered.
	o.answer(t, cmd)
	r = o.until(t, state("VERIFYING"))
	if len(o.keys) != 2 || o.keys[0] == o.keys[1] || r.KeyReturn != nil || len(r.KeyAsked) != 1 {
		t.Fatal(o.keys, r.KeyReturn, r.KeyAsked)
	}
	first, second := o.sent[0], o.sent[1]
	if first["commandKey"] == second["commandKey"] || first["expectedVersion"] == nil || first["expectedVersion"] != second["expectedVersion"] {
		t.Fatal(first["commandKey"], second["commandKey"], first["expectedVersion"], second["expectedVersion"])
	}
	// The meanings are searched again, so only the receipts of those searches
	// are new. Rows, keys, meanings and version are the same.
	for _, sent := range []csvObject{first, second} {
		delete(sent, "commandKey")
		for _, proof := range sent["basis"].(csvObject)["evidence"].([]any) {
			if one := proof.(csvObject); one["id"] != "file" && CanonicalUUID(one["ref"].(string)) {
				delete(one, "ref")
			}
		}
	}
	if !reflect.DeepEqual(first, second) {
		a, _ := json.Marshal(first)
		b, _ := json.Marshal(second)
		t.Fatalf("the confirmed proposal is another proposal\n%s\n%s", a, b)
	}
	// The confirmation arrives twice, also after a restart.
	for range 2 {
		o.restart(t)
		if r := o.answer(t, cmd); r.State != "VERIFYING" || len(o.keys) != 2 {
			t.Fatal(r.State, len(o.keys))
		}
	}
}

// The person has confirmed the key before the proposal. The counts of the owner
// change nothing: the same proposal goes again by itself, once.
func TestConfirmedKeyIsNotAskedAgain(t *testing.T) {
	confirmed := func(t *testing.T, name, code string) *keyOwner {
		o := newKeyOwner(t)
		o.run.store.draft.ConfirmedKey = []string{"codice"}
		o.answers(t, name, code)
		return o
	}
	o := confirmed(t, "key-first", keyRepeats)
	r := o.until(t, state(CSVRefused))
	if !r.KeyAgain || r.KeyReturn == nil || len(o.keys) != 1 {
		t.Fatal(r.KeyAgain, r.KeyReturn, len(o.keys))
	}
	o.restart(t)
	r = o.until(t, state("VERIFYING"))
	if len(o.keys) != 2 || o.keys[0] == o.keys[1] || o.sent[0]["expectedVersion"] != o.sent[1]["expectedVersion"] || r.KeyAgain || r.KeyReturn != nil || len(r.KeyAsked) != 1 {
		t.Fatal(o.keys, r.KeyAgain, r.KeyReturn, r.KeyAsked)
	}
	for range 3 {
		o.restart(t)
		if r, err := o.step(t); err != nil || r.State != "VERIFYING" || len(o.keys) != 2 {
			t.Fatal(err, r.State, len(o.keys))
		}
	}
	// The same reason a second time is an ordinary refusal, never a cycle.
	o = confirmed(t, "key-first", keyRepeats)
	o.answers(t, "key-first", keyRepeats)
	r = o.until(t, func(r CSVRevision) bool { return r.State == CSVRefused && !r.KeyAgain })
	if len(o.keys) != 2 || r.KeyReturn != nil {
		t.Fatal(len(o.keys), r.KeyReturn)
	}
	// Whether a linked object can be absent is another question.
	o = confirmed(t, "missing-2", keyAbsent)
	if r = o.until(t, state(CSVRefused)); r.KeyAgain || r.KeyReturn == nil || len(r.KeyReturn.Links) != 1 || r.KeyReturn.Links[0].Rows != 2 {
		t.Fatal(r.KeyAgain, r.KeyReturn)
	}
	o = confirmed(t, "key-first", keyRepeats)
	o.propose = nil
	first := previewObject(onboardingAnswer(t, "key-first"))
	second := previewObject(onboardingAnswer(t, "missing-2"))
	rows := first["rowOutcome"].(csvObject)
	rows["questionCount"] = 2
	rows["questions"] = append(rows["questions"].([]any), second["rowOutcome"].(csvObject)["questions"].([]any)[0])
	raw, _ := json.Marshal(first)
	o.linked("via")
	o.answersRowQuestions(raw, keyRepeats)
	if r = o.until(t, state(CSVRefused)); r.KeyAgain || r.KeyReturn == nil || len(r.KeyReturn.Keys) != 0 || len(r.KeyReturn.Links) == 0 || len(r.KeyAsked) != 2 {
		t.Fatal(r.KeyAgain, r.KeyReturn, r.KeyAsked)
	}
	// No row enters with that key: the practice would close, so the person decides.
	o = confirmed(t, "key-first", keyRepeats)
	o.propose = nil
	o.answersRowQuestions([]byte(strings.ReplaceAll(strings.ReplaceAll(string(onboardingAnswer(t, "key-first")), `"entered":1`, `"entered":0`), `"held":3`, `"held":4`)), keyRepeats)
	if r = o.until(t, state(CSVRefused)); r.KeyAgain || r.KeyReturn == nil || r.KeyReturn.Keys[0].Entered != 0 {
		t.Fatal(r.KeyAgain, r.KeyReturn)
	}
	// Another key was confirmed: the person has not answered for this one.
	o = newKeyOwner(t)
	o.run.store.draft.ConfirmedKey = []string{"via"}
	o.answers(t, "key-first", keyRepeats)
	if r = o.until(t, state(CSVRefused)); r.KeyAgain || r.KeyOffer == nil {
		t.Fatal(r.KeyAgain, r.KeyOffer)
	}
	// The draft has changed and the plan no longer fits: the question comes back.
	o = confirmed(t, "key-first", keyRepeats)
	o.until(t, state(CSVRefused))
	o.run.store.draft.AdoptionPending = true
	r, err := o.step(t)
	if err != nil || r.State != CSVRefused || r.KeyAgain || r.KeyReturn == nil || len(o.keys) != 1 {
		t.Fatal(err, r.State, r.KeyAgain, len(o.keys))
	}
}

// minuteGuard counts equal reads in one window, as the ledger does.
type minuteGuard struct {
	*tableAdoptionBridge
	calls map[string]int
	total int
}

func (g *minuteGuard) Reserve(ctx context.Context, in orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	out, err := g.tableAdoptionBridge.Reserve(ctx, in)
	if err != nil || out.Replay || in.OperationClass != "READ" {
		return out, err
	}
	g.total++
	key := in.CapabilityID + in.SemanticFingerprint
	if g.calls[key]++; !in.StatusRead && g.calls[key] >= in.RetryThreshold {
		now := time.Now()
		return orchestration.AdmissionDecision{}, orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "TOOL_SELECTION_STALL", "EQUIVALENT_ATTEMPTS", now, now.Add(orchestration.AdmissionWindow))
	}
	return out, nil
}

// MCP reads the practice again before each step. Those checks are its own, and
// one proposal in one minute never meets the guard against repeated questions.
func TestOneProposalNeverReachesTheRequestLimit(t *testing.T) {
	o := newKeyOwner(t)
	o.run.store.draft.ConfirmedKey = []string{"codice"}
	o.answers(t, "key-first", keyRepeats)
	guard := &minuteGuard{tableAdoptionBridge: o.run.c.Service.Admission.(*tableAdoptionBridge), calls: map[string]int{}}
	o.run.c.Service.Admission = guard
	o.until(t, func(r CSVRevision) bool {
		if r.AtRequestLimit() || r.Terms != nil && !r.Terms.Due.IsZero() {
			t.Fatal("limit reached", r.State, len(o.keys), guard.total)
		}
		return r.State == "VERIFYING"
	})
	if len(o.keys) != 2 || guard.total == 0 {
		t.Fatal(len(o.keys), guard.total)
	}
}

// Both reasons can come, one at a time. The second visit of a reason is an
// ordinary refusal: two confirmations at most, and never a cycle.
func TestKeyReturnAsksEachReasonOnce(t *testing.T) {
	o := newKeyOwner(t)
	o.answers(t, "key-first", keyRepeats)
	o.answers(t, "missing-2", keyAbsent)
	o.answers(t, "key-first", keyRepeats)
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil {
		t.Fatal("no question")
	}
	o.answer(t, o.confirmation())
	r = o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || len(r.KeyReturn.Links) != 1 || r.KeyReturn.Links[0].Rows != 2 || len(o.keys) != 2 || len(r.KeyAsked) != 2 {
		t.Fatal(r.KeyReturn, r.KeyAsked, len(o.keys))
	}
	o.answer(t, o.confirmation())
	r = o.until(t, state(CSVRefused))
	if r.KeyReturn != nil || r.KeyOffer != nil || len(o.keys) != 3 || r.Reasons[0] != keyRepeats {
		t.Fatal(r.KeyReturn, len(o.keys), r.Reasons)
	}
	for range 3 {
		if _, err := o.step(t); err != nil || len(o.keys) != 3 {
			t.Fatal(err, len(o.keys))
		}
	}
}

// The answer of the owner is lost: the same command is read or sent again,
// and the question arrives once.
func TestKeyReturnAfterALostAnswer(t *testing.T) {
	o := newKeyOwner(t)
	o.propose = append(o.propose, o.refuse(503, ""))
	o.answers(t, "key-first", keyRepeats)
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || len(o.keys) != 2 || o.keys[0] != o.keys[1] {
		t.Fatal(r.KeyReturn, o.keys)
	}
}

func TestKeyReturnIgnoresAnotherRefusal(t *testing.T) {
	for name, body := range map[string]string{
		"wrong key":        string(onboardingAnswer(t, "invalid-key")),
		"unknown key":      strings.ReplaceAll(string(onboardingAnswer(t, "key-first")), "«titolo»", "«via»"),
		"impossible count": strings.ReplaceAll(strings.Replace(string(onboardingAnswer(t, "key-first")), `"entered":4`, `"entered":9`, 1), "sigla", "codice"),
	} {
		code := keyRepeats
		if name == "wrong key" {
			code = keyAbsent
		}
		o := newKeyOwner(t)
		o.propose = append(o.propose, func() orchestration.GatewayResponse {
			response := semanticProblem(422, code)
			response.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, code, []byte(body))
			return response
		})
		if r := o.until(t, state(CSVRefused)); r.KeyReturn != nil || r.KeyAsked != nil || r.Reasons[0] != code {
			t.Error(name, r.KeyReturn, r.KeyAsked)
		}
	}
}

// The person chooses the other column, or lets the linked object be absent.
func TestKeyReturnOffersTheOtherPlans(t *testing.T) {
	o := newKeyOwner(t)
	o.answers(t, "missing-1", keyAbsent)
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || len(r.KeyReturn.Links) != 1 || r.KeyReturn.Links[0].Rows != 1 || r.KeyOffer == nil {
		t.Fatal(r.KeyReturn, r.KeyOffer)
	}
	// The person says that the object can be absent. The plan is cited.
	d := o.run.store.draft
	cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: o.run.cmd.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: d.Revision}
	optional := *r.Reading
	var links []csvObject
	if json.Unmarshal(optional.Nodes, &links) != nil {
		t.Fatal("nodes")
	}
	links[0]["path"].([]any)[0].(csvObject)["optionalKey"] = true
	optional.Nodes, _ = json.Marshal(links)
	if r.KeyOffer.Optional != nil {
		optional = *r.KeyOffer.Optional
	}
	cmd.Reading = optional
	if o.run.store.rev.keyUnanswered(*cmd) {
		t.Fatal("the answer is not recognised")
	}
	nodes := func(keys ...string) CSVReading {
		var list []string
		for n, key := range keys {
			list = append(list, `{"id":"n`+string(rune('1'+n))+`","path":[{"key":`+key+`,"optionalKey":false}]}`)
		}
		return CSVReading{Nodes: json.RawMessage("[" + strings.Join(list, ",") + "]")}
	}
	about := func(key ...string) []orchestration.LinkCount {
		return []orchestration.LinkCount{{Key: key, Rows: 1}}
	}
	if p := nodes(`["a"]`, `["b"]`, `[]`).optionalLinks(about("a")); p == nil || strings.Count(string(p.Nodes), `"optionalKey":true`) != 1 {
		t.Fatal(p)
	}
	// The owner names whole keys: the object that also needs "b" is not missing.
	if p := nodes(`["a"]`, `["b","a"]`).optionalLinks(about("a")); p == nil || strings.Count(string(p.Nodes), `"optionalKey":true`) != 1 || !strings.HasPrefix(string(p.Nodes), `[{"id":"n1","path":[{"key":["a"],"optionalKey":true`) {
		t.Fatal(p)
	}
	for _, many := range []CSVReading{nodes(`["a"]`, `["b"]`), nodes(`["a"]`, `["a","b"]`), nodes(`[]`), {}} {
		if many.optionalLinks(about("a", "b")) != nil {
			t.Fatal("the owner did not say which object")
		}
	}
	plan := CSVReading{Groups: []CSVGroup{{ID: "a", Key: []string{"x", "y"}}, {ID: "b", Key: []string{"z"}}, {ID: "c", Action: "EXCLUDE", Key: []string{"w"}}}}
	if plan.groupOf("x» e «y") != 0 || plan.groupOf("z") != 1 || plan.groupOf("w") != -1 || plan.groupOf("") != -1 {
		t.Fatal("groups")
	}
}

// All the rows are held: definitive, with the link that Onboarding has given.
func TestAllHeldFromOnboarding(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.invalid")
	o := newKeyOwner(t)
	o.answers(t, "all-first", CSVAllRowsQuarantined)
	r := o.until(t, state(CSVRefused))
	if !strings.HasPrefix(r.ReviewURL, "https://example.invalid/trusted-human/onboarding/?practice=") || r.KeyReturn != nil {
		t.Fatal(r.ReviewURL, r.KeyReturn)
	}
	if _, err := o.run.step(o.confirmation()); !errors.Is(err, ErrConflict) || len(o.keys) != 1 {
		t.Fatal(err, len(o.keys))
	}
}

// The real states of a practice with rows in quarantine. The choice of the
// rows in THS opens another revision that MCP has not proposed.
func TestHeldRowsOfOnboarding(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.invalid")
	for name, want := range map[string]CSVReviewRows{"published-review": {HeldRows: 8, RowCount: 13}, "rows-review": {HeldRows: 8, RowCount: 13}, "rows-chosen-review": {HeldRows: 6, RowCount: 13}} {
		if got := ReadCSVPracticeState(onboardingAnswer(t, name)).ReviewRows; got != want {
			t.Error(name, got)
		}
	}
	s := ReadCSVPracticeState(onboardingAnswer(t, "published-visible"))
	if !s.Published || s.Outcome == nil || s.Outcome.Held != 8 || s.Outcome.Excluded != 0 {
		t.Error(s.Published, s.Outcome)
	}
	for body, want := range map[string]*CSVOutcome{
		`{"excluded":10,"heldRows":8}`:  {Held: 8, Excluded: 2},
		`{"excluded":8,"heldRows":8}`:   {Held: 8},
		`{"excluded":2,"heldRows":"x"}`: {Excluded: 2},
		`{"heldRows":0}`:                nil,
	} {
		if got := csvOutcome([]byte(body)); !reflect.DeepEqual(got, want) {
			t.Error(body, got)
		}
	}
}

func TestRowsChosenInTHSAreFollowed(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.invalid")
	proposal := previewObject(onboardingAnswer(t, "rows-proposal"))
	basis, _ := json.Marshal(proposal["basis"])
	var offers CSVMeaningOffers
	if err := json.Unmarshal(onboardingAnswer(t, "rows-offers"), &offers); err != nil {
		t.Fatal(err)
	}
	var card struct {
		SourceID, OnboardingVersionID, ProfileHash string
		MeaningRefresh                             csvMeaningChange
	}
	chosen := onboardingAnswer(t, "rows-chosen-verifying")
	if err := json.Unmarshal(chosen, &card); err != nil {
		t.Fatal(err)
	}
	pin := CSVPin{SourceID: card.SourceID, PracticeRef: card.OnboardingVersionID, ProfileHash: card.ProfileHash, AccessPolicyRef: csvAccessPolicy}
	pin.Catalog.PublicationSetID = offers.PublicationSetID
	offers.RuleVersion = pin.SearchVersion() // MCP writes its own version here.
	r := CSVRevision{Revision: 1, OwnerVersion: 4, State: "IN_REVIEW", Delivery: CSVReceived, Basis: basis, MeaningOffers: &offers, MeaningReview: &CSVMeaningProgress{Total: 2}, Receipt: "f46f35ca-6ace-47b9-bde3-a530c51fa48d"}
	r.BasisHash, _ = rowHash(previewObject(basis))
	r.MeaningOffersHash, _ = meaningHash(&offers)
	if r.BasisHash != card.MeaningRefresh.OriginBasisHash {
		t.Fatal("the proposal is not the origin", r.BasisHash)
	}
	// A repeated reading changes nothing. Then the person confirms the meanings
	// of that revision, which stays the same.
	for _, name := range []string{"rows-chosen-verifying", "rows-chosen-verifying", "rows-chosen-review", "rows-meanings-review"} {
		var reply struct {
			MeaningChange, MeaningRefresh, MeaningReview json.RawMessage
			Revision, Version                            int64
			BasisHash                                    string
		}
		if err := json.Unmarshal(onboardingAnswer(t, name), &reply); err != nil {
			t.Fatal(err)
		}
		if err := r.matchReview(pin, nil, reply.MeaningChange, reply.MeaningRefresh, reply.MeaningReview, reply.Revision, reply.Version, reply.BasisHash); err != nil {
			t.Fatal(name, err)
		}
		r.OwnerVersion = reply.Version
		if last := name == "rows-meanings-review"; r.Revision != 2 || r.BasisHash != reply.BasisHash || r.MeaningRefreshing() == last || last && r.MeaningReview.Confirmed != 2 {
			t.Fatal(name, r.Revision, r.State, r.MeaningReview)
		}
	}
}

// The person refuses the card with rows in quarantine. The practice ends there:
// no confirmation, late or repeated, opens it again.
func TestHeldRowsRefusedByThePerson(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.invalid")
	var r CSVRevision
	var pin CSVPin
	for n, name := range []string{"reject-before", "reject-after"} {
		body := previewObject(onboardingAnswer(t, name))
		delete(body, "meaningReview") // This revision has no saved offers.
		raw, _ := json.Marshal(body)
		if n == 0 {
			pin = CSVPin{SourceID: body["sourceId"].(string), PracticeRef: body["onboardingVersionId"].(string), ProfileHash: body["profileHash"].(string), AccessPolicyRef: csvAccessPolicy}
			r = CSVRevision{State: "PASS", Revision: 1, OwnerVersion: 3, Delivery: CSVReceived, CommandKey: uuid.NewString(), BasisHash: body["basisHash"].(string), Receipt: body["receiptRef"].(string), KeyAsked: []string{keyRepeats}}
		}
		saved, _ := json.Marshal(r) // Each reading starts from the store.
		r = CSVRevision{}
		if err := json.Unmarshal(saved, &r); err != nil {
			t.Fatal(err)
		}
		if err := r.review(pin, raw); err != nil {
			t.Fatal(name, err)
		}
		if n == 0 && (r.State != "IN_REVIEW" || r.ReviewRows != (CSVReviewRows{HeldRows: 8, RowCount: 13})) || n > 0 && (r.State != "REJECTED" || r.ReviewRows != (CSVReviewRows{}) || r.PublicationRef != "") {
			t.Fatal(name, r.State, r.ReviewRows)
		}
	}
	if CSVEditable(r.State) || !errors.Is(r.Admit(r.KeyAnswer("batch", 1), "another"), ErrConflict) {
		t.Fatal("reopened after the refusal")
	}
}

func TestNoAutomaticReturnAfterEdit(t *testing.T) {
	for _, edit := range []string{"revision", "identity", "adoption"} {
		o := newKeyOwner(t)
		o.run.store.draft.ConfirmedKey = []string{"codice"}
		o.answers(t, "key-first", keyRepeats)
		if !o.until(t, state(CSVRefused)).KeyAgain {
			t.Fatal("not confirmed")
		}
		switch edit {
		case "revision":
			o.run.store.draft.Revision++
		case "identity":
			o.run.store.rev.RequestHash = Digest("different")
		case "adoption":
			o.run.store.draft.AdoptionPending = true
		}
		r, e := o.step(t)
		o.restart(t)
		if e != nil || r.KeyAgain || o.run.store.rev.KeyAgain || o.run.store.draft.Terms != nil || len(o.keys) != 1 {
			t.Errorf("%s: %v %s saved again=%v", edit, e, r.State, o.run.store.rev.KeyAgain)
		}
	}
}

func TestNoUnverifiedAlternative(t *testing.T) {
	o := newKeyOwner(t)
	body := strings.NewReplacer("sigla", "codice", "titolo", "SENTINEL").Replace(string(onboardingAnswer(t, "key-first")))
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		r := semanticProblem(422, keyRepeats)
		r.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, keyRepeats, []byte(body))
		return r
	})
	if r := o.until(t, state(CSVRefused)); r.KeyReturn != nil || r.KeyOffer != nil {
		t.Fatal(r.KeyReturn)
	}
}

func TestIdenticalRowsFollowProtectedPage(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	for _, code := range []string{"IDENTICAL_ROWS", CSVAllRowsQuarantined} {
		o := newKeyOwner(t)
		pin := o.run.store.draft.Start.CSV.Pin
		url := "https://review.invalid/trusted-human/onboarding/?practice=" + pin.PracticeRef
		var rows csvObject
		json.Unmarshal([]byte(`{"contract":"ouf.csv-row-outcome.v1","rows":4,"entered":0,"held":4,"identicalCopies":0,"notRecords":0,"excluded":0,"reasons":[{"code":"KEY_REPEATED","count":4}],"questionCount":1,"questions":[{"code":"IDENTICAL_ROWS","answeredIn":"PAGE","key":["codice"],"alternative":null,"rows":4,"groups":2,"confirmed":false,"yes":{"effect":"ONE_ROW_PER_GROUP","entered":2},"no":{"effect":"ALL_HELD","entered":0}}]}`), &rows)
		o.propose = append(o.propose, func() orchestration.GatewayResponse {
			r := semanticProblem(422, code)
			raw, _ := json.Marshal(csvObject{"code": code, "reviewUrl": url, "rowOutcome": rows})
			r.Body = orchestration.RefusalCard(orchestration.RowPropose, 422, code, raw)
			return r
		})
		if code == orchestration.IdenticalRows {
			o.propose = append(o.propose, o.propose[0])
		}
		r := o.until(t, func(r CSVRevision) bool { return r.State == CSVRefused || r.ServiceWait || len(o.keys) > 1 })
		if r.ReasonsURL != url || r.KeyReturn == nil {
			t.Errorf("%s: %s %v", code, r.State, r.Reasons)
			continue
		}
		bridge := o.run.c.Service.Gateway.(*tableAdoptionBridge)
		original := bridge.execute
		reads := 0
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.CapabilityID == csvRead && req.RowOperation == 0 {
				reads++
				if reads == 1 {
					failure := semanticProblem(503, "SOURCE_UNAVAILABLE")
					failure.RetryAfter = "120"
					return failure, nil
				}
			}
			v, e := original(req)
			if req.CapabilityID == csvRead && req.RowOperation == 0 {
				b := previewObject(v.Body)
				b["rowOutcome"] = rows
				v.Body, _ = json.Marshal(b)
			}
			return v, e
		}
		o.restart(t)
		if _, e := o.run.step(o.confirmation()); !errors.Is(e, ErrConflict) {
			t.Fatal("chat command bypassed page", e)
		}
		before := time.Now()
		wait, err := o.run.step(nil)
		if err != nil || !wait.Waiting() || wait.Due.Before(before.Add(120*time.Second)) {
			t.Fatal("page wait", err, wait.State, wait.Due, wait.Waiting())
		}
		o.restart(t)
		if paused, err := o.run.step(nil); err != nil || !paused.Due.Equal(wait.Due) || reads != 1 {
			t.Fatal("lost page pause", err, reads)
		}
		if r, e := o.step(t); e != nil || r.State != CSVRefused || len(o.keys) != 1 {
			t.Fatal(r.State, e)
		}
		rows["entered"], rows["held"] = 2, 2
		o.restart(t)
		if got, e := o.step(t); e != nil || got.State != CSVRefused {
			t.Errorf("unconfirmed: %s %v", got.State, e)
			continue
		}
		q := rows["questions"].([]any)[0].(csvObject)
		rows["held"], rows["identicalCopies"], rows["reasons"] = 0, 2, []any{}
		q["confirmed"] = true
		q["key"] = []string{"via"}
		o.restart(t)
		if got, e := o.step(t); e != nil || got.State != CSVRefused {
			t.Fatal("answer for another question", got.State, e)
		}
		q["key"] = []string{"codice"}
		o.restart(t)
		if code == orchestration.IdenticalRows {
			r = o.until(t, func(r CSVRevision) bool { return len(o.keys) == 2 && r.State == CSVRefused })
			o.restart(t)
			if r.KeyReturn != nil || !r.keyUnanswered(*o.confirmation()) {
				t.Fatal("repeated question or unchanged plan accepted", r.KeyReturn, r.Reasons)
			}
			if got, e := o.step(t); e != nil || got.State != CSVRefused || got.KeyReturn != nil {
				t.Fatal(got.State, e)
			}
		} else {
			o.until(t, state("VERIFYING"))
		}
		if len(o.keys) != 2 || o.keys[0] == o.keys[1] || Digest(o.sent[0]["basis"]) != Digest(o.sent[1]["basis"]) {
			t.Fatal("different proposal", o.keys)
		}
	}
}

type interruptCSVRefusal struct{ *liveStore }

func (s interruptCSVRefusal) SaveCSV(ctx context.Context, scope Scope, sum string, d TableDraft, prev *CSVRevision, next CSVRevision) error {
	if next.State == CSVRefused {
		return errLiveCrash
	}
	return s.liveStore.SaveCSV(ctx, scope, sum, d, prev, next)
}

func TestKeyReturnAfterLedgerCommit(t *testing.T) {
	o := newKeyOwner(t)
	o.answers(t, "key-first", keyRepeats)
	o.run.c.Service.Admission = &attemptledger.Ledger{}
	o.run.c.Store = interruptCSVRefusal{o.run.store}
	if _, err := o.step(t); !errors.Is(err, errLiveCrash) || o.run.store.rev == nil || !o.run.store.rev.DispatchOpen {
		t.Fatal("not interrupted after refused dispatch", err)
	}
	o.restart(t)
	o.run.c.Store = o.run.store
	r := o.until(t, state(CSVRefused))
	if r.KeyReturn == nil || r.KeyReturn.Keys[0].Better != "via" || len(o.keys) != 1 {
		t.Fatal(r.KeyReturn, o.keys)
	}
}

func TestPageCorrection(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
		o := newKeyOwner(t)
		b := o.run.store.draft.Start.CSV
		k := &orchestration.KeyReturn{Page: true, Identical: 2, Groups: 1, Copies: []orchestration.CopyQuestion{{Key: []string{"codice"}, Rows: 2, Groups: 1}}}
		r := CSVRevision{State: CSVRefused, Reading: &CSVReading{Key: []string{"codice"}}, Reasons: []string{orchestration.IdenticalRows}}
		link := "https://review.invalid/trusted-human/onboarding/?practice=" + b.Pin.PracticeRef
		if missing {
			link = ""
		} else {
			r.KeyAsked = []string{r.copyAnswer(k)}
		}
		raw, _ := json.Marshal(csvObject{"code": orchestration.IdenticalRows, "reviewUrl": link, "keyReturn": k})
		r.keyReturned(orchestration.IdenticalRows, raw, nil, b)
		if err := r.Admit(uuid.NewString(), "changed"); err != nil || r.KeyReturn != nil {
			t.Error("correction blocked", err)
		}
	}
}
