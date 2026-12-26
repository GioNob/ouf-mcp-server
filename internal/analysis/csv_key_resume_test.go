package analysis

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// resume does what the read of the draft does once the search has ended.
func (r *keyRun) resume() (*CSVCommand, error) {
	r.t.Helper()
	ctx := r.ctx()
	cmd := r.c.ResumeCSVPlan(r.draft)
	if cmd == nil {
		return nil, nil
	}
	r.restart()
	_, err := r.c.CSVStep(ctx, r.i, r.draft.Start, cmd)
	return cmd, err
}

func (r *keyRun) propose(reading CSVReading) *CSVCommand {
	r.t.Helper()
	cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: r.draft.AnalysisID, ExpectedRevision: r.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd); !errors.Is(err, ErrCSVKeySearch) {
		r.t.Fatal("the key is not searched", err)
	}
	r.restart()
	return cmd
}

// proposed checks that the plan of the command is the one in progress.
func (r *keyRun) proposed(cmd *CSVCommand, err error) {
	r.t.Helper()
	j := r.draft.Terms
	if err != nil || j == nil || !j.Active() || j.Command.CommandKey != cmd.CommandKey || Digest(j.Command.Reading.Key) != Digest(cmd.Reading.Key) {
		r.t.Fatal("the plan did not go on", err, j)
	}
}

// sentBack is a card in which the person has asked to change some columns, or
// the whole description of the row.
func (r *keyRun) sentBack(key int, grain bool, columns ...int) {
	r.t.Helper()
	rev, err := BuildCSV(r.draft, r.items, r.reading(key), nil)
	if err != nil {
		r.t.Fatal("card", err)
	}
	rev.State, rev.OwnerVersion, rev.CommandKey = "CHANGES_REQUESTED", 2, uuid.NewString()
	for _, n := range columns {
		rev.Feedback = append(rev.Feedback, CSVFeedback{Section: "FIELD", Target: r.items[n].Name, Comment: "Da cambiare"})
	}
	if grain {
		rev.Feedback = append(rev.Feedback, CSVFeedback{Section: "SEMANTIC", Target: "grain", Comment: "Da cambiare"})
	}
	r.rev, r.draft.CSVState = &rev, rev.State
}

// The agent sends the plan once. The read that ends the search proposes it,
// also after a restart, and the same command again is never another plan.
func TestKeyPlanResumesByItself(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	cmd := r.propose(r.reading(3))
	again := func(want error) {
		t.Helper()
		if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd); !errors.Is(err, want) || want == nil && err != nil {
			t.Fatal("the same command", err)
		}
	}
	again(ErrCSVKeySearch)
	other := *cmd
	other.Reading.Reason = "Altro piano"
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, &other); !errors.Is(err, ErrKeyReuse) {
		t.Fatal("another plan under the same key", err)
	}
	if got, err := r.resume(); got != nil || err != nil {
		t.Fatal("resumed before the answer", err)
	}
	r.search()
	again(ErrCSVKeySearch)
	r.proposed(r.resume())
	if r.draft.Terms.Command.CommandKey != cmd.CommandKey {
		t.Fatal("another command")
	}
	again(nil)
	serial := r.draft.Terms.Serial
	if got, err := r.resume(); got != nil || err != nil || r.draft.Terms.Serial != serial {
		t.Fatal("resumed twice", err)
	}
}

// A plan with a fault is told once. Then the draft is shown.
func TestKeyPlanIsResumedOnce(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{})
	r.propose(r.reading(3))
	r.search()
	var key *CSVKeyPropertyError
	if cmd, err := r.resume(); cmd == nil || !errors.As(err, &key) || key.Ordinal != 3 {
		t.Fatal("no answer for the agent", cmd, err)
	}
	if cmd, err := r.resume(); cmd != nil || err != nil {
		t.Fatal("resumed twice", err)
	}
	// A change to the draft leaves the plan behind.
	r = newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	r.propose(r.reading(3))
	r.search()
	r.draft.Revision++
	if cmd, err := r.resume(); cmd != nil || err != nil {
		t.Fatal("old plan on another draft", err)
	}
}

// The process stops, or a service is down, while the plan is proposed. Nothing
// is in memory any more: the draft gives the same command again.
func TestKeyPlanSurvivesAnInterruption(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	sent := r.propose(r.reading(3))
	r.search()
	if r.c.ResumeCSVPlan(r.draft) == nil {
		t.Fatal("not resumed")
	}
	r.restart() // Stopped before the first step.
	r.interrupt = true
	if cmd, err := r.resume(); cmd == nil || !errors.Is(err, errLiveCrash) {
		t.Fatal("not interrupted", err)
	}
	r.interrupt = false
	r.restart()
	cmd, err := r.resume()
	if r.proposed(cmd, err); cmd.CommandKey != sent.CommandKey {
		t.Fatal("another command")
	}
	if p := r.draft.RowClass.Pipeline; p.Plan != nil || r.c.ResumeCSVPlan(r.draft) != nil {
		t.Fatal("still waiting after its journal")
	}
}

// Only an answer that cannot change takes the plan away.
func TestKeyPlanWaitsForAPassingFault(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	r.propose(r.reading(3))
	r.search()
	key := r.draft.RowClass.Pipeline.Plan.Command.CommandKey
	closed, cancel := context.WithCancel(r.ctx())
	cancel()
	for _, c := range []struct {
		ctx context.Context
		err error
	}{{closed, ErrConflict}, {r.ctx(), context.DeadlineExceeded}, {r.ctx(), ErrCSVKeySearch}, {r.ctx(), &net.OpError{Op: "dial", Err: errors.New("refused")}}} {
		if r.c.settleCSVPlan(c.ctx, Scope{}, "sum", r.draft, key, CSVRevision{}, c.err); r.draft.RowClass.Pipeline.Plan == nil {
			t.Fatal("the plan is lost", c.err)
		}
	}
	if r.c.settleCSVPlan(r.ctx(), Scope{}, "sum", r.draft, key, CSVRevision{}, ErrInvalid); r.draft.RowClass.Pipeline.Plan != nil {
		t.Fatal("told without an end")
	}
}

// The search is an addition: a refusal that no wait can change gives the plan
// back instead of closing the draft.
func TestKeySearchNeverBlocksThePlan(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	r.fault = func() (orchestration.GatewayResponse, error) {
		return orchestration.GatewayResponse{Status: 400, Problem: &orchestration.Problem{Status: 400, Code: "SEM_REQUEST_INVALID"}}, nil
	}
	r.propose(r.reading(3))
	r.search()
	if p := r.draft.RowClass.Pipeline; p.Retry.Stop != "" || p.Pending() {
		t.Fatal("draft closed", p.Retry)
	}
	var key *CSVKeyPropertyError
	if _, err := r.resume(); !errors.As(err, &key) {
		t.Fatal(err)
	}
}

// After "Chiedi modifiche" the plan can have another key. Only the columns
// that the person opened are searched, and nothing refused comes back.
func TestKeyIsSearchedAfterAReview(t *testing.T) {
	for name, c := range map[string]struct {
		grain   bool
		columns []int
	}{"the row": {true, nil}, "the row and a column": {true, []int{1}}} {
		t.Run(name, func(t *testing.T) {
			r := newKeyRun(t, 4, map[string][][]string{})
			r.paths[r.items[0].Name] = [][]string{{keyOther}}
			r.paths[keyIntent] = [][]string{{keyValue}, {keyCode}}
			r.draft.RowClass.Pipeline = nil
			for n := range r.items {
				r.items[n].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: CSVLocalMiss}
			}
			r.search()
			r.sentBack(0, c.grain, c.columns...)
			// An earlier review refused one of the proposals for this column.
			r.draft.RowClass.Pipeline.Review = &meaningReopen{Version: 1, Rejected: map[int][]string{3: {meaningPathKey(keyValue, []string{keyValue})}}}
			others := Digest([]any{r.draft.RowClass.Pipeline.Columns[0], r.items[:3]})
			r.asked = nil
			r.propose(r.reading(3))
			r.search()
			if !slices.Equal(r.asked, []string{keyIntent}) || Digest([]any{r.draft.RowClass.Pipeline.Columns[0], r.items[:3]}) != others {
				t.Fatal("other columns searched", r.asked)
			}
			if p := r.draft.RowClass.Pipeline; p.Review.Version != r.rev.OwnerVersion || len(p.Review.Rejected[3]) != 1 {
				t.Fatal("the refusals are lost", p.Review)
			}
			fits := r.draft.RowClass.Pipeline.Columns[3].Fits
			if len(fits) != 1 || fits[0].Candidate.TermRef != keyCode {
				t.Fatal("a refused proposal came back", fits)
			}
			r.proposed(r.resume())
			r.search()
			if len(r.asked) != 1 {
				t.Fatal("searched again", r.asked)
			}
		})
	}
}

// The question about an earlier plan stays open while the new key is searched.
// Its journal, with the attempts and the past commands, passes to the plan.
func TestKeyIsSearchedOverAnOpenQuestion(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{})
	r.paths[keyIntent] = [][]string{{keyCode}}
	old := &CSVTerms{Command: CSVCommand{Action: "PROPOSE", AnalysisID: r.draft.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: r.draft.Revision, Reading: r.reading(0)},
		Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE", Intent: "before", Serial: 4, Attempts: 5, Started: time.Now().UTC().Add(-time.Minute), RowClass: r.draft.RowClass.ClassRef, Limit: 100}
	r.draft.Terms = old
	r.propose(r.reading(3))
	if r.draft.Terms.Serial != 4 {
		t.Fatal("the question was lost")
	}
	r.search()
	if !slices.Equal(r.asked, []string{keyIntent}) {
		t.Fatal(r.asked)
	}
	r.proposed(r.resume())
	if j := r.draft.Terms; j.Serial != 5 || j.Attempts != 5 || !j.Started.Equal(old.Started) || j.PriorIntents[old.Command.CommandKey] != "before" {
		t.Fatal("the journal was not inherited", j.Serial, j.Attempts, j.PriorIntents)
	}
}

// Onboarding sent the proposal back and the person chose the other column.
func TestKeyIsSearchedAfterARefusal(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{})
	r.paths[keyIntent] = [][]string{{keyCode}}
	reading := r.reading(0)
	r.rev = &CSVRevision{State: CSVRefused, Revision: 1, OwnerVersion: 2, CommandKey: uuid.NewString(), Reading: &reading, Reasons: []string{keyRepeats}, KeyAsked: []string{"before"},
		KeyReturn: &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: r.items[0].Name, Better: r.items[3].Name, Rows: 4, BetterRows: 4, Entered: 1, Groups: []int{0}}}}}
	r.rev.KeyBinding = r.rev.returnBinding()
	r.draft.CSVState = r.rev.State
	r.propose(r.reading(3))
	r.search()
	if !slices.Equal(r.asked, []string{keyIntent}) {
		t.Fatal(r.asked)
	}
	r.proposed(r.resume())
}

// The person changed the key and kept the linked object. The command key says
// so, on the draft of that moment: the search does not ask again.
func TestAnsweredQuestionsStayAnsweredAfterTheSearch(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	reading := r.reading(0)
	r.rev = &CSVRevision{State: CSVRefused, Revision: 1, OwnerVersion: 2, CommandKey: uuid.NewString(), Reading: &reading, Reasons: []string{keyRepeats},
		KeyReturn: &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: r.items[0].Name, Better: r.items[3].Name, Rows: 4, BetterRows: 4, Entered: 1, Groups: []int{0}}}, Links: []orchestration.LinkCount{{Key: []string{r.items[1].Name}, Rows: 1}}}}
	r.rev.KeyBinding = r.rev.returnBinding()
	r.draft.CSVState = r.rev.State
	cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: r.draft.AnalysisID, ExpectedRevision: r.draft.Revision, Reading: r.reading(3)}
	cmd.CommandKey = r.rev.KeyChoice(cmd.AnalysisID, cmd.ExpectedRevision, "KEYS")
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal("the key is not searched", err)
	}
	r.restart()
	r.search()
	r.proposed(r.resume())
}

// The key itself was sent back and the wider search of its title found nothing.
// What it is for has never been asked. A column that nobody opened stays shut.
func TestKeySentBackIsSearched(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{"c3": {{keyOther}}, keyIntent: {{keyOther}, {keyCode}}})
	r.sentBack(3, false, 3)
	p := r.draft.RowClass.Pipeline
	if _, done, err := p.reopenMeanings(r.items, r.rev); done || err != nil {
		t.Fatal("not reopened", err)
	}
	p.Columns[3].Stage, p.Stage = 8, 8
	if err := r.step(r.reading(0)); err == nil || errors.Is(err, ErrCSVKeySearch) {
		t.Fatal("a column that nobody opened", err)
	}
	r.propose(r.reading(3))
	r.search()
	fits := r.draft.RowClass.Pipeline.Columns[3].Fits
	if !slices.Equal(r.asked, []string{keyIntent}) || len(fits) != 1 || fits[0].Candidate.TermRef != keyCode {
		t.Fatal(r.asked, fits)
	}
	// Reading again never starts the search of the title from the beginning.
	if r.search(); len(r.asked) != 1 || r.draft.RowClass.Pipeline.Columns[3].Stage != 8 {
		t.Fatal("searched again", r.asked)
	}
	r.proposed(r.resume())
}

// A sent proposal moves to a new catalog in its own way. The search gives the
// plan back instead of waiting for a move that cannot happen here.
func TestKeySearchLeavesANewCatalogToThePlan(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{"c3": {{keyOther}}, keyIntent: {{keyCode}}})
	r.sentBack(3, true, 1)
	cmd := r.propose(r.reading(0))
	r.catalog = uuid.NewString()
	r.draft.RowClass.Pipeline.Journal.CatalogChanged = true
	r.search()
	if p := r.draft.RowClass.Pipeline; p.Pending() || p.Plan == nil || p.Plan.Command.CommandKey != cmd.CommandKey || len(r.asked) != 0 {
		t.Fatal("the plan is lost", p.Plan, r.asked)
	}
	var key *CSVKeyPropertyError
	if got, err := r.resume(); got == nil || !errors.As(err, &key) {
		t.Fatal(err)
	}
}

// Once the draft has moved on, the old command is out of date like any other.
func TestKeyPlanOfAnotherDraftIsNoWait(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	cmd := r.propose(r.reading(3))
	r.search()
	r.draft.Revision++
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
}
