package analysis

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// authorityFault answers every question about the permissions with one error.
type authorityFault struct{ err error }

func (a authorityFault) Authorize(context.Context, orchestration.AuthorizationRequest) (orchestration.AuthorizationDecision, error) {
	return orchestration.AuthorizationDecision{}, a.err
}

func (r *keyRun) numbers(answered bool) *CSVCommand {
	reading := r.reading()
	reading.RowNumbers = true
	cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: r.draft.AnalysisID, ExpectedRevision: r.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
	if answered {
		cmd.CommandKey = cmd.NoCodeConfirmation()
	}
	return cmd
}

type interruptedReplacement struct{ pipelineStore }

func (s interruptedReplacement) SaveCSVMeanings(context.Context, Scope, string, TableDraft, []int) error {
	return errLiveCrash
}

func TestNoConfirmationBeforeReplacement(t *testing.T) {
	r := newKeyRun(t, 5, map[string][][]string{keyIntent: {{keyCode}}})
	r.propose(r.reading(3))
	before, confirmed := Digest(r.draft), r.draft.ConfirmedKey
	r.c.Store = interruptedReplacement{r.pipelineStore}
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, r.numbers(true)); !errors.Is(err, errLiveCrash) {
		t.Fatal(err)
	}
	if !sameAnswer(confirmed, r.draft.ConfirmedKey) || Digest(r.draft) != before {
		t.Fatal("draft changed before replacement committed", r.draft.ConfirmedKey)
	}
}

// A list without a code replaces the plan whose key is searched. The process
// stops right after: the next read finds the new command, never an empty draft.
func TestReplacedPlanSurvivesAnInterruption(t *testing.T) {
	for name, answered := range map[string]bool{"to ask": false, "already answered": true} {
		t.Run(name, func(t *testing.T) {
			r := newKeyRun(t, 5, map[string][][]string{keyIntent: {{keyCode}}, "c4": {{keyValue}}})
			first := r.propose(r.reading(3))
			cmd := r.numbers(answered)
			r.interrupt = true
			_, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd)
			if err == nil {
				t.Fatal("not interrupted")
			}
			r.interrupt = false
			r.restart()
			if sameAnswer(r.draft.ConfirmedKey, noCode()) != answered {
				t.Fatal("confirmation and plan disagree")
			}
			// The agent did not hear the answer and sends the same command.
			if _, err = r.c.CSVStep(r.ctx(), r.i, r.draft.Start, cmd); !errors.Is(err, ErrCSVKeySearch) {
				t.Fatal("the same command is not awaited", err)
			}
			got, err := r.resume()
			if got == nil || got.CommandKey != cmd.CommandKey || !got.Reading.RowNumbers {
				t.Fatal("the new command is lost", got, err)
			}
			if !answered {
				var stop *CSVKeyPropertyError
				if !errors.As(err, &stop) || stop.RowKey == nil || !stop.RowKey.Question.NoCode || stop.Revision != r.draft.Revision {
					t.Fatal("the question is lost", err)
				}
				if again, err := r.resume(); again != nil || err != nil {
					t.Fatal("asked twice", err)
				}
				return
			}
			if err != nil || r.draft.Terms == nil || r.draft.Terms.Command.CommandKey != cmd.CommandKey || r.draft.Terms.Command.CommandKey == first.CommandKey {
				t.Fatal("not proposed", err)
			}
			if r.c.ResumeCSVPlan(r.draft) != nil {
				t.Fatal("still waiting after its journal")
			}
		})
	}
}

// A reader has the first plan in its hands while another takes its place.
func TestLateReaderLeavesTheNewerPlan(t *testing.T) {
	r := newKeyRun(t, 5, map[string][][]string{keyIntent: {{keyCode}}})
	r.propose(r.reading(3))
	r.search()
	late := r.c.ResumeCSVPlan(r.draft)
	newer := *r.draft.RowClass.Pipeline
	plan := *newer.Plan
	plan.Command.CommandKey, plan.Revision = uuid.NewString(), r.draft.Revision+1
	newer.Plan = &plan
	r.draft.RowClass.Pipeline = &newer
	r.draft.Revision++
	if _, err := r.c.CSVStep(r.ctx(), r.i, r.draft.Start, late); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if got := r.c.ResumeCSVPlan(r.draft); got == nil || got.CommandKey != plan.Command.CommandKey {
		t.Fatal("the newer plan was taken away")
	}
}

// One rule for every fault: a service that does not answer keeps the plan,
// whatever the optional parts of the installation; a refusal takes it away.
func TestPlanAndTheFaultsOfTheAuthority(t *testing.T) {
	for _, codelist := range []string{"", "true"} {
		t.Setenv(manifest.CodelistSetting, codelist)
		for name, c := range map[string]struct {
			err  error
			kept bool
		}{
			"unavailable":  {&orchestration.AuthorityUnavailable{RetryAfter: "30"}, true},
			"policy":       {orchestration.ErrPolicyUnavailable, true},
			"unreachable":  {&net.OpError{Op: "dial", Err: errors.New("refused")}, true},
			"late":         {context.DeadlineExceeded, true},
			"denied":       {errors.New("authorization service denied request"), false},
			"unauthorized": {orchestration.ErrUnauthorized, false},
		} {
			r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
			r.propose(r.reading(3))
			r.search()
			service := *r.c.Service
			service.Auth = authorityFault{c.err}
			ready := r.c
			r.c.Service = &service
			if cmd, err := r.resume(); cmd == nil || err == nil {
				t.Fatal(name, "no fault", err)
			} else if wait := orchestration.DecisionFromError(err).Action() == orchestration.Wait; wait != c.kept {
				t.Error(codelist, name, "the chat waits:", wait, err)
			}
			if kept := r.draft.RowClass.Pipeline.Plan != nil; kept != c.kept {
				t.Error(codelist, name, "plan kept:", kept)
			}
			if r.c = ready; c.kept {
				r.proposed(r.resume())
			}
		}
	}
}
