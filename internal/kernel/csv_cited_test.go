package kernel

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// No plan, however wide, can hide the way out of a stopped practice.
func TestCSVWidePlanKeepsTheWayOut(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.CSVLocalKeySetting, "true")
	s, _, _, store := csvSearchFixture(t)
	start := store.draft.Start
	ref := uuid.NewString()
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: ref, AnalysisID: start.ID})
	start.Mandate = analysis.BatchMandate{StartRef: ref, Ref: view.Ref, State: view.State, Version: view.Version, Generation: view.Generation, Binding: view.MandateBinding}
	plan := func(n int) *analysis.CSVReading {
		r := &analysis.CSVReading{Grain: "Riga", Reason: strings.Repeat("&", 2048), Key: []string{"codice"}, Fields: map[string]analysis.CSVField{}}
		for i := range n {
			r.Fields[fmt.Sprintf("colonna_%d", i)] = analysis.CSVField{Reason: strings.Repeat("&", 2048)}
		}
		return r
	}
	for _, n := range []int{1, 60, analysis.CSVMaxColumns} {
		cmd := analysis.CSVCommand{AnalysisID: store.draft.AnalysisID, CommandKey: uuid.NewString(), Action: "PROPOSE", ExpectedRevision: 6, Reading: *plan(n)}
		for name, rev := range map[string]analysis.CSVRevision{
			"proposal": {State: "HELD", StoppedAt: "VERIFYING", Reasons: []string{orchestration.AttemptBudgetCode}, CommandKey: cmd.CommandKey, DraftRevision: 6, Reading: plan(n)},
			"terms":    {State: "HELD", Terms: &analysis.CSVTerms{Stage: "HELD", Reason: orchestration.AttemptBudgetCode, Command: cmd}},
			"nodes": {State: "BLOCKED", Reasons: []string{analysis.CSVNodeKeyRepeated}, Repeated: []analysis.CSVNodeKey{{Node: 1, Step: 1, Columns: []int{1}}}, Reading: plan(n),
				NodeChoices: &analysis.CSVNodeChoices{Revision: 6, ReviewID: uuid.NewString(), Separate: plan(n), Property: plan(n + 1), Exclude: []int{0, 1, 2}}},
			"keys": {State: analysis.CSVRefused, CommandKey: cmd.CommandKey, Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"}, Reading: plan(n),
				KeyReturn: &orchestration.KeyReturn{Links: []orchestration.LinkCount{{Key: []string{"via"}, Rows: 2}}, Keys: []orchestration.KeyCount{{Key: "codice", Entered: 1, Rows: 4, Better: "colonna_0", BetterRows: 4}}},
				KeyOffer:  &analysis.CSVKeyOffer{Revision: 6, Other: plan(n + 1), Optional: plan(n + 2), Both: plan(n + 3)}},
		} {
			rev.Revision, rev.Started = 1, time.Now()
			got := s.csvPage(t.Context(), start, rev, nil)
			next, _ := got.Meta[batchNextMeta].(nextstep.Object)
			options, _ := next["alternatives"].([]nextstep.Object)
			if got.IsError || len(options) == 0 || !batchFits(got.StructuredContent.(nextstep.Object), next, s.batchPageBytes()) {
				t.Fatal(name, n, "no way out", got.StructuredContent)
			}
			for _, o := range options {
				args, _ := o["arguments"].(nextstep.Object)
				if o["action"] != "CALL_TOOL" || !s.valid("source.analysis.decide", args) {
					raw, _ := json.Marshal(o)
					t.Fatal(name, n, "not callable", string(raw))
				}
			}
		}
	}
}

// The person confirms with the command that the message has offered. The public
// contract of the tool must accept its key.
func TestCSVKeyConfirmationIsCallable(t *testing.T) {
	s, _, _, store := csvSearchFixture(t)
	cmd := analysis.CSVCommand{AnalysisID: store.draft.AnalysisID, Action: "PROPOSE", ExpectedRevision: 6, Reading: analysis.CSVReading{Grain: "Riga", Reason: "Codice", Key: []string{"codice"}}}
	refused := analysis.CSVRevision{CommandKey: uuid.NewString()}
	for name, key := range map[string]string{"before the proposal": cmd.KeyConfirmation(cmd.Reading.Key), "after the counts": refused.KeyAnswer(cmd.AnalysisID, 6)} {
		if !s.valid("source.analysis.decide", nextstep.Object{"analysisId": cmd.AnalysisID, "commandKey": key, "expectedRevision": 6, "rowAction": "PROPOSE", "csvPlan": cmd.Reading}) {
			t.Error(name, "refused by the contract", key)
		}
	}
}
