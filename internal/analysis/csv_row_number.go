package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A list without a code is loaded all the same: OUF numbers its rows (D-210).
// The agent asks for it with rowNumbers, and the person confirms once:
//
//	rowNumbers -not confirmed-> the question, with the column nearest to a code
//	rowNumbers -confirmed-----> proposed with empty keys, never asked again
//	the person names a code---> an ordinary key; its missing or repeated values
//	                            stay in quarantine
//
// The answer is saved in the draft of the person as a key without columns. A
// key that is only missing is nil, and stays an error.

// The owner uses the same codes for the same faults. The agent corrects them.
var (
	ErrRowNumberMixed = errors.New("CSV_ROW_NUMBER_MIXED")
	ErrRowNumberUsage = errors.New("CSV_ROW_NUMBER_USAGE")
)

// noCode is the key of a list without a code.
func noCode() []string { return []string{} }

// NoCodeConfirmation is the key of the person's answer that the list has none.
func (cmd CSVCommand) NoCodeConfirmation() string { return cmd.KeyConfirmation(noCode()) }

// numberedRows tells whether OUF numbers the rows of a plan: every group that
// enters has a key, and it is empty.
func numberedRows(groups []CSVGroup) bool {
	numbered := false
	for _, g := range groups {
		if g.Action == "EXCLUDE" {
			continue
		}
		if g.Key == nil || len(g.Key) != 0 {
			return false
		}
		numbered = true
	}
	return numbered
}

func withoutKeys(groups []CSVGroup) []CSVGroup {
	out := slices.Clone(groups)
	for n := range out {
		if out[n].Action != "EXCLUDE" {
			out[n].Key = noCode()
		}
	}
	return out
}

// numbered reads the proposal that the owner received, not the switch of now.
func (r CSVRevision) numbered() bool {
	var basis struct {
		Plan struct{ Groups []CSVGroup }
	}
	return json.Unmarshal(r.Basis, &basis) == nil && numberedRows(basis.Plan.Groups)
}

// numbersFault finds the uses that a row without a code cannot have.
func (r CSVReading) numbersFault() error {
	if !r.RowNumbers {
		return nil
	}
	if len(r.Key) > 0 || slices.ContainsFunc(r.Groups, func(g CSVGroup) bool { return len(g.Key) > 0 }) {
		return ErrRowNumberMixed
	}
	if r.hasLocalChoice() {
		return ErrRowNumberUsage
	}
	var nodes []struct {
		Path []struct{ RecordGroup string }
	}
	if len(r.Nodes) > 0 && json.Unmarshal(r.Nodes, &nodes) != nil {
		return ErrInvalid
	}
	for _, node := range nodes {
		for _, step := range node.Path {
			if step.RecordGroup != "" {
				return ErrRowNumberUsage
			}
		}
	}
	return nil
}

func (cmd CSVCommand) numbersFault() error {
	if cmd.Reading.RowNumbers && cmd.Action == manifest.CSVProposeLocal {
		return ErrRowNumberUsage
	}
	return cmd.Reading.numbersFault()
}

// describesRow tells whether a property says something of the row itself, and
// not only of an object linked to it. The identifier of a list does not.
func describesRow(leaves []csvObject) bool {
	return slices.ContainsFunc(leaves, func(leaf csvObject) bool {
		target, _ := leaf["target"].(csvObject)
		if leaf["action"] != "INCLUDE" || target["node"] != "record" {
			return false
		}
		raw, _ := json.Marshal(leaf["nativeList"])
		return previewObject(raw)["kind"] != "LIST"
	})
}

// A technical candidate cannot establish that the source assigns a code.
func (s csvSource) codeQuestion(items []TableReviewItem) *CSVRowKey {
	if s.Keys != nil {
		q := &CSVKeyQuestion{NoCode: true, Decision: "UNKNOWN"}
		for _, item := range items {
			if item.Disposition.Kind != "EXCLUDE" && s.unique(item.Name) {
				q.Decision, q.Other = "COMPLETE_UNIQUE", item.Name
				break
			}
		}
		return &CSVRowKey{Question: q}
	}
	q := &CSVKeyQuestion{Rows: s.Observed.RowCount, NoCode: true}
	for _, item := range items {
		if n := s.Observed.Columns[item.Name].DistinctCount; n > max(q.OtherDistinct, 1) {
			q.Other, q.OtherDistinct = item.Name, n
		}
	}
	return &CSVRowKey{Question: q}
}

// numberRows settles a plan that asks for the numbers before any other check
// of it, so that the person is asked first and only once.
func (d TableDraft) numberRows(items []TableReviewItem, reading CSVReading, prev *CSVRevision) error {
	if !reading.RowNumbers {
		return nil
	}
	if question := d.confirmKey(items, reading, prev); question != nil {
		question.Revision = d.Revision
		return question
	}
	return nil
}

// replacesKeySearch tells whether a command takes the place of the plan whose
// key is being searched: a list without a code has nothing to search.
func (d TableDraft) replacesKeySearch(items []TableReviewItem, cmd *CSVCommand) bool {
	return cmd.Reading.RowNumbers && cmd.ExpectedRevision == d.Revision && d.RowClass.Pipeline.searchingKey() &&
		!slices.ContainsFunc(items, func(item TableReviewItem) bool { return item.Disposition.ReasonCode == CSVLocalMiss })
}

type CSVPlanReplacement struct {
	Before       CSVPlanRef
	ConfirmedKey []string
}

// replaceKeyPlan puts a list without a code in the place of the plan that
// waits. The new command is ready at once, in the same save: a process that
// stops here loses neither the list nor its question. The interrupted search
// does not count: a later plan with that key can still ask for it.
func (c Coordinator) replaceKeyPlan(ctx context.Context, scope Scope, sum string, d *TableDraft, plan csvKeyPlan, key []string) (*CSVPlanRef, error) {
	p := d.RowClass.Pipeline
	if !plan.Command.Reading.RowNumbers || p == nil || p.Plan == nil || p.Plan.Command.CommandKey == plan.Command.CommandKey ||
		!p.searchingKey() && p.Plan.Revision != d.Revision {
		return nil, nil
	}
	save, ok := c.Store.(csvMeaningStore)
	if !ok {
		return nil, ErrScope
	}
	next := *p
	if p.searchingKey() {
		next.Columns = maps.Clone(p.Columns)
		for _, n := range p.Plan.Columns {
			if s := p.Columns[n]; s != nil && s.Stage != 8 {
				column := *s
				next.Columns[n] = &column
			}
		}
		next.endKeySearch("")
		for _, n := range p.Plan.Columns {
			if s := p.Columns[n]; s != nil && s.Stage != 8 {
				next.Columns[n].KeyFor = ""
			}
		}
	}
	plan.Revision = d.Revision + 1
	next.Plan = &plan
	write := *d
	write.RowClass.Pipeline, write.Items = &next, nil
	write.CSVReplacement = &CSVPlanReplacement{
		Before:       CSVPlanRef{d.AnalysisID, p.Plan.Command.CommandKey, p.Plan.Revision},
		ConfirmedKey: key,
	}
	if err := save.SaveCSVMeanings(ctx, scope, sum, write, nil); err != nil {
		return nil, err
	}
	d.RowClass.Pipeline, d.Items = &next, nil
	if key != nil {
		d.ConfirmedKey = key
	}
	d.Revision++
	return &CSVPlanRef{d.AnalysisID, plan.Command.CommandKey, d.Revision}, nil
}

// CSVPlanDetails uses only the saved plan of this person and practice.
func (c Coordinator) CSVPlanDetails(ctx context.Context, i orchestration.Identity, practice, source string, state *CSVPracticeState, body []byte) error {
	if practice == "" || source == "" {
		return nil
	}
	s, r, err := c.csvSaved(ctx, i, practice, source)
	if passingFault(ctx, err) {
		return err
	}
	if err == nil {
		state.Numbered = manifest.CSVRowNumberEnabled() && r.numbered()
		state.bindColumns(r, practice, body, s.CSV.snapshot().Projection.Header)
	}
	return nil
}
