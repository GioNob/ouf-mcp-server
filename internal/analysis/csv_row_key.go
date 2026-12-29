package analysis

import (
	"context"
	"errors"
	"slices"
)

// ErrCSVRowKey reports a redundant key.
var ErrCSVRowKey = errors.New("CSV_KEY_NOT_UNIQUE")

type rowKeyFault uint8

const (
	RowKeyRepeats   rowKeyFault = iota + 1 // Two or more rows share the key.
	RowKeyMissing                          // Some rows have no value.
	RowKeyRedundant                        // One column of the key is enough.
)

// CSVRowKey explains a refuted key. It names columns, never their values.
type CSVRowKey struct {
	Fault   rowKeyFault
	Columns []CSVColumnRef
	// Unique lists the columns that tell every row apart by themselves.
	Unique   []CSVColumnRef
	Question *CSVKeyQuestion
}

// rowKeyFault checks only what the counts prove. They cover the whole file, so
// a conditional group is left to Semantic, and so is a joint key whose
// columns could still tell the rows apart together.
func (s csvSource) rowKeyFault(groups []CSVGroup, key []string) rowKeyFault {
	if len(groups) > 1 || len(groups) == 1 && (len(groups[0].When) != 0 || groups[0].Action == "EXCLUDE") || len(key) == 0 {
		return 0
	}
	if s.Keys != nil {
		if len(key) > 1 {
			for _, name := range key {
				if s.unique(name) {
					return RowKeyRedundant
				}
			}
		}
		return 0
	}
	unique := false
	for _, name := range key {
		col, ok := s.Observed.Columns[name]
		if !ok || col.NullCount != 0 {
			return 0
		}
		unique = unique || col.DistinctCount == s.Observed.RowCount
	}
	if unique && len(key) > 1 {
		return RowKeyRedundant
	}
	return 0
}

// CSVKeyCounts describes the entire file, never a conditional group.
type CSVKeyCounts struct {
	Rows                   int64  `json:"rowCount"`
	Distinct               int64  `json:"distinctCount"`
	Missing                int64  `json:"nullCount"`
	ConfirmationCommandKey string `json:"confirmationCommandKey,omitempty"`
}

func (d TableDraft) ProjectKeyCounts(items []TableItem) {
	b := d.Start.CSV
	if b == nil {
		return
	}
	src := b.snapshot()
	for i, item := range items {
		if src.Keys != nil {
			items[i].KeyDecision = src.Keys[item.Name]
			items[i].KeyCounts = nil
			continue
		}
		if c, ok := src.Observed.Columns[item.Name]; ok && src.Observed.RowCount > 0 {
			counts := &CSVKeyCounts{Rows: src.Observed.RowCount, Distinct: c.DistinctCount, Missing: c.NullCount}
			if item.Disposition.Kind != "EXCLUDE" && (counts.Missing > 0 || counts.Distinct < counts.Rows) {
				counts.ConfirmationCommandKey = csvAnswerKey([]any{"CSV_COUNTED_KEY", d.AnalysisID, d.Revision, item.Name, counts.Rows, counts.Distinct, counts.Missing})
			}
			items[i].KeyCounts = counts
		}
	}
}

// CSVKeyQuestion contains profile hints only. Only Onboarding counts held rows.
type CSVKeyQuestion struct {
	Decision                               string
	Rows, Missing, Distinct, OtherDistinct int64
	Repeated                               bool
	Other                                  string
	// NoCode asks whether the list has a code at all. Other is the column
	// nearest to one, and empty when none tells two rows apart.
	NoCode bool
}

// KeyConfirmation is a replay key for the person's choice, never an approval.
// Bind it to the draft and the chosen columns, without copying cell data.
func (cmd CSVCommand) KeyConfirmation(key []string) string {
	return csvAnswerKey([]any{"CSV_KEY_CONFIRMATION", cmd.AnalysisID, cmd.ExpectedRevision, key})
}

func (r CSVReading) wholeKey() []string {
	if len(r.Groups) == 0 {
		return r.Key
	}
	if len(r.Groups) == 1 && len(r.Groups[0].When) == 0 && r.Groups[0].Action != "EXCLUDE" {
		return r.Groups[0].Key
	}
	return nil
}

// confirmedAs is the answer that a plan can confirm: its key, or the empty one
// of a list without a code. Nil has nothing to confirm.
func (r CSVReading) confirmedAs() []string {
	if r.RowNumbers {
		return noCode()
	}
	if key := r.wholeKey(); len(key) > 0 {
		return key
	}
	return nil
}

// sameAnswer never takes a missing answer for a list without a code.
func sameAnswer(a, b []string) bool { return (a == nil) == (b == nil) && slices.Equal(a, b) }

func (s csvSource) keyQuestion(items []TableReviewItem, reading CSVReading) *CSVRowKey {
	key := reading.wholeKey()
	if len(key) == 0 || len(key) > 3 || reading.hasLocalChoice() {
		return nil
	}
	if s.Keys != nil {
		if len(key) > 1 {
			return nil
		}
		code := s.Keys[key[0]]
		if code == "" {
			return nil
		}
		q := &CSVKeyQuestion{Decision: code}
		for _, item := range items {
			if item.Name != key[0] && item.Disposition.Kind != "EXCLUDE" && s.unique(item.Name) {
				q.Other = item.Name
				break
			}
		}
		return &CSVRowKey{Columns: []CSVColumnRef{{Name: key[0], Ordinal: slices.Index(s.Projection.Header, key[0])}}, Question: q}
	}
	q := &CSVKeyQuestion{Rows: s.Observed.RowCount}
	row := &CSVRowKey{Question: q}
	for i, name := range key {
		col, ok := s.Observed.Columns[name]
		if !ok || slices.Contains(key[:i], name) {
			return nil
		}
		row.Columns = append(row.Columns, CSVColumnRef{Name: name})
		if len(key) == 1 {
			q.Missing, q.Distinct = col.NullCount, col.DistinctCount
			q.Repeated = q.Distinct < q.Rows-q.Missing
			if q.Missing == 0 && !q.Repeated {
				return nil
			}
		} else if q.Other == "" || col.DistinctCount > q.OtherDistinct {
			q.Other, q.OtherDistinct = name, col.DistinctCount
		}
	}
	for _, item := range items {
		if item.Disposition.Kind == "EXCLUDE" || reading.Fields[item.Name].Target != nil {
			continue
		}
		col := s.Observed.Columns[item.Name]
		if len(key) > 1 {
			if col.DistinctCount > q.OtherDistinct {
				return nil
			}
		} else if col.DistinctCount > max(q.Distinct, q.OtherDistinct) {
			q.Other, q.OtherDistinct = item.Name, col.DistinctCount
		}
	}
	if len(key) > 1 && (q.Other == "" || s.rowKeyFault(reading.Groups, key) == RowKeyRedundant) {
		return nil
	}
	return row
}

type csvKeyStore interface {
	SaveCSVKey(context.Context, Scope, string, TableDraft) error
}

func (cmd CSVCommand) confirmation(prev *CSVRevision, d TableDraft) []string {
	key := cmd.Reading.confirmedAs()
	// Among the questions of the owner there was one about the key.
	chosen := prev != nil && prev.keyChosen(cmd) && len(prev.KeyReturn.Keys) > 0
	if key == nil || !chosen && cmd.CommandKey != cmd.KeyConfirmation(key) {
		// Only an explicit answer to the current single-column offer counts.
		if len(key) == 1 && cmd.CommandKey != "" && cmd.AnalysisID == d.AnalysisID && cmd.ExpectedRevision == d.Revision {
			item := []TableItem{{Name: key[0]}}
			d.ProjectKeyCounts(item)
			if counts := item[0].KeyCounts; counts != nil && cmd.CommandKey == counts.ConfirmationCommandKey {
				return slices.Clone(key)
			}
		}
		return nil
	}
	return slices.Clone(key)
}

// Without a replacement the answer survives even if the plan stops later.
func (c Coordinator) keepConfirmedKey(ctx context.Context, scope Scope, sum string, d *TableDraft, key []string) error {
	if key == nil || sameAnswer(d.ConfirmedKey, key) {
		return nil
	}
	store, ok := c.Store.(csvKeyStore)
	if !ok {
		return ErrScope
	}
	d.ConfirmedKey = key
	return store.SaveCSVKey(ctx, scope, sum, *d)
}

// confirmKey asks about a key that the profile does not prove. The question
// comes back only when the proposed columns change.
func (d TableDraft) confirmKey(items []TableReviewItem, reading CSVReading, prev *CSVRevision) *CSVKeyPropertyError {
	if reading.RowNumbers {
		if sameAnswer(d.ConfirmedKey, noCode()) || d.Terms != nil && d.Terms.Command.Reading.RowNumbers || prev != nil && prev.Reading != nil && prev.Reading.RowNumbers {
			return nil
		}
		return &CSVKeyPropertyError{Cause: ErrCSVRowKey, RowKey: d.Start.CSV.snapshot().codeQuestion(items)}
	}
	key := reading.wholeKey()
	if slices.Equal(d.ConfirmedKey, key) || d.Terms != nil && slices.Equal(d.Terms.Command.Reading.wholeKey(), key) || prev != nil && prev.Reading != nil && slices.Equal(prev.Reading.wholeKey(), key) {
		return nil
	}
	if row := d.Start.CSV.snapshot().keyQuestion(items, reading); row != nil {
		return &CSVKeyPropertyError{Cause: ErrCSVRowKey, RowKey: row}
	}
	return nil
}

// localKeyOpen tells whether a part of the key can still become local. The trim
// can then make a unique column repeat, so the counts do not prove that the
// other parts are useless: the person hears the offer and Semantic decides.
func (b CSVBinding) localKeyOpen(r CSVReading, items []TableReviewItem) bool {
	if !b.allowsLocal() {
		return false
	}
	_, open := r.withLocalKeys(&b, items)
	return open
}

// rowKeyError reports a refuted key when the plan arrives, before any search
// or review. A local key is private and keeps its own diagnosis.
func (d TableDraft) rowKeyError(items []TableReviewItem, r CSVReading, prev *CSVRevision) *CSVKeyPropertyError {
	if r.hasLocalChoice() {
		return nil
	}
	key := r.Key
	if len(r.Groups) == 1 {
		key = r.Groups[0].Key
	}
	src := d.Start.CSV.snapshot()
	fault := src.rowKeyFault(r.Groups, key)
	if fault == 0 {
		return nil
	}
	row := &CSVRowKey{Fault: fault}
	for _, name := range key {
		for _, item := range items {
			if item.Name == name {
				row.Columns = append(row.Columns, CSVColumnRef{Ordinal: item.Ordinal, Name: name})
			}
		}
	}
	for _, item := range items {
		if src.unique(item.Name) {
			row.Unique = append(row.Unique, CSVColumnRef{Ordinal: item.Ordinal, Name: item.Name})
		}
	}
	e := &CSVKeyPropertyError{Cause: ErrCSVRowKey, RowKey: row, Combinable: d.Start.CSV.combinable(src, items)}
	e.otherKey(d, items, r, prev, -1)
	return e
}

func (s csvSource) unique(name string) bool {
	if s.Keys != nil {
		return s.Keys[name] == "COMPLETE_UNIQUE"
	}
	c, ok := s.Observed.Columns[name]
	return ok && s.Observed.RowCount > 0 && c.NullCount == 0 && c.DistinctCount == s.Observed.RowCount
}
