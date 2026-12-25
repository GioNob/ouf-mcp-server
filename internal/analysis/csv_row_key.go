package analysis

import "errors"

// ErrCSVRowKey is a row key that the counts of the whole file already refute.
// The file has not changed: only another key can help.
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
	Unique []CSVColumnRef
}

// rowKeyFault checks only what the counts prove. They cover the whole file, so
// a conditional group is left to Semantic, and so is a joint key whose
// columns could still tell the rows apart together.
func (s csvSource) rowKeyFault(groups []CSVGroup, key []string) rowKeyFault {
	if len(groups) > 1 || len(groups) == 1 && (len(groups[0].When) != 0 || groups[0].Action == "EXCLUDE") || len(key) == 0 {
		return 0
	}
	unique, pairs := false, int64(1)
	for _, name := range key {
		col, ok := s.Observed.Columns[name]
		if !ok {
			return 0
		}
		if col.NullCount != 0 {
			return RowKeyMissing
		}
		unique = unique || col.DistinctCount == s.Observed.RowCount
		if pairs < s.Observed.RowCount {
			pairs *= min(col.DistinctCount, s.Observed.RowCount)
		}
	}
	switch {
	case unique && len(key) > 1:
		return RowKeyRedundant
	case !unique && (len(key) == 1 || pairs < s.Observed.RowCount):
		return RowKeyRepeats
	}
	return 0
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
		if src.rowKeyFault(nil, []string{item.Name}) == 0 {
			row.Unique = append(row.Unique, CSVColumnRef{Ordinal: item.Ordinal, Name: item.Name})
		}
	}
	e := &CSVKeyPropertyError{Cause: ErrCSVRowKey, RowKey: row, Combinable: d.Start.CSV.combinable(src, items)}
	e.otherKey(d, items, r, prev, -1)
	return e
}
