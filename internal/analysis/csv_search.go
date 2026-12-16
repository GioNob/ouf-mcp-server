package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Only the first batch of ordinals travels in next. Individual histories
// and remaining budgets travel with the corresponding draft items.
type CSVSearchSummary struct {
	OpenCount   int
	Open        []int
	HasProperty bool
	Missing     []string
}

func (s *CSVSearchSummary) Observe(b *CSVBinding, ordinal int, name string, disposition TableDisposition, remaining int) {
	if b.role(disposition, CSVField{}).hasProperty() {
		s.HasProperty = true
	} else if b.Searchable(disposition) {
		s.OpenCount++
		if len(s.Missing) < 6 {
			s.Missing = append(s.Missing, name)
		}
		if remaining > 0 && len(s.Open) < BatchMaxItems {
			s.Open = append(s.Open, ordinal)
		}
	}
}

func (d TableDraft) CSVAlternativeClass() string {
	for _, c := range d.RowClass.Candidates {
		if c.ClassRef != d.RowClass.ClassRef && !slices.Contains(d.RowClass.TriedClasses, c.ClassRef) && d.Start.CSV.UsableClass(c) {
			return c.ClassRef
		}
	}
	return ""
}

// CSVClassSearch reports whether ABSTAIN with a reason can repeat the class
// search now. It mirrors the checks of ApplyTableCommand, so that next never
// offers a command that the locked draft would refuse.
func (d TableDraft) CSVClassSearch() bool {
	return manifest.CSVMissingTermsEnabled() && d.Start.CSV != nil && (d.Phase == "CLASS_CHOICE" || d.Phase == "DRAFT") &&
		!d.AdoptionPending && (d.Terms == nil || !d.Terms.Active()) && (d.CSVState == "" || CSVEditable(d.CSVState))
}

// The class with this name is already offered. Without it the search may run
// again: only the owner knows whether the catalog has changed since.
func (r TableRowClass) Repeated(hint string) bool {
	return r.HintExact && strings.EqualFold(NormalizeBatchIntent(r.Hint), NormalizeBatchIntent(hint))
}

// Semantic marks the class whose name or IRI is exactly the hint. The offer
// can also show it by itself, for an owner that does not mark it yet.
func (c TableClassCandidate) namedBy(hint string) bool {
	compact := func(s string) string {
		return strings.ToLower(strings.NewReplacer(" ", "", "_", "", "-", "", ".", "").Replace(s))
	}
	local := c.ClassRef[strings.LastIndexAny(c.ClassRef, "/#:")+1:]
	if name := compact(hint); name != "" && (name == compact(c.ClassRef) || name == compact(local) || name == compact(c.Meaning())) {
		return true
	}
	return slices.ContainsFunc(c.Evidence, func(raw json.RawMessage) bool {
		var e struct {
			Code    string
			Details struct{ Match string }
		}
		return json.Unmarshal(raw, &e) == nil && e.Code == "HINT_CLASS_LABEL" && e.Details.Match == "EXACT"
	})
}

const CSVUnmatchedReason = "Non ho trovato una proprietà adatta. I dati restano nel file."

func (s TableWorkState) csvRepeated(text string) bool {
	term := NormalizeBatchIntent(text)
	return strings.EqualFold(NormalizeBatchIntent(s.Intent), term) || slices.ContainsFunc(s.SearchedIntents, func(previous string) bool {
		return strings.EqualFold(NormalizeBatchIntent(previous), term)
	})
}

// An older checkpoint may only have the initial header and the last query.
func (s TableWorkState) CSVHistory(name string) []string {
	history := slices.Clone(s.SearchedIntents)
	if len(history) == 0 {
		if first := ColumnIntent(name); first != "" {
			history = append(history, first)
		}
	}
	if s.Intent != "" && !slices.ContainsFunc(history, func(term string) bool {
		return strings.EqualFold(NormalizeBatchIntent(term), NormalizeBatchIntent(s.Intent))
	}) {
		history = append(history, NormalizeBatchIntent(s.Intent))
	}
	return history
}

// Executed under the draft revision lock. A new term must search the
// published catalogue again before falling back to remote discovery.
func (s TableWorkState) CSVReformulate(name, intent string, now time.Time, outcome *TableChangeOutcome) TableWorkState {
	s.SearchedIntents = s.CSVHistory(name)
	term := NormalizeBatchIntent(intent)
	if term != "" && s.csvRepeated(term) {
		outcome.Status, outcome.ReasonCode, outcome.SearchedIntents = "REJECTED", "CSV_SEARCH_REPEATED", s.SearchedIntents
	} else if !s.CanReformulate(intent, now) {
		outcome.Status, outcome.ReasonCode = "REJECTED", "TABLE_REFORMULATION_UNAVAILABLE"
	} else {
		return TableWorkState{
			Stage: BatchPublished, Intent: term, SearchedIntents: append(s.SearchedIntents, term),
			Attempts: s.Attempts, Started: s.Started, Reformulations: s.Reformulations + 1,
		}
	}
	return s
}

// combinable reports whether a joint key can exist at all. It is a necessary
// condition on marginal counts. The profile still has to prove uniqueness.
func (b CSVBinding) combinable(src csvSource, items []TableReviewItem) bool {
	usable, pairs := 0, int64(1)
	for _, item := range items {
		disp, _ := b.csvColumn(item.Disposition)
		col := src.Observed.Columns[item.Name]
		if !b.role(item.Disposition, CSVField{}).hasProperty() || disp.Kind == "CODELIST" || col.NullCount != 0 || col.DistinctCount < 2 {
			continue
		}
		usable++
		if pairs < src.Observed.RowCount {
			pairs *= min(col.DistinctCount, src.Observed.RowCount)
		}
	}
	return usable > 1 && pairs >= src.Observed.RowCount
}

// Searchable matches the dispositions that REFORMULATE can improve.
func (b *CSVBinding) Searchable(d TableDisposition) bool {
	if d.Kind != "OPEN" && d.Kind != "CANDIDATE" {
		return false
	}
	return b.role(d, CSVField{}) == csvNoProperty
}
