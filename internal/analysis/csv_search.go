package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Only the first batch of ordinals travels in next. Individual histories
// and remaining budgets travel with the corresponding draft items.
type CSVSearchSummary struct {
	// The final page also needs the structural offers from earlier pages.
	VocabularyOffers []CSVVocabularyOffer `json:"-"`
	OpenCount        int
	Open             []int
	HasProperty      bool
	Missing          []string
}

type CSVVocabularyOffer struct {
	Name      string
	Schemes   []CodelistScheme
	Truncated bool
}

func (s *CSVSearchSummary) Observe(b *CSVBinding, ordinal int, name string, disposition TableDisposition, remaining int) {
	if b.role(disposition, CSVField{}).hasProperty() {
		s.HasProperty = true
		if c := disposition.Preferred; c.requiresCodelist() && c.Codelist.Hypothesis() {
			s.VocabularyOffers = append(s.VocabularyOffers, CSVVocabularyOffer{Name: name, Schemes: c.Codelist.Schemes, Truncated: c.Codelist.Truncated})
		}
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
	if d.ReviewScope != nil && !d.ReviewScope.grain {
		return ""
	}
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
	if d.ReviewScope != nil && !d.ReviewScope.grain {
		return false
	}
	return manifest.CSVMissingTermsEnabled() && d.Start.CSV != nil && (d.Phase == "CLASS_CHOICE" || d.Phase == "DRAFT") &&
		!d.AdoptionPending && (d.Terms == nil || !d.Terms.Active()) && (d.CSVState == "" || CSVEditable(d.CSVState))
}

func (d TableDraft) CSVSearchOptions() CSVSearchSummary {
	search := d.CSVPrevious
	search.VocabularyOffers = slices.Clip(search.VocabularyOffers)
	for _, item := range d.Items {
		search.Observe(d.Start.CSV, item.Ordinal, item.Name, item.Disposition, item.RemainingAttempts)
	}
	if d.ReviewScope != nil {
		search.Open = slices.DeleteFunc(slices.Clone(search.Open), func(n int) bool { return !d.ReviewScope.allows(n) })
	}
	return search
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

type csvRowRangeStore interface {
	SaveCSVRowRanges(context.Context, Scope, string, TableDraft) error
}

// CheckCSVRowRanges uses only the delegation of the current reader.
func (c Coordinator) CheckCSVRowRanges(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (TableDraft, error) {
	row := d.RowClass
	if !liveCSV(d.Start.CSV) || d.Start.MandateOver(time.Now()) || d.Phase != "CLASS_CHOICE" || row.RangesChecked || len(row.Candidates) == 0 || !slices.Contains(i.Scopes, "ouf.semantic.search") {
		return d, nil
	}
	store, ok := c.Store.(csvRowRangeStore)
	if !ok || c.Service == nil {
		return d, ErrUnavailable
	}
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
	now := time.Now()
	if r := row.ClassRetry; r != nil {
		again := *r
		again.reopen(now, d.Start)
		row.ClassRetry = &again
		if again.Stop != "" || now.Before(again.Due) {
			return d, nil
		}
	}
	if row.Probed == nil {
		row.Probed = map[string]bool{}
	}
	kept := make([]TableClassCandidate, 0, len(row.Candidates))
	for _, candidate := range row.Candidates {
		ref := candidate.ClassRef
		// Several columns can describe the same linked object. Only a
		// class hint or an existing choice bypasses the domain check.
		if ref != row.ClassRef && !candidate.namedBy(row.Hint) && !candidate.hasClassHint() {
			if keep, ok := row.Probed[ref]; ok {
				if keep {
					kept = append(kept, candidate)
				}
				continue
			}
			probe := csvCatalogProbe{Query: csvCatalogQuery(ref), Range: ref}
			terms, err := w.csvSearchCatalog(ctx, i, sum, d, probe.arguments(), "")
			if err != nil {
				dec := mandateDecision(err)
				if dec.Action() != orchestration.Wait && dec.Action() != orchestration.Retry && err != ErrUnavailable {
					return d, err
				}
				if row.ClassRetry == nil {
					row.ClassRetry = &CSVMeaningRetry{Started: now, Deadline: minTime(now.Add(batchBudget), time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs))}
				}
				row.ClassRetry.pause(dec)
				d.RowClass = row
				if e := store.SaveCSVRowRanges(ctx, IdentityScope(i), sum, d); e != nil {
					return d, e
				}
				d.Revision++
				return d, nil
			}
			row.Probed[ref] = true
			if slices.ContainsFunc(terms, func(t csvCatalogTerm) bool {
				return t.relation() && slices.Contains(t.Definition.RangeRefs, ref) &&
					slices.ContainsFunc(row.Candidates, func(source TableClassCandidate) bool {
						return source.ClassRef != ref && slices.Contains(t.Definition.DomainRefs, source.ClassRef)
					})
			}) {
				row.Probed[ref] = false
				continue
			}
		}
		kept = append(kept, candidate)
	}
	row.Candidates, row.RangesChecked = kept, true
	row.ClassRetry, row.Probed = nil, nil
	row.stageClasses()
	if !slices.ContainsFunc(kept, func(c TableClassCandidate) bool { return c.ClassRef == row.RecommendedRef }) {
		row.RecommendedRef = ""
	}
	next := d
	next.RowClass = row
	if err := store.SaveCSVRowRanges(ctx, IdentityScope(i), sum, next); err != nil {
		return d, err
	}
	next.Revision++
	return next, nil
}

func (c TableClassCandidate) hasClassHint() bool {
	return slices.ContainsFunc(c.Evidence, func(raw json.RawMessage) bool {
		var e struct{ Code string }
		return json.Unmarshal(raw, &e) == nil && e.Code == "HINT_CLASS_LABEL"
	})
}

func (c TableClassCandidate) describesCSVRow(hint string) bool {
	if hint == "" || c.namedBy(hint) || c.hasClassHint() {
		return true
	}
	var column *int
	for _, raw := range c.Evidence {
		var e struct {
			Ordinal *int
		}
		if json.Unmarshal(raw, &e) != nil {
			continue
		}
		if e.Ordinal != nil && column != nil && *e.Ordinal != *column {
			return true
		}
		if e.Ordinal != nil {
			column = e.Ordinal
		}
	}
	return column == nil
}

const CSVUnmatchedReason = "Non ho trovato una proprietà adatta. I dati restano nel file."

func (s TableWorkState) csvRepeated(text string) bool {
	term := NormalizeBatchIntent(text)
	return slices.ContainsFunc(s.SearchedIntents, func(previous string) bool {
		return strings.EqualFold(NormalizeBatchIntent(previous), term)
	})
}

// Old checkpoints with a completed published search can recover its intent.
func (s TableWorkState) CSVHistory(name string) []string {
	history := slices.Clone(s.SearchedIntents)
	if s.SearchCatalog == "" && s.PublishedSearch {
		intent := s.Intent
		if intent == "" {
			intent = ColumnIntent(name)
		}
		if intent = NormalizeBatchIntent(intent); intent != "" && !s.csvRepeated(intent) {
			history = append(history, intent)
		}
	}
	return history
}

// Preserve negative detail evidence when a column command replaces the terms journal.
func (s TableWorkState) WithCSVExclusions(pin CSVPin, j *CSVTerms) TableWorkState {
	if j == nil || j.Unverifiable == "" || j.Pin != nil && j.Pin.SearchVersion() != pin.SearchVersion() {
		return s
	}
	if s.SearchCatalog == "" {
		s.SearchedIntents = s.CSVHistory("")
		s.SearchCatalog = pin.SearchVersion()
	}
	s = s.onCSVCatalog(pin)
	if !s.excludesCSVTerm(j.Unverifiable) {
		s.UnverifiableTerms = append(slices.Clone(s.UnverifiableTerms), j.Unverifiable)
	}
	return s
}

func (s TableWorkState) excludesCSVTerm(id string) bool {
	return slices.Contains(s.UnverifiableTerms, id)
}

// LinkedSearchClass binds a new lexical search to the final node of the
// current plan. A hit is still subject to the normal path assessment.
func (d TableDraft) LinkedSearchClass(name string) string {
	j := d.Terms
	if j == nil || j.Command.ExpectedRevision != d.Revision || j.Reason != "NO_FIT_CANDIDATE" || j.SearchExhausted() {
		return ""
	}
	r := j.Command.Reading
	f := r.Fields[name]
	if f.Target != nil || f.Node == "" || f.Node == "record" || f.Node == "dataset" {
		return ""
	}
	model, err := r.catalogModel(d.RowClass.ClassRef)
	if err == nil {
		if path := model.Paths[f.Node]; len(path) > 0 {
			if class, _ := path[len(path)-1]["classIri"].(string); csvRowClass(class) {
				return class
			}
		}
	}
	return ""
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
			Stage: BatchPublished, Intent: term, SearchedIntents: s.SearchedIntents,
			RejectedMeanings:  s.RejectedMeanings,
			UnverifiableTerms: s.UnverifiableTerms,
			Attempts:          s.Attempts, Started: s.Started, Reformulations: s.Reformulations + 1, SearchCatalog: s.SearchCatalog,
		}
	}
	return s
}

func (pin CSVPin) SearchVersion() string {
	return Digest([]string{pin.Generation, pin.Catalog.PublicationSetID})
}

func (s TableWorkState) onCSVCatalog(pin CSVPin) TableWorkState {
	version := pin.SearchVersion()
	if s.SearchCatalog != version {
		s.UnverifiableTerms = nil
		s.SearchedIntents = nil
		s.PublishedSearch = false
	}
	s.SearchCatalog = version
	return s
}

// combinable reports whether a joint key can exist at all. It is a necessary
// condition on marginal counts. The profile still has to prove uniqueness.
func (b CSVBinding) combinable(src csvSource, items []TableReviewItem) bool {
	usable, pairs := 0, int64(1)
	for _, item := range items {
		disp, _ := b.csvColumn(item.Disposition)
		if src.Keys != nil {
			if b.role(item.Disposition, CSVField{}).hasProperty() && disp.Kind != "CODELIST" {
				usable++
			}
			continue
		}
		col := src.Observed.Columns[item.Name]
		if !b.role(item.Disposition, CSVField{}).hasProperty() || disp.Kind == "CODELIST" || col.NullCount != 0 || col.DistinctCount < 2 {
			continue
		}
		usable++
		if pairs < src.Observed.RowCount {
			pairs *= min(col.DistinctCount, src.Observed.RowCount)
		}
	}
	return usable > 1 && (src.Keys != nil || pairs >= src.Observed.RowCount)
}

// Searchable matches the dispositions that REFORMULATE can improve.
func (b *CSVBinding) Searchable(d TableDisposition) bool {
	if d.Kind != "OPEN" && d.Kind != "CANDIDATE" {
		return false
	}
	return b.role(d, CSVField{}) == csvNoProperty
}
