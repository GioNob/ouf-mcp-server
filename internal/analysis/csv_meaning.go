package analysis

import (
	"context"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// LOOKUP is a worker checkpoint. Only a pinned full label may promote a FIT.
// A later read may complete missing labels and promote a unique match.
const (
	CSVMeaningLookup   = "CSV_MEANING_LOOKUP"
	CSVMeaningRequired = "CSV_MEANING_REQUIRED"
	CSVMeaningChosen   = "CSV_MEANING_CHOSEN"
	CSVMeaningExcluded = "CSV_MEANING_EXCLUDED"
)

type CSVMeaningText struct {
	Label      string `json:"label"`
	Definition string `json:"definition"`
	Truncated  bool   `json:"truncated,omitempty"`
}

func (s *TableWorkState) RejectMeanings(options []CSVMeaningOption) {
	for _, o := range options {
		if !slices.Contains(s.RejectedMeanings, o.TermRef) {
			s.RejectedMeanings = append(s.RejectedMeanings, o.TermRef)
		}
	}
}

type CSVMeaningOption struct {
	TermRef   string `json:"termRef"`
	AssessRef string `json:"assessRef"`
	CSVMeaningText
}

// The page may abbreviate a long assessment handle. The server resolves
// it exclusively against the offers of this column and revision.
func MeaningHandle(ref string) string {
	if len(ref) <= 96 {
		return ref
	}
	return "sha256:" + Digest(ref)
}

func (d TableDisposition) NeedsMeaning() bool {
	return d.Kind == "CANDIDATE" && (d.ReasonCode == CSVMeaningLookup || d.ReasonCode == CSVMeaningRequired)
}
func pendingMeaning(items []TableReviewItem) bool {
	return slices.ContainsFunc(items, func(i TableReviewItem) bool { return i.Disposition.NeedsMeaning() })
}

func meaningWords(s string) string {
	return strings.Join(strings.FieldsFunc(strings.ToLower(ColumnIntent(s)), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) && !unicode.IsMark(r) }), " ")
}

func (m CSVMeaningText) matches(name, original string) bool {
	label := meaningWords(m.Label)
	return !m.Truncated && label != "" && (label == meaningWords(name) || label == meaningWords(original))
}

func meaningKey(p PublishedMatch) string {
	return Digest([]string{p.SemanticID, p.RevisionID, p.SemanticVersion, p.PublicationSetID})
}

func (d *TableDraft) resolveMeanings(search func(csvObject) ([]csvCatalogTerm, error)) []int {
	// Keep only descriptions for publications actually offered. A broad
	// search must not fill the durable cache with unrelated results.
	cache := map[string]CSVMeaningText{}
	for k, v := range d.RowClass.MeaningCache {
		if v.Label != "" {
			cache[k] = v
		}
	}
	saved := d.RowClass.MeaningCache
	if saved == nil {
		saved = map[string]CSVMeaningText{}
	}
	remember := func(terms []csvCatalogTerm) {
		for _, t := range terms {
			if t.ArtifactType != "PROPERTY" || t.Status != "ACTIVE" || !d.Start.CSV.accepts(t.publication()) {
				continue
			}
			label := strings.Join(strings.Fields(t.Label["it"]), " ")
			if label == "" {
				continue
			}
			short := tablePrefix(label, 90)
			cache[meaningKey(t.publication())] = CSVMeaningText{short, tablePrefix(strings.Join(strings.Fields(t.Definition.Text), " "), 130), label != short}
		}
	}
	var changed []int
	queried := map[string]bool{}
	for n := range d.Items {
		item := &d.Items[n]
		disp := &item.Disposition
		if !disp.NeedsMeaning() || disp.Preferred == nil {
			continue
		}
		if disp.ReasonCode == CSVMeaningRequired && !slices.ContainsFunc(disp.MeaningOptions, func(o CSVMeaningOption) bool { return o.Label == "" }) {
			continue
		}
		var options []CSVMeaningOption
		candidates := append([]TableCandidate{*disp.Preferred}, disp.Alternatives...)
		query := item.OriginalIntent
		if l := len(item.SearchedIntents); l > 0 {
			query = item.SearchedIntents[l-1]
		}
		if query == "" {
			query = ColumnIntent(item.Name)
		}
		probe := csvCatalogProbe{Query: tablePrefix(query, 256), Type: "PROPERTY", Domain: d.RowClass.ClassRef}
		key := Digest(probe.arguments())
		if j := d.Terms; j != nil && j.Pin != nil && j.Pin.SearchVersion() == d.Start.CSV.Pin.SearchVersion() {
			remember(j.CatalogCache[key])
		}
		var fit []int
		var matched CSVMeaningOption
		for index, c := range candidates {
			if c.Verdict != "FIT" || c.Group != nil || c.Codelist != nil || d.Terms != nil && d.Terms.refuses(c) {
				continue
			}
			p := d.Start.CSV.OriginalProperty(c, item.Sources)
			var desc CSVMeaningText
			if p != nil {
				k := meaningKey(*p)
				if cache[k].Label == "" && search != nil && probe.Query != "" && !queried[key] {
					queried[key] = true
					if terms, err := search(probe.arguments()); err == nil {
						remember(terms)
					}
				}
				desc = cache[k]
				if desc.Label != "" && len(saved) < 512*BatchMaxItems {
					saved[k] = desc
				}
			}
			// Keep previously offered labels even when the bounded cache is full.
			for _, old := range disp.MeaningOptions {
				if old.TermRef == c.TermRef && old.AssessRef == c.AssessRef && old.Label != "" {
					desc = old.CSVMeaningText
					break
				}
			}
			if slices.Contains(item.RejectedMeanings, c.TermRef) && !desc.matches(query, "") {
				continue
			}
			if desc.matches(item.Name, item.OriginalIntent) {
				fit = append(fit, index)
				matched = CSVMeaningOption{c.TermRef, c.AssessRef, desc}
			}
			options = append(options, CSVMeaningOption{c.TermRef, c.AssessRef, desc})
		}
		if disp.ReasonCode == CSVMeaningRequired && slices.Equal(disp.MeaningOptions, options) {
			continue
		}
		changed = append(changed, item.Ordinal)
		disp.ReasonCode, disp.MeaningOptions = CSVMeaningRequired, options
		if len(fit) == 1 {
			idx := fit[0]
			c := candidates[idx]
			*disp = TableDisposition{Kind: "PUBLISHED", Preferred: &c, Publication: d.Start.CSV.OriginalProperty(c, item.Sources), Alternatives: slices.Delete(candidates, idx, idx+1), ReasonCode: "CSV_LABEL_MATCH", Reason: "Etichetta uguale al nome o al significato originale della colonna.",
				// Report the meaning chosen without a question.
				MeaningOptions: []CSVMeaningOption{matched}}
		}
	}
	d.RowClass.MeaningCache = saved
	return changed
}

func (d TableDisposition) ChooseMeaning(state TableWorkState, j *CSVTerms, change TableChange, now time.Time) (TableDisposition, bool) {
	if d.ReasonCode != CSVMeaningRequired || change.Action != "ADOPT" || strings.TrimSpace(change.Reason) == "" {
		return TableDisposition{}, false
	}
	var offered CSVMeaningOption
	for _, o := range d.MeaningOptions {
		if o.AssessRef == change.AssessRef || MeaningHandle(o.AssessRef) == change.AssessRef {
			if offered.AssessRef != "" {
				return TableDisposition{}, false
			}
			offered = o
		}
	}
	if offered.AssessRef == "" {
		return TableDisposition{}, false
	}
	var journal CSVTerms
	if j != nil {
		journal.Missing = j.Missing
		journal.Refused = j.Refused
		journal.Unverifiable = j.Unverifiable
	}
	// This chooses a property only. The plan must renew expired evidence.
	selected, ok := journal.selectFIT(state, offered.AssessRef, now, true)
	if !ok || selected.Kind != "PUBLISHED" || selected.Preferred.TermRef != offered.TermRef {
		return TableDisposition{}, false
	}
	selected.ReasonCode, selected.Reason = CSVMeaningChosen, change.Reason
	return selected, true
}

const csvMeaningBudget = 4 * time.Second

// meaningSearch stops at the first outage or at the end of the budget. The next
// read asks again. A refusal of one query does not stop the others.
func meaningSearch(ctx context.Context, call func(csvObject) ([]csvCatalogTerm, error)) func(csvObject) ([]csvCatalogTerm, error) {
	down := false
	return func(args csvObject) ([]csvCatalogTerm, error) {
		if down || ctx.Err() != nil {
			return nil, ErrUnavailable
		}
		terms, err := call(args)
		down = err != nil && mandateDecision(err).Action() == orchestration.Wait
		return terms, err
	}
}

type csvMeaningStore interface {
	SaveCSVMeanings(context.Context, Scope, string, TableDraft, []int) error
}

func (c Coordinator) CheckCSVMeanings(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (TableDraft, error) {
	if d.Start.CSV == nil || d.Terms != nil && d.Terms.Active() || d.Phase != "DRAFT" || d.Reason != "" || d.CSVState != "" && !CSVEditable(d.CSVState) || d.AdoptionPending {
		return d, nil
	}
	var search func(csvObject) ([]csvCatalogTerm, error)
	if c.Service != nil && slices.Contains(i.Scopes, "ouf.semantic.search") {
		w := BatchWorker{Service: c.Service, Manifest: c.Manifest}
		// Labels are optional: they never hold a read beyond this budget. The write keeps the caller context.
		limited, cancel := context.WithTimeout(ctx, csvMeaningBudget)
		defer cancel()
		search = meaningSearch(limited, func(args csvObject) ([]csvCatalogTerm, error) {
			return w.csvSearchCatalog(limited, i, sum, d, args, "")
		})
	}
	if ordinals := d.resolveMeanings(search); len(ordinals) > 0 {
		store, ok := c.Store.(csvMeaningStore)
		if !ok {
			return d, ErrUnavailable
		}
		if err := store.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, ordinals); err != nil {
			return d, err
		}
		for _, item := range d.Items {
			if item.Disposition.ReasonCode == "CSV_LABEL_MATCH" && slices.Contains(ordinals, item.Ordinal) {
				d.SemanticCount--
			}
		}
		d.SemanticReviewRequired = d.SemanticCount > 0
		d.Revision++
	}
	return d, nil
}
