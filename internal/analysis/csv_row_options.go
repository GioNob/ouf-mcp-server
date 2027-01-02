package analysis

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Rank all fits before the review card takes its five choices.
func (s *csvColumnSearch) orderedFits(title string) []csvCatalogFit {
	var direct, near, generic, far []csvCatalogFit
	for _, fit := range s.Fits {
		switch {
		case len(fit.Candidate.Path) > 2:
			far = append(far, fit)
		case fit.Generic:
			generic = append(generic, fit)
		case len(fit.Candidate.Path) == 1:
			direct = append(direct, fit)
		default:
			near = append(near, fit)
		}
	}
	// Within each path tier preserve the owner's order for equal matches.
	if heading := meaningWords(title); heading != "" {
		rank := func(f csvCatalogFit) int {
			label := meaningWords(columnHit{Label: f.Label}.leafLabel())
			if label == heading {
				return 0
			}
			if strings.Contains(" "+label+" ", " "+heading+" ") {
				return 1
			}
			return 2
		}
		for _, tier := range [][]csvCatalogFit{direct, near, generic, far} {
			slices.SortStableFunc(tier, func(a, b csvCatalogFit) int { return rank(a) - rank(b) })
		}
	}
	ranked := slices.Concat(direct, near, generic, far)
	// Reserve a slot on a full card, without changing the order of the
	// remaining alternatives or treating the requested property as accepted.
	if i := slices.IndexFunc(ranked, func(f csvCatalogFit) bool { return f.Requested }); i >= columnHits {
		fit := ranked[i]
		copy(ranked[columnHits:i+1], ranked[columnHits-1:i])
		ranked[columnHits-1] = fit
	}
	return ranked
}

func (s *csvColumnSearch) hasSpecificFit() bool {
	return slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool { return !f.Generic })
}

func (s *csvColumnSearch) onlyGenericFits() bool {
	return len(s.Fits) > 0 && !s.hasSpecificFit()
}

// Keep verified fallbacks across a change of search words, never across
// a rejection or a change of catalog.
func (s *csvColumnSearch) keepGeneric(old *csvColumnSearch, item TableReviewItem) {
	for _, fit := range old.Fits {
		c := fit.Candidate
		if fit.Generic && !item.Search.excludesCSVTerm(c.TermRef) && !rejectedMeaning(item.Search.RejectedMeanings, c.TermRef, c.Path) {
			s.Fits = append(s.Fits, fit)
		}
	}
}

var genericRowWords = [...]string{"nome", "descrizione", "codice"}

const (
	rowReadLimit  = (3 + len(genericRowWords)) * (maxStaleProofs + 1)
	rowCheckLimit = columnHits + len(genericRowWords)
)

func genericRowLabel(label string) bool {
	word := meaningWords(label)
	return word == keyIntent || slices.Contains(genericRowWords[:], word) || genericQuantity(label)
}

// Direct catalog fits can display a definition after the label. Classify
// the original term, keeping the owner's reason for ranked batch hits.
func (f csvCatalogFit) genericKey(labels map[string]string) bool {
	label := f.Label
	if f.Search == nil && labels[f.Candidate.TermRef] != "" {
		label = labels[f.Candidate.TermRef]
	}
	switch meaningWords(label) {
	case "nome", "descrizione":
		return false
	case "codice", keyIntent:
		return true
	}
	return f.Search != nil && slices.Contains(f.Search.Reasons, "GENERIC_IDENTIFIER")
}

func (h columnHit) genericLeaf() bool {
	return slices.Contains(h.Reasons, "GENERIC_NAME") || slices.Contains(h.Reasons, "GENERIC_IDENTIFIER") || genericRowLabel(h.leafLabel())
}

// Batch labels can describe the entire path. Only the last component
// describes the property when Semantic verifies it on the row itself.
func (h columnHit) leafLabel() string {
	if i := strings.LastIndex(h.Label, "→"); i >= 0 {
		return strings.TrimSpace(h.Label[i+len("→"):])
	}
	return h.Label
}

func (s *csvColumnSearch) hasSpecificRow() bool {
	return slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool { return !f.Generic && len(f.Candidate.Path) == 1 })
}

func (s *csvColumnSearch) rowFailure(f *csvCatalogFrontier, err error) error {
	if errors.Is(err, ErrTableAssessBindingStale) {
		f.RowStale++
		if f.RowStale > maxStaleProofs {
			s.RowChecked, f.Truncated = true, true
			return nil
		}
	}
	return err
}

func (s *csvColumnSearch) rowDone(b *CSVBinding, item TableReviewItem, f *csvCatalogFrontier) bool {
	if b.Pin.public() && b.ReviewMeanings() && s.Batch != nil {
		return f.RowProbe >= len(s.rowQueries(b, item, f.Root)) || s.hasSpecificRow()
	}
	return f.RowProbe > len(genericRowWords) || s.hasSpecificRow() ||
		f.RowProbe > 0 && !strings.EqualFold(b.snapshot().Projection.Columns[item.Name].Type, "STRING")
}

// A synonym only broadens the query. The class probe and every returned
// property still need Semantic's positive assessment.
func (s *csvColumnSearch) rowQueries(b *CSVBinding, item TableReviewItem, root string) []string {
	queries := []string{s.Intent}
	switch meaningWords(s.Intent) {
	case "capienza", "capienza pubblico", "capacità pubblico", "capacita pubblico":
		queries = append(queries, "posti")
	case "posti", "posti spettatori", "posti pubblico":
		queries = append(queries, "capienza")
	}
	queries = append(queries, csvCatalogQuery(root))
	if strings.EqualFold(b.snapshot().Projection.Columns[item.Name].Type, "STRING") {
		queries = append(queries, genericRowWords[:]...)
	}
	return queries
}

// Ask Semantic about the row itself. Domain filtering includes inherited
// properties. A lexical hit alone is never evidence of compatibility.
func (p *CSVPipeline) rowProbe(b *CSVBinding, item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error)) error {
	j, s := &p.Journal, p.Columns[item.Ordinal]
	f := j.Frontier
	if s.rowDone(b, item, f) {
		s.RowChecked = true
		return nil
	}
	if j.CatalogChecks >= csvCatalogCheckLimit || f.RowReads >= rowReadLimit {
		f.Truncated, s.RowChecked = true, true
		return nil
	}
	generic := f.RowProbe > 0
	q := s.Intent
	classOnly := false
	if b.Pin.public() && b.ReviewMeanings() && s.Batch != nil {
		q = s.rowQueries(b, item, p.Root)[f.RowProbe]
		classOnly = f.RowProbe > 0 && q == csvCatalogQuery(p.Root)
		generic = slices.Contains(genericRowWords[:], q) && f.RowProbe > 0
	} else if generic {
		q = genericRowWords[f.RowProbe-1]
	}
	if generic {
		if q == "nome" && b.mostlyTyped(item.Ordinal) {
			f.RowProbe++
			return nil
		}
	}
	terms, err := j.readCatalog(csvCatalogProbe{Query: q, Domain: p.Root, Type: "PROPERTY"}, func(args csvObject) ([]csvCatalogTerm, error) {
		f.RowReads++
		return search(args)
	})
	if err != nil {
		// readCatalog charges only successful cache misses.
		j.CatalogReads++
		return s.rowFailure(f, err)
	}
	f.RowStale = 0
	f.RowProbe++
	for _, t := range terms {
		if !t.literal() || t.relation() || !t.reviewable() || item.Search.excludesCSVTerm(t.SemanticID) || rejectedMeaning(item.Search.RejectedMeanings, t.SemanticID, nil) {
			continue
		}
		if generic && meaningWords(t.Label["it"]) != q {
			continue
		}
		// Linked batch leaves and additional title matches share five slots.
		if !generic && s.Batch != nil && len(f.Options) >= columnHits {
			f.Truncated = true
			break
		}
		j.rememberCatalogTerm(t)
		if b.Pin.public() && b.ReviewMeanings() {
			j.CatalogMeanings[t.SemanticID] = t.meaning().Definition
		}
		before := len(f.Options)
		j.queueOption(csvCatalogOption{Property: t.option(), Generic: generic || classOnly || genericRowLabel(t.Label["it"])})
		// One new assessment per generic query, even on a full page.
		if generic && len(f.Options) > before {
			break
		}
	}
	return nil
}

// Give every pending column its first check before spending the next
// round. The persisted counts also order partial waves after a restart.
func (p *CSVPipeline) rowWave(items []TableReviewItem, width int) []int {
	if p.Plan != nil {
		return nil
	}
	width = min(width, max(1, csvCatalogCheckLimit-p.Journal.CatalogChecks), max(1, csvCatalogReadLimit-p.Journal.CatalogReads))
	var rows []int
	fewest := csvCatalogCheckLimit
	for n, item := range items {
		s := p.Columns[n]
		if s == nil || s.RowChecked || s.Batch == nil || s.Batch.Result == nil || item.Disposition.ReasonCode != CSVLocalMiss || s.keyed(item) {
			continue
		}
		checks := 0
		if s.Frontier != nil {
			checks = max(s.Frontier.RowAttempts, s.Frontier.RowChecks)
		} else if s.hasSpecificRow() && !slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool { return len(f.Candidate.Path) > 1 }) {
			continue
		}
		if checks < fewest {
			rows = nil
			fewest = checks
		}
		if checks == fewest && len(rows) < width {
			rows = append(rows, n)
		}
	}
	return rows
}

// Each worker owns a column and a private journal. Share equivalent reads
// within the wave, then merge successful work in ordinal order before saving.
func (p *CSVPipeline) checkRows(d TableDraft, items []TableReviewItem, rows []int, search func(csvObject) ([]csvCatalogTerm, error), assess func(TableReviewItem, TableWorkOption, TableAssessInput) (TableCandidate, error)) []error {
	j := &p.Journal
	j.Index = rows[0]
	var group sync.WaitGroup
	var reads sync.Map
	journals := make([]CSVTerms, len(rows))
	errs := make([]error, len(rows))
	for k, n := range rows {
		group.Go(func() {
			local := *p
			l := &local.Journal
			l.CatalogCache = maps.Clone(j.CatalogCache)
			l.CatalogLabels = maps.Clone(j.CatalogLabels)
			l.CatalogMeanings = maps.Clone(j.CatalogMeanings)
			l.LinkBudgets = maps.Clone(j.LinkBudgets)
			errs[k] = local.batchRowStep(d, items[n], func(args csvObject) ([]csvCatalogTerm, error) {
				read, _ := reads.LoadOrStore(Digest(args), sync.OnceValues(func() ([]csvCatalogTerm, error) { return search(args) }))
				return read.(func() ([]csvCatalogTerm, error))()
			}, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) { return assess(items[n], o, in) })
			journals[k] = *l
		})
	}
	group.Wait()
	// Each shared read ran once, even if it failed and left no cache entry.
	reads.Range(func(_, _ any) bool {
		j.CatalogReads++
		return true
	})
	if j.CatalogCache == nil {
		j.CatalogCache = map[string][]csvCatalogTerm{}
	}
	if j.CatalogLabels == nil {
		j.CatalogLabels = map[string]string{}
	}
	if j.CatalogMeanings == nil {
		j.CatalogMeanings = map[string]string{}
	}
	if j.LinkBudgets == nil {
		j.LinkBudgets = map[int]csvLinkBudget{}
	}
	checks := j.CatalogChecks
	for k, n := range rows {
		l := &journals[k]
		j.CatalogChecks += l.CatalogChecks - checks
		for key, terms := range l.CatalogCache {
			if _, ok := j.CatalogCache[key]; !ok {
				j.CatalogCache[key] = terms
			}
		}
		for key, label := range l.CatalogLabels {
			if _, ok := j.CatalogLabels[key]; !ok {
				j.CatalogLabels[key] = label
			}
		}
		maps.Copy(j.CatalogMeanings, l.CatalogMeanings)
		if p.Columns[n].RowChecked {
			j.LinkBudgets[n] = l.LinkBudgets[n]
		}
	}
	return errs
}

// The ranked batch can fill its page with linked hits. Check their
// published leaves on the row, using the same journal as corrections.
func (p *CSVPipeline) batchRowStep(d TableDraft, item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error), assess func(TableWorkOption, TableAssessInput) (TableCandidate, error)) error {
	j, s := &p.Journal, p.Columns[item.Ordinal]
	if s.Frontier == nil {
		p.startColumn(d, item)
		s.Frontier = j.Frontier
		for _, h := range s.Batch.Result.Hits {
			if len(h.Path) < 2 || item.Search.excludesCSVTerm(h.SemanticID) {
				continue
			}
			pub := PublishedMatch{SemanticID: h.SemanticID, SemanticVersion: h.Version, RevisionID: h.Revision, PublicationSetID: d.Start.CSV.Pin.Catalog.PublicationSetID}
			j.CatalogLabels[h.SemanticID] = h.leafLabel()
			j.queueOption(csvCatalogOption{Property: TableWorkOption{TermRef: h.SemanticID, Publication: &pub}, Generic: h.genericLeaf()})
		}
	}
	f := s.Frontier
	// Older checkpoints only counted completed assessments.
	f.RowAttempts = max(f.RowAttempts, f.RowChecks)
	j.Index, j.Frontier = item.Ordinal, f
	defer func() {
		j.Frontier = nil
		if s.RowChecked {
			s.Truncated = s.Truncated || f.Truncated
			j.saveLinkBudget(f)
			s.Frontier = nil
		}
	}()
	if f.Checked >= len(f.Options) && s.rowDone(d.Start.CSV, item, f) {
		s.RowChecked = true
		return nil
	}
	if f.Turns >= csvLinkTurns || f.Spent >= csvLinkWindow || f.Outcome != "" || j.CatalogChecks >= csvCatalogCheckLimit || f.RowAttempts >= rowCheckLimit {
		s.RowChecked, f.Truncated = true, true
		return nil
	}
	start, reads, checks := time.Now(), j.CatalogReads, j.CatalogChecks
	var err error
	if f.Checked < len(f.Options) {
		// A typed assessment retried as text also uses one slot.
		if f.RowProbe <= 1 && f.RowChecks >= columnHits {
			f.Truncated = true
			f.Checked = len(f.Options)
			f.TextFallback = false
			return nil
		}
		err = p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
			f.RowAttempts++
			return assess(o, in)
		}, d)
		f.RowChecks += j.CatalogChecks - checks
		if err != nil {
			if j.CatalogChecks == checks {
				j.CatalogChecks++
			}
			err = s.rowFailure(f, err)
		} else {
			f.RowStale = 0
		}
	} else {
		err = p.rowProbe(d.Start.CSV, item, search)
	}
	if j.CatalogReads != reads || j.CatalogChecks != checks {
		j.worked(f, time.Since(start))
	}
	if err == nil && f.Checked >= len(f.Options) && s.rowDone(d.Start.CSV, item, f) {
		s.RowChecked = true
	}
	return err
}
