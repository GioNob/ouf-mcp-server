package analysis

import (
	"slices"
	"strings"
	"time"
)

// Rank before the card takes its five choices. Reserve room for direct
// alternatives, but show specific links ahead of unrelated generic terms.
func (s *csvColumnSearch) orderedFits() []csvCatalogFit {
	var direct, generic, linked []csvCatalogFit
	for _, fit := range s.Fits {
		switch {
		case fit.Generic:
			generic = append(generic, fit)
		case len(fit.Candidate.Path) == 1:
			direct = append(direct, fit)
		default:
			linked = append(linked, fit)
		}
	}
	if s.Asked > 0 {
		return slices.Concat(direct, linked, generic)
	}
	at := min(len(linked), max(0, columnHits-len(direct)-len(generic)))
	for i, f := range linked[:at] {
		if len(f.Candidate.Path) > 2 || slices.ContainsFunc(generic, func(g csvCatalogFit) bool { return g.Candidate.TermRef == f.Candidate.TermRef }) {
			at = i
			break
		}
	}
	return slices.Concat(direct, linked[:at], generic, linked[at:])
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

func genericRowLabel(label string) bool {
	return slices.Contains(genericRowWords[:], meaningWords(label))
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

// Ask Semantic about the row itself. Domain filtering includes inherited
// properties. A lexical hit alone is never evidence of compatibility.
func (p *CSVPipeline) rowProbe(b *CSVBinding, item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error)) error {
	j, s := &p.Journal, p.Columns[item.Ordinal]
	f := j.Frontier
	if j.CatalogChecks >= csvCatalogCheckLimit {
		f.Truncated, s.RowChecked = true, true
		return nil
	}
	generic := f.RowProbe > 0
	if f.RowProbe > len(genericRowWords) || s.hasSpecificRow() || generic && !strings.EqualFold(b.snapshot().Projection.Columns[item.Name].Type, "STRING") {
		s.RowChecked = true
		return nil
	}
	q := s.Intent
	if generic {
		q = genericRowWords[f.RowProbe-1]
		if q == "nome" && b.mostlyTyped(item.Ordinal) {
			f.RowProbe++
			return nil
		}
	}
	terms, err := j.readCatalog(csvCatalogProbe{Query: q, Domain: p.Root, Type: "PROPERTY"}, search)
	if err != nil {
		return err
	}
	f.RowProbe++
	for _, t := range terms {
		if !t.literal() || t.relation() || !t.reviewable() || item.Search.excludesCSVTerm(t.SemanticID) || rejectedMeaning(item.Search.RejectedMeanings, t.SemanticID, nil) {
			continue
		}
		if generic && meaningWords(t.Label["it"]) != q {
			continue
		}
		j.rememberCatalogTerm(t)
		before := len(f.Options)
		j.queueOption(csvCatalogOption{Property: t.option(), Generic: generic || genericRowLabel(t.Label["it"])})
		// One new assessment per generic query, even on a full page.
		if generic && len(f.Options) > before {
			break
		}
	}
	return nil
}

func (p *CSVPipeline) nextRowCheck(items []TableReviewItem) int {
	if p.Plan != nil {
		return -1
	}
	for n, item := range items {
		s := p.Columns[n]
		if s == nil || s.RowChecked || s.Batch == nil || s.Batch.Result == nil || item.Disposition.ReasonCode != CSVLocalMiss || s.keyed(item) {
			continue
		}
		if s.Frontier != nil || !s.hasSpecificRow() || slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool { return len(f.Candidate.Path) > 1 }) {
			return n
		}
	}
	return -1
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
	j.Index, j.Frontier = item.Ordinal, f
	defer func() {
		j.Frontier = nil
		if s.RowChecked {
			s.Truncated = s.Truncated || f.Truncated
			j.saveLinkBudget(f)
			s.Frontier = nil
		}
	}()
	if f.Turns >= csvLinkTurns || f.Spent >= csvLinkWindow || f.Outcome != "" || j.CatalogChecks >= csvCatalogCheckLimit {
		s.RowChecked, f.Truncated = true, true
		return nil
	}
	start, reads, checks := time.Now(), j.CatalogReads, j.CatalogChecks
	var err error
	if f.Checked < len(f.Options) {
		err = p.assess(item, assess, d)
	} else {
		err = p.rowProbe(d.Start.CSV, item, search)
	}
	if j.CatalogReads != reads || j.CatalogChecks != checks {
		j.worked(f, time.Since(start))
	}
	return err
}
