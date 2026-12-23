package analysis

import (
	"errors"
	"slices"
	"strings"
	"time"
)

const CSVLocalMiss = "CSV_LOCAL_SEARCH_COMPLETE"

// The row-classes operation returns both sources in a single envelope.
// Assessments establish applicability, never the person's meaning.
func csvNextStage(stage int, fit bool) int {
	switch stage {
	case 1:
		if fit {
			return 4
		}
		return 2
	case 2:
		if fit {
			return 3
		}
	case 3:
		if fit {
			return 4
		}
		return 2
	case 4:
		if fit {
			return 8
		}
		return 5
	case 5:
		return 6 // compare the linked interpretation with a direct national one
	case 6:
		if fit {
			return 8
		}
		return 7
	case 7:
		return 8
	case 8:
		if !fit {
			return 5
		}
	}
	return 0
}

func (r *TableRowClass) stageClasses() {
	r.SearchStage = 1
	if !slices.ContainsFunc(r.Candidates, func(c TableClassCandidate) bool { return c.Publication != nil }) {
		r.SearchStage = csvNextStage(1, false)
		if len(r.Candidates) > 0 {
			r.SearchStage = csvNextStage(2, true)
		}
	}
}

func (r *TableRowClass) SelectCSVClass(ref string) {
	for _, c := range r.Candidates {
		if c.ClassRef != ref {
			continue
		}
		if c.Publication == nil {
			r.SearchStage = csvNextStage(2, true)
		} else {
			r.SearchStage = csvNextStage(1, true)
		}
		return
	}
}

func csvClassPriority(c TableClassCandidate, hint string) int {
	if hint != "" && c.namedBy(hint) && c.Publication != nil {
		return 0
	}
	if c.Publication != nil {
		return 1
	}
	return 2
}

// Private snapshot in row_class. The public projection never serializes the
// graph or the raw candidates. Dispatch is consumed by the same transaction
// that saves stage 6, before handing back to the fenced mandate worker.
type CSVPipeline struct {
	Root, Version string
	Stage         int
	Journal       CSVTerms
	Columns       map[int]*csvColumnSearch
	Relations     map[string][]BatchCandidate
	Retry         CSVMeaningRetry
	Dispatch      []int `json:"-"`
}

type csvColumnSearch struct {
	Intent         string
	Stage, Reached int
	Cause          string
	Fits           []csvCatalogFit
	Frontier       *csvCatalogFrontier
	Truncated      bool
}

// REOPEN on a pending offer means "none of these". Keep the pin, quota,
// national request and prior graph, and advance only the rejected column.
func (p *CSVPipeline) Reject(n int, state *TableWorkState, v TableDisposition) bool {
	if p == nil || v.ReasonCode != CSVMeaningRequired {
		return false
	}
	s := p.Columns[n]
	if s == nil || s.Stage != 8 || len(v.MeaningOptions) == 0 {
		return false
	}
	state.RejectMeanings(v.MeaningOptions)
	s.Fits = nil
	s.Cause = "Proposte rifiutate"
	switch s.Reached {
	case 4:
		s.Stage = csvNextStage(8, false)
	case 6:
		if s.Frontier != nil {
			s.Stage = csvNextStage(6, false)
		}
	}
	p.Stage = min(p.Stage, s.Stage)
	return true
}

func (p *CSVPipeline) Pending() bool { return p != nil && p.Stage != 8 }
func (p *CSVPipeline) Outcome(n int) (int, string) {
	if p != nil && p.Columns[n] != nil {
		return p.Columns[n].Reached, p.Columns[n].Cause
	}
	return 0, ""
}

func csvIntent(item TableReviewItem) string {
	for _, s := range []string{item.Search.Intent, item.OriginalIntent, ColumnIntent(item.Name)} {
		if s = NormalizeBatchIntent(s); s != "" {
			return tablePrefix(s, 256)
		}
	}
	return ""
}

func newPipeline(d TableDraft, now time.Time) *CSVPipeline {
	pin := d.Start.CSV.Pin
	return &CSVPipeline{Root: d.RowClass.ClassRef, Version: pin.SearchVersion(), Stage: 4, Columns: map[int]*csvColumnSearch{}, Relations: map[string][]BatchCandidate{},
		Retry:   CSVMeaningRetry{Started: now, Deadline: minTime(now.Add(batchBudget), time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs))},
		Journal: CSVTerms{Started: now, Pin: &pin, AssessmentRevision: d.Revision, Stage: "ASSESS", CatalogLabels: map[string]string{}, CatalogMeanings: map[string]string{}}}
}

func (s *csvColumnSearch) addFit(c TableCandidate, label string, path []csvCatalogHop) {
	if c.Verdict != "FIT" || c.Group != nil {
		return
	}
	if c.Codelist != nil {
		s.Cause = "Vocabolario su oggetto collegato non supportato"
		return
	}
	if label == "" || strings.HasPrefix(label, absentLabel) {
		s.Cause = "Significato non leggibile"
		return
	}
	if !slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool {
		return slices.Equal(f.Candidate.Path, c.Path) && f.Candidate.TermRef == c.TermRef
	}) {
		s.Fits = append(s.Fits, csvCatalogFit{Candidate: c, Label: label, Path: path})
	}
}

func (s *csvColumnSearch) direct(d TableDraft, item TableReviewItem) bool {
	v := item.Disposition
	if v.Preferred == nil {
		return false
	}
	precise := false
	for _, c := range append([]TableCandidate{*v.Preferred}, v.Alternatives...) {
		if c.Verdict != "FIT" || len(c.Path) != 1 || slices.Contains(item.Search.RejectedMeanings, c.TermRef) || item.Search.excludesCSVTerm(c.TermRef) {
			continue
		}
		pub := d.Start.CSV.OriginalProperty(c, item.Search.Sources)
		m := sourceMeaning(c, pub, item.Search.Sources)
		if pub != nil && m.Label == "" {
			m = d.RowClass.MeaningCache[meaningKey(*pub)]
		}
		for _, o := range v.MeaningOptions {
			if o.AssessRef == c.AssessRef {
				m = o.CSVMeaningText
			}
		}
		if c.Codelist != nil {
			return true
		}
		s.addFit(c, m.Label, nil)
		// An exact but generic one-word label is still a question.
		precise = precise || m.matches(s.Intent, "") && len(strings.Fields(meaningWords(s.Intent))) > 1 && m.Definition != ""
	}
	return precise
}

func (s *csvColumnSearch) disposition(item TableReviewItem) TableDisposition {
	v := TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	if s.Truncated {
		s.Cause = "Ricerca incompleta"
		v.ReasonCode = CSVSearchIncomplete
	}
	if len(s.Fits) == 0 {
		if s.Cause == "" {
			switch {
			case len(item.Search.RejectedMeanings) > 0:
				s.Cause = "Proposte rifiutate"
			case len(item.Search.Assessments) > 0 || len(item.Disposition.Alternatives) > 0:
				s.Cause = "Nessun percorso compatibile"
			default:
				s.Cause = "Nessuna proprietà trovata"
			}
		}
		v.Reason = s.Cause
		return v
	}
	v.Kind, v.ReasonCode = "CANDIDATE", CSVMeaningRequired
	for n, f := range s.Fits {
		c := f.Candidate
		if n == 0 {
			v.Preferred = &c
		} else {
			v.Alternatives = append(v.Alternatives, c)
		}
		m := meaningText(f.Label, "")
		for _, o := range item.Disposition.MeaningOptions {
			if o.AssessRef == c.AssessRef {
				m = o.CSVMeaningText
			}
		}
		v.MeaningOptions = append(v.MeaningOptions, CSVMeaningOption{c.TermRef, c.AssessRef, m})
	}
	return v
}

// A domain page is independent of the heading and of the path used to
// reach the class. The only heading-specific read is the unconstrained seed.
func (p *CSVPipeline) local(item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error)) error {
	j := &p.Journal
	f := j.Frontier
	s := p.Columns[item.Ordinal]
	if f.Seed == 0 {
		terms, err := j.readCatalog(csvCatalogProbe{Query: s.Intent, Type: "PROPERTY"}, search)
		if err != nil {
			return err
		}
		for _, t := range terms {
			if !t.literal() || t.relation() || item.Search.excludesCSVTerm(t.SemanticID) || slices.Contains(item.Search.RejectedMeanings, t.SemanticID) {
				continue
			}
			if !t.reviewable() {
				s.Cause = "Significato non leggibile"
				continue
			}
			f.Seeds = append(f.Seeds, t)
			j.rememberCatalogTerm(t)
		}
		f.Seed++
		return nil
	}
	if f.Head >= len(f.Queue) {
		return nil
	}
	path := f.Queue[f.Head]
	terms, err := j.readCatalog(csvCatalogProbe{Query: csvCatalogQuery(path.Class), Domain: path.Class}, search)
	if err != nil {
		return err
	}
	f.Head++
	for _, t := range terms {
		if !t.reviewable() || item.Search.excludesCSVTerm(t.SemanticID) {
			continue
		}
		j.rememberCatalogTerm(t)
		if t.relation() && len(path.Hops) < j.CatalogDepth {
			for _, target := range t.Definition.RangeRefs {
				if !ValidCSVClassIRI(target) || path.contains(f.Root, target) {
					continue
				}
				hops := append(slices.Clone(path.Hops), csvCatalogHop{t.SemanticID, target})
				if len(f.Queue) >= csvCatalogPathLimit {
					f.Truncated = true
					break
				}
				if !slices.ContainsFunc(f.Queue, func(q csvCatalogPath) bool { return slices.Equal(q.Hops, hops) }) {
					f.Queue = append(f.Queue, csvCatalogPath{Class: target, Hops: hops})
				}
			}
		} else if len(path.Hops) > 0 && t.literal() && !t.relation() && t.meaning().matches(s.Intent, item.Name) && !slices.Contains(item.Search.RejectedMeanings, t.SemanticID) {
			pub := t.publication()
			j.addCatalogOption(path.Hops, TableWorkOption{TermRef: t.SemanticID, Publication: &pub}, 0)
		}
	}
	if len(path.Hops) > 0 {
		for _, t := range f.Seeds {
			if slices.Contains(t.Definition.DomainRefs, path.Class) {
				pub := t.publication()
				j.addCatalogOption(path.Hops, TableWorkOption{TermRef: t.SemanticID, Publication: &pub}, 0)
			}
		}
	}
	if len(path.Hops) < j.CatalogDepth {
		j.noteCatalogGaps(path)
	}
	return nil
}

func (p *CSVPipeline) startColumn(d TableDraft, item TableReviewItem) {
	j := &p.Journal
	j.Index = item.Ordinal
	labels, meanings := j.CatalogLabels, j.CatalogMeanings
	j.Stage = "ASSESS"
	j.beginCatalogSearch(d, item)
	if labels != nil {
		j.CatalogLabels = labels
	}
	if meanings != nil {
		j.CatalogMeanings = meanings
	}
	f := j.Frontier
	f.Shared, f.Relations = true, p.Relations
}

func (p *CSVPipeline) national(items []TableReviewItem) {
	j := &p.Journal
	f := j.Frontier
	item := items[f.Ordinal]
	if j.CatalogLabels == nil {
		j.CatalogLabels = map[string]string{}
	}
	// Discovery does not expose ranges. Only a complete Semantic receipt
	// may supply a missing class, never the label or an inferred IRI.
	for _, src := range item.Search.Sources {
		if src.RequestID == "" || src.Meaning == nil || slices.Contains(item.Search.RejectedMeanings, src.TermRef) || item.Search.excludesCSVTerm(src.TermRef) {
			continue
		}
		j.CatalogLabels[src.TermRef] = src.Meaning.Label
		for _, q := range f.Queue {
			if len(q.Hops) > 0 {
				j.addCatalogOption(q.Hops, src, 0)
			}
		}
	}
edges:
	for _, other := range items {
		for _, edge := range other.Search.Sources {
			if len(f.Options) >= csvCatalogCheckLimit {
				f.Truncated = true
				break edges
			}
			if edge.RequestID == "" || edge.Meaning == nil || item.Search.excludesCSVTerm(edge.TermRef) {
				continue
			}
			j.CatalogLabels[edge.TermRef] = edge.Meaning.Label
			for _, q := range f.Queue {
				if len(q.Hops) >= j.CatalogDepth {
					continue
				}
				for _, leaf := range item.Search.Sources {
					if leaf.RequestID != "" && leaf.Meaning != nil && leaf.TermRef != edge.TermRef && !item.Search.excludesCSVTerm(leaf.TermRef) && !slices.Contains(item.Search.RejectedMeanings, leaf.TermRef) {
						j.addCatalogOption(append(slices.Clone(q.Hops), csvCatalogHop{Relation: edge.TermRef}), leaf, 1)
					}
				}
			}
		}
	}
	// A national-only property may not have supplied a domain in the
	// local search. Ask for relationships with the same intent once on
	// the root. Resolve their ranges exclusively from the FIT.
	for _, leaf := range item.Search.Sources {
		if leaf.RequestID == "" || leaf.Meaning == nil || item.Search.excludesCSVTerm(leaf.TermRef) || slices.Contains(item.Search.RejectedMeanings, leaf.TermRef) {
			continue
		}
		if len(f.Gaps) >= csvCatalogPathLimit {
			f.Truncated = true
			break
		}
		f.Gaps = append(f.Gaps, csvCatalogOption{Path: []csvCatalogHop{{}}, Property: leaf})
	}
	j.relationHints(items)
	f.Options = slices.DeleteFunc(f.Options, func(o csvCatalogOption) bool {
		return slices.Contains(item.Search.RejectedMeanings, o.Property.TermRef) || item.Search.excludesCSVTerm(o.Property.TermRef)
	})
	j.orderCatalogOptions()
}

func (p *CSVPipeline) assess(item TableReviewItem, assess func(TableWorkOption, TableAssessInput) (TableCandidate, error), id string) error {
	j := &p.Journal
	f := j.Frontier
	opt := f.Options[f.Checked]
	if j.CatalogChecks >= csvCatalogCheckLimit {
		f.Truncated = true
		f.Checked = len(f.Options)
		return nil
	}
	src := opt.Property
	target := tableTarget(item.Ordinal, f.Root, src.TermRef)
	target.Transform.ID = "IDENTITY"
	target.Path = nil
	for _, h := range opt.Path {
		target.Path = append(target.Path, h.Relation)
	}
	target.Path = append(target.Path, src.TermRef)
	ref := tableWorkCandidateRef(src)
	if src.Publication != nil {
		ref.TermRef = src.Publication.RevisionID
	}
	c, err := assess(src, TableAssessInput{AnalysisID: id, ExpectedRevision: j.AssessmentRevision, Candidate: ref, Target: target})
	if err != nil && !errors.As(err, new(definitionDiffers)) {
		return err
	}
	f.Checked++
	j.CatalogChecks++
	s := p.Columns[item.Ordinal]
	if c.Verdict != "FIT" {
		if s.Cause == "" {
			s.Cause = "Percorso incompatibile"
		}
		return nil
	}
	if len(c.Terms) != 2*len(c.Path) || !slices.Equal(c.Path, target.Path) {
		return ErrProfile
	}
	for n, h := range opt.Path {
		relation, cl := c.Terms[1+2*n], c.Terms[2+2*n]
		if relation.Role != "LINK" || relation.SemanticID != h.Relation || cl.Role != "RANGE_CLASS" || h.Class != "" && cl.SemanticID != h.Class || item.Search.excludesCSVTerm(cl.SemanticID) || item.Search.excludesCSVTerm(h.Relation) {
			return nil
		}
		if !ValidCSVClassIRI(cl.SemanticID) || cl.SemanticID == f.Root || slices.Contains(item.Search.RejectedMeanings, src.TermRef) {
			return nil
		}
		opt.Path[n].Class = cl.SemanticID
		if j.CatalogLabels[h.Relation] == "" {
			j.CatalogLabels[h.Relation] = ColumnIntent(csvCatalogQuery(h.Relation))
		}
	}
	if s.Cause == "Percorso incompatibile" {
		s.Cause = ""
	}
	s.addFit(c, j.catalogOptionMeaning(opt), opt.Path)
	return nil
}

// Rebuild only from the adopted FIT. Equal prefixes describe the same
// object unless the submitted plan explicitly distinguishes them.
func (r *CSVReading) applyCSVPaths(items []TableReviewItem) error {
	for _, item := range items {
		v := item.Disposition
		c := v.Preferred
		field := r.Fields[item.Name]
		if v.ReasonCode != CSVMeaningChosen || c == nil || len(c.Path) < 2 || field.Node != "" || field.Target != nil {
			continue
		}
		if len(c.Terms) != 2*len(c.Path) {
			return ErrProfile
		}
		var hops []csvCatalogHop
		for n, iri := range c.Path[:len(c.Path)-1] {
			rel, cl := c.Terms[2*n+1], c.Terms[2*n+2]
			if rel.Role != "LINK" || rel.SemanticID != iri || cl.Role != "RANGE_CLASS" {
				return ErrProfile
			}
			hops = append(hops, csvCatalogHop{iri, cl.SemanticID})
		}
		model, err := r.catalogModel(c.SubjectRef)
		if err != nil {
			return err
		}
		parent, k := "record", 0
		for _, node := range model.Plan.Nodes {
			steps := model.Paths[node.ID]
			if len(steps) > k && len(steps) <= len(hops) && catalogHopsMatch(steps, hops[:len(steps)], true) {
				parent, k = node.ID, len(steps)
			}
		}
		next, err := r.appendCatalogPath(item, hops[k:], parent, "")
		if err != nil {
			return err
		}
		*r = next
	}
	return nil
}
