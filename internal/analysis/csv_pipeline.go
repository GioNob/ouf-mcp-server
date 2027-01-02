package analysis

import (
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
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
	// Private checkpoints do not invalidate the person's draft revision.
	LiveNext      int                     `json:",omitempty"`
	LiveIncidents map[string]liveIncident `json:",omitempty"`
	LiveSerial    int64                   `json:",omitempty"`
	LiveUntil     time.Time               `json:",omitzero"`
	Review        *meaningReopen          `json:",omitempty"`
	Root, Version string
	Stage         int
	Journal       CSVTerms
	Columns       map[int]*csvColumnSearch
	Relations     map[string][]BatchCandidate
	Walk          *csvCategoryWalk `json:",omitempty"`
	Links         []csvCatalogTerm `json:",omitempty"`
	Retry         CSVMeaningRetry
	Dispatch      []int `json:"-"`
	// Column assessments in flight. Zero is the full width. A round served
	// only in part lowers it for the rest of this search.
	Wave        int               `json:",omitempty"`
	ColumnWaits map[int]time.Time `json:",omitempty"`
	// The plan that waits for the search of its key.
	Plan *csvKeyPlan `json:",omitempty"`
}

type csvColumnSearch struct {
	Live           *liveCatalogSearch `json:",omitempty"`
	RowChecked     bool               `json:",omitempty"`
	Batch          *columnProgress    `json:",omitempty"`
	Intent         string
	Stage, Reached int
	Level          int `json:",omitempty"`
	Cause          string
	Fits           []csvCatalogFit
	Frontier       *csvCatalogFrontier
	Truncated      bool
	// Rounds in which the agent was asked for other words.
	Asked   int            `json:",omitempty"`
	Refused *ColumnRefusal `json:",omitempty"`
	// Title for which the key had no proposal, once OUF searched it again.
	KeyFor string `json:",omitempty"`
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
	state.RejectMeanings(v)
	s.Fits, s.Refused = nil, nil // The person decided. That is the cause now.
	s.Cause = "Proposte rifiutate"
	if s.Batch != nil {
		return true
	}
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

// A local miss is a worker handoff. It may precede the very first
// TABLE_DRAFT read, before the pipeline has a persisted stage.
func (p *CSVPipeline) planPending(items []TableReviewItem) bool {
	return p.Pending() || slices.ContainsFunc(items, func(item TableReviewItem) bool {
		return item.Disposition.ReasonCode == CSVLocalMiss
	})
}

func (p *CSVPipeline) Outcome(n int) (int, string) {
	if p != nil && p.Columns[n] != nil {
		s := p.Columns[n]
		if manifest.LiveCatalogsEnabled() && !s.hasSpecificFit() {
			if msg := s.Live.notice(); msg != "" {
				return s.Reached, msg
			}
		}
		if s.onlyGenericFits() {
			cause := "Solo proposte generiche"
			if s.Asked < otherWordsRounds && !p.Pending() && p.Review == nil && p.Plan == nil {
				cause += ": prova con altre parole"
			}
			if s.Truncated {
				cause += ". Ricerca incompleta"
			}
			return s.Reached, cause
		}
		return s.Reached, s.Cause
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
	if c.Codelist != nil && (!c.requiresCodelist() || !c.Codelist.Hypothesis() || !c.Codelist.Automatic && (c.Codelist.Truncated || len(c.Codelist.Schemes) != 1)) {
		s.refuseVocabulary(label)
		return
	}
	if label == "" || strings.HasPrefix(label, absentLabel) {
		s.Cause = "Significato non leggibile"
		return
	}
	if s.Cause == vocabularyUnavailable {
		s.Cause = ""
	}
	if !slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool {
		return slices.Equal(f.Candidate.Path, c.Path) && f.Candidate.TermRef == c.TermRef
	}) {
		s.Fits = append(s.Fits, csvCatalogFit{Candidate: c, Label: label, Path: path, Generic: genericQuantity(label)})
	}
}

func (s *csvColumnSearch) direct(d TableDraft, item TableReviewItem) bool {
	v := item.Disposition
	if d.Start.CSV != nil && d.Start.CSV.Pin.reduced() && len(s.Fits) == 0 && (slices.ContainsFunc(item.Search.Assessments, unavailableVocabulary) || slices.ContainsFunc(v.Alternatives, unavailableVocabulary)) {
		s.Cause = vocabularyUnavailable
	}
	if v.Preferred == nil {
		return s.hasSpecificFit()
	}
	for _, c := range append([]TableCandidate{*v.Preferred}, v.Alternatives...) {
		if c.Verdict != "FIT" || len(c.Path) != 1 || rejectedMeaning(item.Search.RejectedMeanings, c.TermRef, c.Path) || item.Search.excludesCSVTerm(c.TermRef) {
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
		if c.Codelist != nil && !c.requiresCodelist() {
			return true
		}
		s.addFit(c, m.Label, nil)
	}
	// A fallback alone must not end discovery.
	return s.hasSpecificFit()
}

func (s *csvColumnSearch) disposition(item TableReviewItem) TableDisposition {
	v := TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
	if s.Truncated {
		s.Cause = "Ricerca incompleta"
		v.ReasonCode = CSVSearchIncomplete
	}
	if len(s.Fits) == 0 {
		if s.Cause == vocabularyUnavailable {
			return TableDisposition{Kind: "EXCLUDE", Reason: s.Cause, ReasonCode: ErrCSVVocabulary.Error()}
		}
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
		if s.Refused != nil && !s.Truncated && (s.Cause == "Percorso incompatibile" || s.Cause == "Nessun percorso compatibile" || s.Cause == "Nessuna proprietà trovata") {
			return s.missing()
		}
		v.Reason = s.Cause
		return v
	}
	v.Kind, v.ReasonCode = "CANDIDATE", CSVMeaningRequired
	if s.onlyGenericFits() && s.Refused != nil && !s.Truncated {
		v.Reason = s.Refused.Text()
	}
	for n, f := range s.orderedFits(item.Name) {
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
		if f.Description != "" {
			m.Definition, m.FromCatalog = f.Description, true
		}
		if detail := f.Details.describe(""); detail != "" && !strings.HasPrefix(m.Definition, detail) {
			m.Definition = tablePrefix(f.Details.describe(m.Definition), 300)
			m.FromCatalog = true
		}
		if f.Generic || genericQuantity(f.Label) {
			m.Label = "Proposta generica · " + f.Label
			if genericQuantity(f.Label) && !strings.HasPrefix(m.Definition, measureWarning) {
				m.Definition = measureWarning + " " + m.Definition
				m.FromCatalog = true
			}
		}
		if provider := s.Live.provider(c.Origin); provider != "" {
			for _, offer := range s.Live.Offers {
				if offer.CandidateID == c.Origin.CandidateID && offer.CanonicalURI == c.TermRef {
					m.Definition = "Catalogo esterno " + provider + ". Autorevolezza " + offer.ProviderTrust + ". Conferma l’adozione solo se il significato è corretto."
					m.FromCatalog = true
					break
				}
			}
		}
		v.MeaningOptions = append(v.MeaningOptions, CSVMeaningOption{c.TermRef, c.AssessRef, m})
	}
	return v
}

// Gather matching links before expanding any column. A relationship
// found by one heading can lead to another heading's property.
func (p *CSVPipeline) seed(item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error)) error {
	j := &p.Journal
	f := j.Frontier
	s := p.Columns[item.Ordinal]
	terms, err := j.readCatalog(csvCatalogProbe{Query: s.Intent}, search)
	if err != nil {
		return err
	}
	for _, t := range terms {
		if (!t.literal() && !t.relation()) || item.Search.excludesCSVTerm(t.SemanticID) {
			continue
		}
		if !t.reviewable() {
			s.Cause = "Significato non leggibile"
			continue
		}
		j.rememberCatalogTerm(t)
		f.addSeed(t)
		if t.relation() && !slices.ContainsFunc(p.Links, func(link csvCatalogTerm) bool { return link.SemanticID == t.SemanticID }) {
			if len(p.Links) >= csvCatalogPathLimit {
				f.Truncated = true
				continue
			}
			p.Links = append(p.Links, t)
			// A reformulation can introduce an edge on an earlier level.
			// Rebuild its index from the pinned cache without renewing quotas.
			p.Walk = nil
		}
	}
	f.Seed++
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
	f.Shared = true
	f.Direct = false
	f.Queries = []string{p.Columns[item.Ordinal].Intent}
}

func (p *CSVPipeline) national(items []TableReviewItem) {
	j := &p.Journal
	f := j.Frontier
	item := items[f.Ordinal]
	if p.Root == owlThing {
		return
	}
	level := p.Columns[f.Ordinal].Level
	if p.Walk != nil && level > 0 {
		p.nationalLevel(item, level)
	}
	if j.CatalogLabels == nil {
		j.CatalogLabels = map[string]string{}
	}
	// Discovery does not expose ranges. Only a complete Semantic receipt
	// may supply a missing class, never the label or an inferred IRI.
	for _, src := range item.Search.Sources {
		if src.RequestID == "" || src.Meaning == nil || item.Search.excludesCSVTerm(src.TermRef) {
			continue
		}
		j.CatalogLabels[src.TermRef] = src.Meaning.Label
		for _, q := range f.Queue {
			if len(q.Hops) > 0 && (level == 0 || len(q.Hops) == level) {
				j.addCatalogOption(q.Hops, src, p.pathRank(f, q.Hops))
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
				if len(q.Hops) >= j.CatalogDepth || level > 0 && len(q.Hops) != level-1 {
					continue
				}
				for _, leaf := range item.Search.Sources {
					if leaf.RequestID != "" && leaf.Meaning != nil && leaf.TermRef != edge.TermRef && !item.Search.excludesCSVTerm(leaf.TermRef) {
						j.addCatalogOption(append(slices.Clone(q.Hops), csvCatalogHop{Relation: edge.TermRef}), leaf, 1+p.pathRank(f, q.Hops))
					}
				}
			}
		}
	}
	// A national-only property may not have supplied a domain in the
	// local search. Ask for relationships with the same intent once on
	// the root. Resolve their ranges exclusively from the FIT.
	for _, leaf := range item.Search.Sources {
		if level > 1 {
			break
		}
		if leaf.RequestID == "" || leaf.Meaning == nil || item.Search.excludesCSVTerm(leaf.TermRef) {
			continue
		}
		if len(f.Gaps) >= csvCatalogPathLimit {
			f.Truncated = true
			break
		}
		f.Gaps = append(f.Gaps, csvCatalogOption{Path: []csvCatalogHop{{}}, Property: leaf})
	}
	f.Queue = nil
	j.relationHints(items)
	f.Options = slices.DeleteFunc(f.Options, func(o csvCatalogOption) bool {
		return item.Search.excludesCSVTerm(o.Property.TermRef)
	})
	j.orderCatalogOptions()
}

func (p *CSVPipeline) assess(item TableReviewItem, assess func(TableWorkOption, TableAssessInput) (TableCandidate, error), d TableDraft) error {
	j := &p.Journal
	f := j.Frontier
	opt := f.Options[f.Checked]
	if len(opt.Path) == 0 && !opt.ObjectProperty && genericRowLabel(j.CatalogLabels[opt.Property.TermRef]) {
		opt.Generic = true
	}
	if j.CatalogChecks >= csvCatalogCheckLimit {
		f.Truncated = true
		f.Checked = len(f.Options)
		return nil
	}
	src := opt.Property
	target := tableTarget(item.Ordinal, f.Root, src.TermRef)
	target.Transform = d.Start.CSV.csvTransform(item.Ordinal, src, f.TextFallback || opt.ObjectProperty || j.Command.Reading.TextOnly(item))
	target.Path = nil
	for _, h := range opt.Path {
		target.Path = append(target.Path, h.Relation)
	}
	target.Path = append(target.Path, src.TermRef)
	if opt.Generic && meaningWords(j.CatalogLabels[src.TermRef]) == "nome" && d.Start.CSV.mostlyTyped(item.Ordinal) ||
		rejectedMeaning(item.Search.RejectedMeanings, src.TermRef, target.Path) ||
		slices.ContainsFunc(p.Columns[item.Ordinal].Fits, func(fit csvCatalogFit) bool { return slices.Equal(fit.Candidate.Path, target.Path) }) ||
		slices.ContainsFunc(opt.Path, func(h csvCatalogHop) bool { return h.Class == owlThing || item.Search.excludesCSVTerm(h.Relation) }) {
		f.TextFallback = false
		f.Checked++
		return nil
	}
	ref := tableWorkCandidateRef(src)
	if src.Publication != nil {
		ref.TermRef = src.Publication.RevisionID
	}
	c, err := assess(src, TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: j.AssessmentRevision, Candidate: ref, Target: target})
	if err != nil && !withoutVerdict(err) {
		return err
	}
	j.CatalogChecks++
	if err != nil {
		f.Truncated = true
		f.TextFallback = false
		f.Checked++
		return nil
	}
	if !f.TextFallback && c.retryAsText() {
		f.TextFallback = true
		return nil
	}
	f.TextFallback = false
	f.Checked++
	s := p.Columns[item.Ordinal]
	if c.Verdict != "FIT" {
		if unavailableVocabulary(c) && len(s.Fits) == 0 {
			s.Cause = vocabularyUnavailable
		} else if s.Cause == "" {
			s.Cause = "Percorso incompatibile"
		}
		s.refuse(j.catalogOptionMeaning(opt), c)
		return nil
	}
	if len(c.Terms) != 2*len(c.Path) || !slices.Equal(c.Path, target.Path) || c.TermRef != src.TermRef {
		return ErrProfile
	}
	if opt.ObjectProperty && !c.requiresCodelist() {
		if len(s.Fits) == 0 {
			s.Cause = vocabularyUnavailable
		}
		return nil
	}
	for n, h := range opt.Path {
		relation, cl := c.Terms[1+2*n], c.Terms[2+2*n]
		if relation.Role != "LINK" || relation.SemanticID != h.Relation || cl.Role != "RANGE_CLASS" || h.Class != "" && cl.SemanticID != h.Class || item.Search.excludesCSVTerm(cl.SemanticID) || item.Search.excludesCSVTerm(h.Relation) {
			return nil
		}
		if !ValidCSVClassIRI(cl.SemanticID) || cl.SemanticID == owlThing || cl.SemanticID == f.Root {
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
	before := len(s.Fits)
	s.addFit(c, j.catalogOptionMeaning(opt), opt.Path)
	if len(s.Fits) > before {
		s.Fits[before].Generic = opt.Generic || genericQuantity(j.CatalogLabels[src.TermRef])
		if len(opt.Path) == 0 && d.Start.CSV.Pin.public() && j.CatalogLabels[src.TermRef] != "" {
			s.Fits[before].Label = j.CatalogLabels[src.TermRef]
			s.Fits[before].Description = j.CatalogMeanings[src.TermRef]
		}
	}
	return nil
}

// Rebuild only from the adopted FIT. Equal prefixes describe the same
// object unless the submitted plan explicitly distinguishes them.
func (r *CSVReading) applyCSVPaths(items []TableReviewItem) error {
	for _, item := range items {
		v := item.Disposition
		c := v.Preferred
		field := r.Fields[item.Name]
		if v.ReasonCode != CSVMeaningChosen && v.ReasonCode != csvMeaningProvisional || c == nil || field.Target != nil {
			continue
		}
		if len(c.Path) > 1 && field.Node == "" {
			if err := r.attachCSVPath(item, c); err != nil {
				return err
			}
			field = r.Fields[item.Name]
		}
		if c.requiresCodelist() && c.Codelist.Automatic && len(field.Codelist) == 0 {
			*r = r.catalogRebind(item.Name, field.Node, propertyNode(field.Node))
			field = r.Fields[item.Name]
			field.Codelist = []byte("{}")
			r.Fields[item.Name] = field
		} else if c.requiresCodelist() && len(field.Codelist) == 0 && len(c.Codelist.Schemes) == 1 && !c.Codelist.Truncated {
			// Only the confirmed plan knows which columns share a node.
			node := propertyNode(field.Node)
			*r = r.catalogRebind(item.Name, field.Node, node)
			field.Node = node
			field.Codelist = vocabularyProposal(item.Name, node, c.TermRef, c.Codelist.Schemes[0])
			r.Fields[item.Name] = field
		}
	}
	return nil
}

func (r *CSVReading) attachCSVPath(item TableReviewItem, c *TableCandidate) error {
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
	return nil
}
