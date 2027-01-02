package analysis

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// The queue contains a single representative per category. Equal-length
// incoming edges form a DAG. Only a potential assessment needs a full path.
type csvCategoryWalk struct {
	Queue    []csvCatalogPath
	Incoming map[string][]csvIncoming
	Expanded int
	Priority map[string]int
}

type csvIncoming struct{ From, Relation string }

func (p *CSVPipeline) linkRank(f *csvCatalogFrontier, relation string) int {
	if f == nil || len(f.Queries) == 0 {
		return 2
	}
	if meaningText(p.Journal.CatalogLabels[relation], "").matches(f.Queries[0], f.Column) {
		return 0
	}
	if slices.ContainsFunc(f.Seeds, func(t csvCatalogTerm) bool { return t.SemanticID == relation && t.relation() }) {
		return 1
	}
	return 2
}

func (p *CSVPipeline) visit(current csvCatalogPath, page []csvCatalogTerm) {
	g, j := p.Walk, &p.Journal
	g.Expanded++
	depth := len(current.Hops)
	for _, t := range page {
		if t.reviewable() {
			j.rememberCatalogTerm(t)
		}
	}
	if depth >= j.CatalogDepth {
		return
	}
	// A universal link can start at the root. Repeating it on every
	// descendant adds no category and creates arbitrary detours.
	for n, t := range slices.Concat(p.Links, page) {
		if !t.relation() || !t.reviewable() {
			continue
		}
		domains := t.Definition.DomainRefs
		if current.Class != p.Root && (slices.Contains(domains, owlThing) || t.ApplicableVia == owlThing) && !slices.Contains(domains, current.Class) {
			continue
		}
		if n < len(p.Links) &&
			!slices.Contains(domains, current.Class) && !slices.Contains(domains, owlThing) &&
			!slices.ContainsFunc(page, func(x csvCatalogTerm) bool { return x.ApplicableVia != "" && slices.Contains(domains, x.ApplicableVia) }) {
			continue
		}
		for _, target := range t.Definition.RangeRefs {
			if target == owlThing || target == p.Root || !ValidCSVClassIRI(target) {
				continue
			}
			idx := slices.IndexFunc(g.Queue, func(q csvCatalogPath) bool { return q.Class == target })
			if idx < 0 {
				if len(g.Queue) >= csvCatalogPathLimit {
					for _, s := range p.Columns {
						if s.Stage == 5 {
							s.Truncated = true
						}
					}
					continue
				}
				hops := append(slices.Clone(current.Hops), csvCatalogHop{t.SemanticID, target})
				g.Queue = append(g.Queue, csvCatalogPath{Class: target, Hops: hops})
				g.Priority[target] = 3
			} else if len(g.Queue[idx].Hops) != depth+1 {
				continue
			}
			edge := csvIncoming{current.Class, t.SemanticID}
			if slices.Contains(g.Incoming[target], edge) {
				continue
			}
			g.Incoming[target] = append(g.Incoming[target], edge)
			for _, s := range p.Columns {
				if s.Stage != 5 {
					continue
				}
				f := s.Frontier
				if f == nil {
					continue
				}
				rank := p.linkRank(f, t.SemanticID)
				if slices.Contains(f.Targets, target) {
					rank = 0
				}
				g.Priority[target] = min(g.Priority[target], rank)
			}
		}
	}
	if g.Expanded < len(g.Queue) && len(g.Queue[g.Expanded].Hops) > depth {
		slices.SortFunc(g.Queue[g.Expanded:], func(a, b csvCatalogPath) int {
			return cmp.Or(cmp.Compare(g.Priority[a.Class], g.Priority[b.Class]), cmp.Compare(a.Class, b.Class))
		})
	}
}

// Apply refusals to the requesting column only. A second edge to the
// same object is a different proposal, even when all other hops coincide.
func (g *csvCategoryWalk) paths(class string, state TableWorkState, yield func([]csvCatalogHop) bool) bool {
	if class == g.Queue[0].Class {
		return yield(nil)
	}
	if state.excludesCSVTerm(class) {
		return true
	}
	for _, edge := range g.Incoming[class] {
		if state.excludesCSVTerm(edge.Relation) {
			continue
		}
		if !g.paths(edge.From, state, func(prefix []csvCatalogHop) bool {
			if slices.ContainsFunc(prefix, func(h csvCatalogHop) bool { return h.Relation == edge.Relation }) {
				return true
			}
			return yield(append(slices.Clone(prefix), csvCatalogHop{edge.Relation, class}))
		}) {
			return false
		}
	}
	return true
}

func (p *CSVPipeline) pathRank(f *csvCatalogFrontier, path []csvCatalogHop) int {
	rank := 0
	for _, h := range path {
		score := p.linkRank(f, h.Relation)
		if score == 2 && !slices.ContainsFunc(p.Links, func(t csvCatalogTerm) bool { return t.SemanticID == h.Relation }) {
			score++
		}
		rank = rank*4 + score
	}
	return rank
}

// Take one heading or project a category page onto all active columns.
// Head is the column cursor. Expanded is the table cursor, independent of
// the number of columns and paths. The queue lives only in Walk on disk.
func (p *CSVPipeline) local(item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error), items ...TableReviewItem) error {
	j := &p.Journal
	f := j.Frontier
	if f.Seed == 0 {
		return p.seed(item, search)
	}
	if p.Walk == nil {
		p.Walk = &csvCategoryWalk{Queue: []csvCatalogPath{{Class: p.Root}}, Incoming: map[string][]csvIncoming{}, Priority: map[string]int{}}
	}
	g := p.Walk
	if f.Head >= len(g.Queue) {
		return nil
	}
	current := g.Queue[f.Head]
	if current.Class == owlThing {
		g.Queue = nil
		f.Queue = nil
		return nil
	}
	probe := csvCatalogProbe{Query: csvCatalogQuery(current.Class), Domain: current.Class}
	if j.CatalogReads >= csvCatalogReadLimit {
		if _, cached := j.CatalogCache[Digest(probe.arguments())]; !cached {
			// Leave the unvisited suffix visible. Assess already collected
			// alternatives, but never report this level as complete.
			for _, s := range p.Columns {
				if s.Stage == 5 && s.Frontier != nil {
					s.Frontier.Truncated, s.Frontier.Head = true, len(g.Queue)
				}
			}
			f.Truncated, f.Head = true, len(g.Queue)
			return nil
		}
	}
	page, err := j.readCatalog(probe, search)
	if err != nil {
		return err
	}
	if f.Head == g.Expanded {
		p.visit(current, page)
	}
	ancestors := map[string][]string{}
	for _, term := range page {
		if via := term.inheritedVia(current.Class); via != "" {
			ancestors[current.Class] = append(ancestors[current.Class], via)
		}
	}
	index := f.Head
	f.Queue = g.Queue
	if len(items) == 0 {
		items = []TableReviewItem{item}
	}
	for _, column := range items {
		s := p.Columns[column.Ordinal]
		if s == nil {
			continue
		}
		other := s.Frontier
		if column.Ordinal == item.Ordinal {
			other = f
		}
		if other == nil || other.Head != index {
			continue
		}
		// A generic, unmatched universal name cannot identify the intended
		// subject. Keep its alternatives on categories already visited for
		// other columns, but never let it drive a deeper visit.
		passive := s.Stage == 6 && s.genericOnly(other)
		if s.Stage != 5 && !passive {
			continue
		}
		j.Frontier = other
		other.Head++
		other.Truncated = other.Truncated || len(page) >= csvCatalogPage
		// The root is a subject too. In particular a correction starts
		// here without a preceding direct batch for the new intent.
		if len(current.Hops) > 0 || p.Review != nil {
			other.Ancestors = ancestors
			p.project(column, current, page, passive)
			other.Ancestors = nil
		}
		if passive && len(other.Options) > 0 && (other.Head == len(g.Queue) || len(g.Queue[other.Head].Hops) > s.Level) {
			s.Stage = 5
		}
	}
	j.Frontier = f
	return nil
}

func (s *csvColumnSearch) genericOnly(f *csvCatalogFrontier) bool {
	for _, fit := range s.Fits {
		if fit.Generic {
			continue
		}
		if !slices.ContainsFunc(f.Seeds, func(t csvCatalogTerm) bool {
			return t.SemanticID == fit.Candidate.TermRef && slices.Contains(t.Definition.DomainRefs, owlThing) && !t.meaning().matches(s.Intent, f.Column)
		}) {
			return false
		}
	}
	return len(s.Fits) > 0
}

// A class-valued property can also be the last step. Only a conditional
// Semantic receipt may turn that option into a vocabulary hypothesis.
func (p *CSVPipeline) terminal(t csvCatalogTerm) bool {
	if !t.relation() {
		return t.literal()
	}
	pin := p.Journal.Pin
	return pin != nil && pin.reduced() && manifest.CodelistEnabled()
}

func (p *CSVPipeline) project(item TableReviewItem, current csvCatalogPath, page []csvCatalogTerm, passive bool) {
	j, g := &p.Journal, p.Walk
	f := j.Frontier
	add := func(t csvCatalogTerm, seed bool) {
		if !p.terminal(t) || !t.reviewable() || item.Search.excludesCSVTerm(t.SemanticID) {
			return
		}
		matches := t.meaning().matches(f.Queries[0], f.Column)
		if !seed && !matches {
			seed = slices.ContainsFunc(f.Seeds, func(hit csvCatalogTerm) bool { return hit.SemanticID == t.SemanticID })
		}
		if !seed && !matches && (t.relation() || !slices.ContainsFunc(g.Incoming[current.Class], func(edge csvIncoming) bool { return p.linkRank(f, edge.Relation) < 2 })) {
			return
		}
		// A later category can expose a leaf missing from the root page.
		// Ask for a separate row receipt before spending checks on links.
		if p.Review != nil && len(current.Hops) > 0 && !t.relation() && !slices.Contains(f.RowTried, t.SemanticID) {
			j.addCatalogOption(nil, t.option(), 0)
		}
		// Once the class supplies a potential property, let Semantic
		// check every incoming alternative, including unlabelled matches.
		g.paths(current.Class, item.Search, func(path []csvCatalogHop) bool {
			// A receipt cannot use the same term as a bridge and its leaf.
			if slices.ContainsFunc(path, func(h csvCatalogHop) bool { return h.Relation == t.SemanticID }) {
				return true
			}
			if len(f.Options) >= csvCatalogCheckLimit {
				f.Truncated = true
				return false
			}
			generic := len(path) == 0 && !t.relation() && genericRowLabel(t.Label["it"])
			j.queueOption(csvCatalogOption{Path: path, Property: t.option(), Rank: p.pathRank(f, path), ObjectProperty: t.relation(), Generic: generic})
			return true
		})
	}
	for _, t := range f.Seeds {
		if f.applies(t, current.Class) && (!passive || slices.Contains(t.Definition.DomainRefs, owlThing)) {
			add(t, true)
		}
	}
	if !passive {
		for _, t := range page {
			add(t, false)
		}
	}
}

// Progress is a projection of the durable snapshot, never an adoption.
func (p *CSVPipeline) Progress() string {
	found := 0
	for _, s := range p.Columns {
		if s.hasSpecificFit() {
			found++
		}
	}
	activity := "Verifico i titoli delle colonne."
	if time.Now().Before(p.Retry.Due) {
		activity = "Attendo il catalogo. La ricerca riprenderà automaticamente."
	} else if p.Stage >= 6 {
		activity = "Verifico le proprietà e i collegamenti nel catalogo nazionale."
	} else if p.Walk != nil && p.Walk.Expanded > 0 {
		class := p.Walk.Queue[p.Walk.Expanded-1].Class
		activity = fmt.Sprintf("Categorie esaminate %d.", p.Walk.Expanded)
		// Without a catalog label only a technical name remains, which must not reach the person.
		if name := p.Journal.CatalogLabels[class]; name != "" {
			activity = fmt.Sprintf("Ultima categoria esaminata «%s». %s", tablePrefix(name, 60), activity)
		}
	}
	return fmt.Sprintf("Ho trovato proposte specifiche per %d colonne su %d. Senza proposta specifica %d. %s Ho fatto %d letture e %d verifiche.", found, len(p.Columns), len(p.Columns)-found, activity, p.Journal.CatalogReads, p.Journal.CatalogChecks)
}

func (g *csvCategoryWalk) reached(class string, level int) bool {
	return slices.ContainsFunc(g.Queue, func(node csvCatalogPath) bool { return node.Class == class && len(node.Hops) <= level })
}

func (p *CSVPipeline) nationalLevel(item TableReviewItem, level int) {
	f := p.Journal.Frontier
	// Materialize only this level's possible national assessments.
	f.Queue = nil
	hasLeaf := slices.ContainsFunc(item.Search.Sources, func(o TableWorkOption) bool {
		return o.RequestID != "" && o.Meaning != nil && !item.Search.excludesCSVTerm(o.TermRef)
	})
	hasGap := slices.ContainsFunc(f.Seeds, func(t csvCatalogTerm) bool {
		return p.terminal(t) && !slices.Contains(t.Definition.DomainRefs, owlThing) && slices.ContainsFunc(t.Definition.DomainRefs, func(target string) bool { return !p.Walk.reached(target, level) })
	})
	if !hasLeaf && !hasGap {
		return
	}
	for _, q := range p.Walk.Queue[:p.Walk.Expanded] {
		depth := len(q.Hops)
		if depth != level-1 && !(depth == level && hasLeaf) {
			continue
		}
		p.Walk.paths(q.Class, item.Search, func(path []csvCatalogHop) bool {
			if len(f.Queue) >= csvCatalogCheckLimit {
				f.Truncated = true
				return false
			}
			f.Queue = append(f.Queue, csvCatalogPath{Class: q.Class, Hops: path})
			return true
		})
	}
	if !hasGap {
		return
	}
	for _, q := range f.Queue {
		if len(q.Hops) != level-1 {
			continue
		}
		for _, t := range f.Seeds {
			if !p.terminal(t) || slices.Contains(t.Definition.DomainRefs, owlThing) || slices.ContainsFunc(q.Hops, func(h csvCatalogHop) bool { return h.Relation == t.SemanticID }) {
				continue
			}
			for _, target := range t.Definition.DomainRefs {
				if !ValidCSVClassIRI(target) || item.Search.excludesCSVTerm(target) || q.contains(p.Root, target) ||
					p.Walk.reached(target, level) {
					continue
				}
				if len(f.Gaps) >= csvCatalogPathLimit {
					f.Truncated = true
					break
				}
				path := append(slices.Clone(q.Hops), csvCatalogHop{Class: target})
				f.Gaps = append(f.Gaps, csvCatalogOption{Path: path, Property: t.option(), ObjectProperty: t.relation()})
			}
		}
	}
}
