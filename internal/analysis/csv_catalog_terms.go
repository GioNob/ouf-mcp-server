package analysis

import (
	"cmp"
	"context"
	"encoding/json"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Consultation returns labels and named references from the published
// definition. Semantic's pinned assessment still decides whether a path fits.
type csvCatalogTerm struct {
	SemanticID       string            `json:"semantic_id"`
	SemanticVersion  string            `json:"semantic_version"`
	RevisionID       string            `json:"revision_id"`
	PublicationSetID string            `json:"publication_set_id"`
	ArtifactType     string            `json:"artifact_type"`
	Status           string            `json:"status"`
	Label            map[string]string `json:"label"`
	ApplicableVia    string            `json:"applicableVia"`
	Definition       struct {
		Text       string   `json:"text"`
		DomainRefs []string `json:"domainRefs"`
		RangeRefs  []string `json:"rangeRefs"`
	} `json:"definition"`
}

func (t csvCatalogTerm) reviewable() bool { return strings.TrimSpace(t.Label["it"]) != "" }

func (t csvCatalogTerm) inheritedVia(domain string) string {
	if ValidCSVClassIRI(t.ApplicableVia) && t.ApplicableVia != domain {
		return t.ApplicableVia
	}
	return ""
}

func (t csvCatalogTerm) publication() PublishedMatch {
	return PublishedMatch{SemanticID: t.SemanticID, SemanticVersion: t.SemanticVersion, RevisionID: t.RevisionID, PublicationSetID: t.PublicationSetID}
}

func (w BatchWorker) csvSearchCatalog(ctx context.Context, i orchestration.Identity, sum string, d TableDraft, args csvObject, key string) ([]csvCatalogTerm, error) {
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, "semantic.search", args, key, ErrUnavailable, false)
	if err != nil {
		return nil, err
	}
	var terms []csvCatalogTerm
	if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &terms) != nil || terms == nil || len(terms) > csvCatalogPage {
		return nil, ErrProfile
	}
	for n, term := range terms {
		if term.Status != "ACTIVE" {
			// Keep the raw page size so filtering cannot hide saturation.
			terms[n] = csvCatalogTerm{}
			continue
		}
		if term.PublicationSetID != d.Start.CSV.Pin.Catalog.PublicationSetID {
			return nil, ErrTableAssessBindingStale
		}
		if !d.Start.CSV.accepts(term.publication()) {
			return nil, ErrProfile
		}
	}
	return terms, nil
}

type csvCatalogHop struct {
	Relation, Class string
}

type csvCatalogOption struct {
	Path     []csvCatalogHop
	Property TableWorkOption
	Rank     int
}

type csvCatalogPath struct {
	Class string
	Hops  []csvCatalogHop
}

type csvCatalogProbe struct {
	Query, Domain, Range, Type string
}

func (p csvCatalogProbe) arguments() csvObject {
	args := csvObject{"q": p.Query, "limit": csvCatalogPage}
	for k, v := range map[string]string{"domain": p.Domain, "range": p.Range, "type": p.Type} {
		if v != "" {
			args[k] = v
		}
	}
	return args
}

// Use the full semantic.search window: a full page cannot prove uniqueness.
// Version 2 limits for the unpaged consultation contract. Depth is frozen
// at the first search in a journal.
const (
	csvCatalogPage         = 100
	csvCatalogReadLimit    = 256
	csvCatalogCheckLimit   = 512
	csvCatalogPathLimit    = 256
	csvCatalogDefaultDepth = 3
	CSVSearchIncomplete    = "CSV_LINK_SEARCH_INCOMPLETE"
)

// One saved turn makes at most one search, discovery or assessment.
const (
	csvLinkTurns    = 192
	csvLinkWindow   = 45 * time.Second
	csvLinkRenewals = 4
)

// The old absolute End field is intentionally ignored on restore. Only
// completed work is measurable across checkpoints.
type csvLinkBudget struct {
	Renewals     int    `json:",omitempty"`
	RenewPending bool   `json:",omitempty"`
	Outcome      string `json:",omitempty"`
	Spent        time.Duration
	Turns        int
}

// Charge a new proposal only when it actually searches this column.
// Replaying or resuming a checkpoint never grants another window.
func (b csvLinkBudget) startSearch() csvLinkBudget {
	if !b.RenewPending {
		return b
	}
	if b.Renewals >= csvLinkRenewals {
		b.RenewPending, b.Outcome = false, CSVSearchIncomplete
		return b
	}
	return csvLinkBudget{Renewals: b.Renewals + 1}
}

func (j CSVTerms) SearchExhausted() bool {
	return j.Frontier != nil && j.Frontier.Renewals >= csvLinkRenewals &&
		(j.Reason == CSVSearchIncomplete || j.Reason == "NO_FIT_CANDIDATE")
}

type csvCatalogBudget struct {
	Columns       map[int]csvLinkBudget
	Reads, Checks int
}

type csvCatalogFrontier struct {
	Shared                                 bool `json:",omitempty"`
	PlanChecked, HintsChecked, HadRelation bool
	DirectOnly                             bool `json:",omitempty"`
	csvLinkBudget
	Relations                        map[string][]BatchCandidate `json:",omitempty"`
	Ordinal                          int
	Root, Destination, Column        string
	Queries, Targets                 []string
	LeafQueries                      []string
	Queue                            []csvCatalogPath
	Probes                           []csvCatalogProbe
	Ancestors                        map[string][]string
	Head, Probe, Seed, Checked       int
	PlanIndex                        int
	Direct, Truncated, SeedTruncated bool
	Options                          []csvCatalogOption
	Fits                             []csvCatalogFit
	Seeds                            []csvCatalogTerm
	Gaps                             []csvCatalogOption
}

type csvCatalogFit struct {
	Candidate TableCandidate
	Path      []csvCatalogHop
	Reading   CSVReading `json:"-"`
	Node      string
	Role      string
	Label     string
}

func csvCatalogSearchable(d TableDraft, reading CSVReading, item TableReviewItem) bool {
	return reading.Fields[item.Name].Target == nil && liveCSV(d.Start.CSV) && d.Start.CSV.Searchable(item.Disposition) && item.Search.PublishedSearch
}

func (r CSVReading) requestsLink(item TableReviewItem) bool {
	field := r.Fields[item.Name]
	return item.Disposition.Kind != "EXCLUDE" && field.Target == nil && field.Node != "" && field.Node != "record" && field.Node != "dataset"
}

func (j *CSVTerms) beginCatalogSearch(d TableDraft, item TableReviewItem, columns ...TableReviewItem) {
	if j.CatalogDepth == 0 {
		j.CatalogDepth = csvCatalogDefaultDepth
		if depth, err := strconv.Atoi(os.Getenv("OUF_MCP_CSV_LINK_MAX_DEPTH")); err == nil && depth >= 1 && depth <= csvCatalogDefaultDepth {
			j.CatalogDepth = depth
		}
	}
	f := &csvCatalogFrontier{csvLinkBudget: j.LinkBudgets[item.Ordinal].startSearch(), Ordinal: item.Ordinal, Column: item.Name, Root: d.RowClass.ClassRef, Direct: true}
	// A batch miss on the row class says nothing about a linked domain.
	// Reuse authored wording only from the current publication.
	queries := []string{item.Search.Intent, ColumnIntent(item.Name)}
	queries = append(queries, item.Search.onCSVCatalog(d.Start.CSV.Pin).SearchedIntents...)
	for _, raw := range queries {
		query := tablePrefix(NormalizeBatchIntent(raw), 256)
		if query != "" && !slices.ContainsFunc(f.Queries, func(s string) bool { return strings.EqualFold(s, query) }) {
			f.Queries = append(f.Queries, query)
		}
	}
	// A compound intent may start with another column's heading. Reuse
	// its published wording only for the value on a linked subject.
	for _, other := range columns {
		heading := strings.ToLower(NormalizeBatchIntent(ColumnIntent(other.Name)))
		if j.Command.Reading.chosen(other.Name, other.Disposition) != "" || heading == "" || other.Name == item.Name || !slices.ContainsFunc(f.Queries, func(q string) bool {
			return strings.HasPrefix(strings.ToLower(q), heading+" ")
		}) {
			continue
		}
		for _, raw := range other.Search.onCSVCatalog(d.Start.CSV.Pin).SearchedIntents {
			q := tablePrefix(NormalizeBatchIntent(raw), 256)
			if q != "" && !strings.Contains(q, " ") && !slices.Contains(f.Queries, q) && !slices.Contains(f.LeafQueries, q) {
				f.LeafQueries = append(f.LeafQueries, q)
			}
		}
	}
	if node := j.Command.Reading.Fields[item.Name].Node; node != "" && node != "record" {
		if paths, err := j.Command.Reading.catalogModel(f.Root); err == nil {
			if path := paths.Paths[node]; len(path) > 0 {
				f.Destination, _ = path[len(path)-1]["classIri"].(string)
			}
		}
	}
	if ValidCSVClassIRI(f.Destination) && f.Destination != f.Root {
		f.Targets = append(f.Targets, f.Destination)
	}
	f.Queue = []csvCatalogPath{{Class: f.Root}}
	j.Frontier = f
	j.CatalogLabels, j.CatalogMeanings = map[string]string{}, map[string]string{}
	j.transitionTerms(searchCatalog)
}

func (j *CSVTerms) catalogSearchStep(d TableDraft, item TableReviewItem, search func(csvObject) ([]csvCatalogTerm, error)) error {
	searchState := item.Search.onCSVCatalog(d.Start.CSV.Pin)
	f := j.Frontier
	if f == nil || f.Ordinal != item.Ordinal || f.Root != d.RowClass.ClassRef {
		return ErrConflict
	}
	if j.Stage == "SEARCH" && f.Seed < len(f.Queries) {
		probe := csvCatalogProbe{Query: f.Queries[f.Seed], Type: "PROPERTY", Domain: f.Destination}
		terms, err := j.readCatalog(probe, search)
		if err != nil {
			return err
		}
		f.Seed++
		f.SeedTruncated, f.Truncated = f.SeedTruncated || f.Truncated, false
		for _, t := range terms {
			if !t.literal() || t.SemanticID == j.Unverifiable || searchState.excludesCSVTerm(t.SemanticID) {
				continue
			}
			f.addSeed(t)
		}
		return nil
	}
	return j.expandCatalog(searchState, search)
}

const owlThing = "http://www.w3.org/2002/07/owl#Thing"

func (f *csvCatalogFrontier) addSeed(t csvCatalogTerm) {
	if slices.ContainsFunc(f.Seeds, func(prop csvCatalogTerm) bool { return prop.SemanticID == t.SemanticID }) {
		return
	}
	f.Seeds = append(f.Seeds, t)
	for _, target := range t.Definition.DomainRefs {
		if ValidCSVClassIRI(target) && target != owlThing && target != f.Root && !slices.Contains(f.Targets, target) {
			f.Targets = append(f.Targets, target)
		}
	}
}

// Unconstrained hits need a compatible subject. Domain-filtered pages
// already carry Semantic's decision, including applicableVia.
func (f *csvCatalogFrontier) applies(t csvCatalogTerm, class string) bool {
	return slices.ContainsFunc(t.Definition.DomainRefs, func(d string) bool {
		return d == class || d == owlThing || slices.Contains(f.Ancestors[class], d)
	})
}

func (j *CSVTerms) expandCatalog(searchState TableWorkState, search func(csvObject) ([]csvCatalogTerm, error)) error {
	f := j.Frontier
	if f.Head >= len(f.Queue) {
		j.orderCatalogOptions()
		j.transitionTerms(assessCatalog)
		return nil
	}
	current := f.Queue[f.Head]
	// Matching object properties supply bridge domains. Expanding their
	// generic ancestors as free text fans out to unrelated branches.
	targeted := len(f.Targets) > 0 && slices.ContainsFunc(f.Seeds, csvCatalogTerm.relation)
	if f.Probe == 0 {
		leaf := f.Destination == "" || f.Destination == current.Class
		f.Probes = nil
		if leaf && (f.Direct || len(current.Hops) > 0) && (!f.Shared || len(f.Seeds) > 0) {
			queries := f.Queries
			if len(current.Hops) > 0 {
				queries = slices.Concat(queries, f.LeafQueries)
			}
			for _, q := range queries {
				f.Probes = append(f.Probes, csvCatalogProbe{Query: q, Type: "PROPERTY", Domain: current.Class})
			}
		}
		if !f.Direct && (len(current.Hops) < j.CatalogDepth || f.Shared) {
			// Domain compatibility is a filter, not a textual match. A
			// relation may mention the intent but not the subject IRI.
			if !f.Shared {
				for _, q := range f.Queries {
					f.Probes = append(f.Probes, csvCatalogProbe{Query: q, Domain: current.Class})
				}
			}
			if !targeted || f.Shared {
				f.Probes = append(f.Probes, csvCatalogProbe{Query: csvCatalogQuery(current.Class), Domain: current.Class})
				for _, via := range f.Ancestors[current.Class] {
					f.Probes = append(f.Probes, csvCatalogProbe{Query: csvCatalogQuery(via), Domain: current.Class})
				}
			}
			for _, target := range f.Targets {
				if len(current.Hops) < j.CatalogDepth && !current.contains(f.Root, target) {
					f.Probes = append(f.Probes, csvCatalogProbe{Query: csvCatalogQuery(target), Domain: current.Class, Range: target})
				}
			}
		}
	}
	if f.Probe >= len(f.Probes) {
		j.finishDomain(current)
		return nil
	}
	probe := f.Probes[f.Probe]
	terms, err := j.readCatalog(probe, search)
	if err != nil {
		return err
	}
	for n, term := range terms {
		if !term.reviewable() && !term.literal() || term.SemanticID == j.Unverifiable || searchState.excludesCSVTerm(term.SemanticID) {
			continue
		}
		j.rememberCatalogTerm(term)
		if via := term.inheritedVia(current.Class); !targeted && via != "" && !slices.Contains(f.Ancestors[current.Class], via) {
			if f.Ancestors == nil {
				f.Ancestors = map[string][]string{}
			}
			f.Ancestors[current.Class] = append(f.Ancestors[current.Class], via)
			if !f.Direct && len(current.Hops) < j.CatalogDepth {
				p := csvCatalogProbe{Query: csvCatalogQuery(via), Domain: current.Class}
				if !slices.Contains(f.Probes, p) {
					f.Probes = append(f.Probes, p)
				}
			}
		}
		if term.literal() && !term.relation() && (probe.Type == "PROPERTY" || f.Shared && len(current.Hops) > 0 && (f.seedLink(current) || term.meaning().matches(f.Queries[0], f.Column))) {
			pub := term.publication()
			j.addCatalogOption(current.Hops, TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}, n+f.Probe*csvCatalogPage)
		} else if probe.Type == "" && term.relation() {
			j.follow(current, term, probe.Range)
		}
	}
	f.Probe++
	if f.Shared && f.Probe == len(f.Probes) {
		j.finishDomain(current)
	}
	return nil
}

func (f *csvCatalogFrontier) seedLink(current csvCatalogPath) bool {
	return slices.ContainsFunc(f.Seeds, func(t csvCatalogTerm) bool {
		return t.relation() && t.SemanticID == current.Hops[len(current.Hops)-1].Relation
	})
}

func (j *CSVTerms) finishDomain(current csvCatalogPath) {
	f := j.Frontier
	if f.Shared && len(current.Hops) > 0 {
		for _, t := range f.Seeds {
			if !t.relation() && f.applies(t, current.Class) {
				pub := t.publication()
				j.addCatalogOption(current.Hops, TableWorkOption{TermRef: t.SemanticID, Publication: &pub}, 0)
			}
		}
	}
	if !f.Direct && len(current.Hops) < j.CatalogDepth {
		// Only missing named leaf domains need a national bridge.
		seeds := f.Seeds
		if f.Shared {
			f.Seeds = slices.DeleteFunc(slices.Clone(seeds), func(t csvCatalogTerm) bool {
				return t.relation() || slices.Contains(t.Definition.DomainRefs, owlThing)
			})
		}
		j.noteCatalogGaps(current)
		f.Seeds = seeds
	}
	f.Head++
	f.Probe = 0
	if f.Shared && f.Head == len(f.Queue) {
		j.orderCatalogOptions()
	}
}

func (j *CSVTerms) follow(current csvCatalogPath, term csvCatalogTerm, requested string) {
	f := j.Frontier
	if len(current.Hops) >= j.CatalogDepth {
		return
	}
	ranges := term.Definition.RangeRefs
	if requested != "" {
		// Semantic has proved this destination compatible, including
		// descendants of the declared range.
		ranges = []string{requested}
	}
	for _, target := range ranges {
		if !ValidCSVClassIRI(target) || current.contains(f.Root, target) || slices.ContainsFunc(current.Hops, func(h csvCatalogHop) bool { return h.Relation == term.SemanticID }) {
			continue
		}
		hops := append(slices.Clone(current.Hops), csvCatalogHop{term.SemanticID, target})
		if !slices.ContainsFunc(f.Queue, func(path csvCatalogPath) bool { return slices.Equal(path.Hops, hops) }) {
			if len(f.Queue) == csvCatalogPathLimit {
				f.Truncated = true
				break
			}
			f.Queue = append(f.Queue, csvCatalogPath{Class: target, Hops: hops})
		}
	}
}

func (j *CSVTerms) readCatalog(probe csvCatalogProbe, search func(csvObject) ([]csvCatalogTerm, error)) ([]csvCatalogTerm, error) {
	args := probe.arguments()
	key := Digest(args)
	terms, cached := j.CatalogCache[key]
	if !cached {
		if j.CatalogReads >= csvCatalogReadLimit {
			j.Frontier.Truncated = true
			return nil, nil
		}
		var err error
		terms, err = search(args)
		if err != nil {
			return nil, err
		}
		j.CatalogReads++
		if j.CatalogCache == nil {
			j.CatalogCache = map[string][]csvCatalogTerm{}
		}
		j.CatalogCache[key] = terms
	}
	j.Frontier.Truncated = j.Frontier.Truncated || len(terms) >= csvCatalogPage
	return terms, nil
}

func (t csvCatalogTerm) literal() bool {
	return t.ArtifactType == "PROPERTY"
}

func (t csvCatalogTerm) relation() bool {
	return t.ArtifactType == "RELATIONSHIP" || t.ArtifactType == "PROPERTY" && slices.ContainsFunc(t.Definition.RangeRefs, func(iri string) bool {
		// The catalog can represent an object property as PROPERTY.
		// Datatype ranges do not name objects.
		return ValidCSVClassIRI(iri) && !strings.HasPrefix(iri, "http://www.w3.org/2001/XMLSchema#") &&
			iri != "http://www.w3.org/2000/01/rdf-schema#Literal" &&
			iri != "http://www.w3.org/1999/02/22-rdf-syntax-ns#langString"
	})
}

func (j *CSVTerms) rememberCatalogTerm(t csvCatalogTerm) {
	if j.CatalogLabels == nil {
		j.CatalogLabels = map[string]string{}
	}
	if j.CatalogMeanings == nil {
		j.CatalogMeanings = map[string]string{}
	}
	j.CatalogLabels[t.SemanticID] = t.meaning().Label
	j.CatalogMeanings[t.SemanticID] = tablePrefix(strings.Join(strings.Fields(t.Definition.Text), " "), 130)
}

func csvCatalogQuery(iri string) string {
	// Shared URL trigrams can saturate a page. Keep exact IRIs in filters.
	if !strings.Contains(iri, "://") && len([]rune(iri)) <= 256 {
		return iri
	}
	if local := iri[strings.LastIndexAny(iri, "/#:")+1:]; local != "" {
		return tablePrefix(local, 256)
	}
	return tablePrefix(iri, 256)
}

func (p csvCatalogPath) contains(root, class string) bool {
	return class == root || slices.ContainsFunc(p.Hops, func(h csvCatalogHop) bool { return h.Class == class })
}

func (j *CSVTerms) addCatalogOption(path []csvCatalogHop, property TableWorkOption, rank int) {
	f := j.Frontier
	if slices.ContainsFunc(f.Options, func(o csvCatalogOption) bool {
		return o.Property.TermRef == property.TermRef && slices.Equal(o.Path, path)
	}) {
		return
	}
	if len(f.Options) >= csvCatalogCheckLimit {
		f.Truncated = true
		return
	}
	f.Options = append(f.Options, csvCatalogOption{Path: path, Property: property, Rank: rank})
}

func (j *CSVTerms) orderCatalogOptions() {
	slices.SortStableFunc(j.Frontier.Options, func(a, b csvCatalogOption) int {
		if n := cmp.Compare(len(a.Path), len(b.Path)); n != 0 {
			return n
		}
		if n := cmp.Compare(a.Rank, b.Rank); n != 0 {
			return n
		}
		for n, hop := range a.Path {
			if c := cmp.Compare(hop.Relation, b.Path[n].Relation); c != 0 {
				return c
			}
			if c := cmp.Compare(hop.Class, b.Path[n].Class); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.Property.TermRef, b.Property.TermRef)
	})
}
