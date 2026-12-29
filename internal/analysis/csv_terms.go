package analysis

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func liveCSV(b *CSVBinding) bool { return b != nil && manifest.CSVMissingTermsEnabled() }

func (c TableClassCandidate) Meaning() string {
	var definition struct{ Text string }
	if json.Unmarshal(c.Definition, &definition) != nil {
		return ""
	}
	return tablePrefix(strings.Join(strings.Fields(definition.Text), " "), 300)
}

// RawMessage distinguishes an explicit mirror-only null from an old owner
// which did not attest membership. Never infer absence from a search miss.
type CSVTerm struct {
	SemanticID   string          `json:"semanticId"`
	ArtifactType string          `json:"artifactType"`
	Role         string          `json:"role"`
	Published    json.RawMessage `json:"published"`
	AssessRef    string          `json:"assessRef"`
	BindingHash  string          `json:"bindingHash"`
}

func (b CSVBinding) livePublication(raw json.RawMessage, iri string) (*PublishedMatch, bool) {
	if string(raw) == "null" {
		return nil, true
	}
	var p PublishedMatch
	_, ok := closedFields(raw, "semanticId", "revisionId", "semanticVersion", "publicationSetId")
	if !ok || json.Unmarshal(raw, &p) != nil || p.SemanticID != iri || !b.accepts(p) {
		return nil, false
	}
	return &p, true
}

func samePublication(p, q *PublishedMatch) bool {
	if p == nil || q == nil {
		return p == q
	}
	return p.SemanticID == q.SemanticID && p.RevisionID == q.RevisionID && p.SemanticVersion == q.SemanticVersion && p.PublicationSetID == q.PublicationSetID
}

func (b CSVBinding) validTerms(c TableCandidate, source *PublishedMatch) bool {
	if c.Verdict != "FIT" {
		return len(c.Terms) == 0
	}
	if len(c.Path) == 0 || len(c.Path) > 8 || len(c.Terms) < 2 || len(c.Terms) > 2*len(c.Path) || c.TermRef != c.Path[len(c.Path)-1] {
		return false
	}
	pub, ok := b.livePublication(c.Published, c.TermRef)
	if !ok || source != nil && !samePublication(pub, source) {
		return false
	}
	seen := map[string]bool{}
	refs := map[string]bool{}
	var path []string
	for n, t := range c.Terms {
		p, ok := b.livePublication(t.Published, t.SemanticID)
		if !ok || !ValidTableReference(t.SemanticID) || !strings.Contains(t.SemanticID, ":") || seen[t.SemanticID] || !CanonicalUUID(t.AssessRef) || refs[t.AssessRef] || !ValidBatchHash(t.BindingHash) {
			return false
		}
		seen[t.SemanticID], refs[t.AssessRef] = true, true
		switch {
		case n == 0:
			if t.Role != "ROW_CLASS" || t.ArtifactType != "CLASS" || t.SemanticID != c.SubjectRef {
				return false
			}
		case n == len(c.Terms)-1:
			if t.Role != "COLUMN" || t.ArtifactType != "PROPERTY" || t.SemanticID != c.TermRef || !samePublication(p, pub) || t.AssessRef != c.AssessRef || t.BindingHash != c.BindingHash {
				return false
			}
			path = append(path, t.SemanticID)
		case t.Role == "LINK":
			if !matchesTermKind("LINK", t.ArtifactType) {
				return false
			}
			path = append(path, t.SemanticID)
		case t.Role == "RANGE_CLASS":
			if t.ArtifactType != "CLASS" || c.Terms[n-1].Role != "LINK" {
				return false
			}
		default:
			return false
		}
	}
	return slices.Equal(path, c.Path)
}

func (b CSVBinding) completeTerms(c TableCandidate) bool {
	return b.validTerms(c, nil) && !slices.ContainsFunc(c.Terms, func(t CSVTerm) bool { return string(t.Published) == "null" })
}

type CSVTermUse struct {
	CSVTerm
	Ordinal       int
	RevisionID    string
	Version       string
	Approved      bool
	Outcome       string
	ValidationRun string
	RowVersion    int64
	Ordinals      []int
}

// This journal precedes the first Onboarding revision. The original intent,
// term order, owner receipts and retry clock survive process replacement.
type CSVTerms struct {
	Provisional                                                   []TableDisposition          `json:",omitempty"`
	ClassReview                                                   bool                        `json:",omitempty"`
	Repeated                                                      []CSVColumnRef              `json:",omitempty"`
	Chosen                                                        map[int]string              `json:",omitempty"`
	ReviewScope                                                   *CSVReviewScope             `json:"-"`
	PinColumn                                                     *int                        `json:",omitempty"`
	LinkBudgets                                                   map[int]csvLinkBudget       `json:",omitempty"`
	PastCatalogs                                                  map[string]csvCatalogBudget `json:",omitempty"`
	CatalogLabels                                                 map[string]string           `json:",omitempty"`
	CatalogMeanings                                               map[string]string           `json:",omitempty"`
	Frontier                                                      *csvCatalogFrontier         `json:",omitempty"`
	Mirror                                                        *csvCatalogMirror           `json:",omitempty"`
	CatalogDepth, CatalogReads, CatalogChecks                     int                         `json:",omitempty"`
	CatalogCache                                                  map[string][]csvCatalogTerm `json:",omitempty"`
	Unverifiable                                                  string                      `json:",omitempty"`
	Background                                                    bool                        `json:"-"`
	CatalogDiscovery, CatalogChanged                              bool                        `json:",omitempty"`
	Search                                                        *TableWorkState             `json:"-"`
	PlanOption                                                    *CSVReading                 `json:"-"`
	RowKey                                                        *CSVKeyPropertyError        `json:"-"`
	ColumnsReady, ColumnsLeft                                     int                         `json:"-"`
	Detached                                                      bool
	Pending, StoppedAt                                            string
	Recheck                                                       *CSVTerms `json:",omitempty"`
	ContextTarget                                                 string    `json:",omitempty"`
	Parents                                                       []string  `json:",omitempty"`
	Partial                                                       map[int]CSVTermUse
	History                                                       map[string]CSVTermBatch
	Recoveries                                                    []CSVTermRecovery
	LookupAdoption, RequireSuccessor                              bool
	Confirmed                                                     bool `json:",omitempty"`
	Obsolete                                                      []CSVTermUse
	Expired                                                       []CSVTermUse
	ExpiredID, ExpiredVersion                                     string
	ReviewIDs                                                     []string
	Retained, Refused                                             []CSVTermUse
	PriorIntents                                                  map[string]string
	RowClass                                                      string
	Checked                                                       map[string]bool
	AwaitPin                                                      bool
	Command                                                       CSVCommand
	Intent                                                        string
	PageVersion                                                   string
	AssessmentRevision                                            int64
	PreviousApprovals                                             []CSVTermUse
	Required                                                      []string
	Unproven                                                      string
	Serial                                                        int64
	Started, Due                                                  time.Time
	Attempts                                                      int
	ConsecutiveFailures                                           int  `json:",omitempty"`
	ServiceWait                                                   bool `json:",omitempty"` // as in CSVRevision
	StaleProofs                                                   int  `json:",omitempty"` // as in CSVRevision
	RenewProof                                                    bool `json:",omitempty"`
	RenewAll                                                      bool `json:",omitempty"` // see renewFits
	Stage, BatchID, RemainingBatchID, Reason                      string
	Offset, Slot, Index, Limit, Submitted, Remaining, BatchNumber int
	Missing                                                       []CSVTermUse
	Effect                                                        TableReviewEffect
	Pin                                                           *CSVPin
	OwnerVersion                                                  int64
	Added                                                         int
	Renew                                                         bool
	Refreshed                                                     map[int]TableCandidate
	Linked                                                        map[int]TableCandidate `json:",omitempty"`
	Renewed                                                       []renewedFit           `json:",omitempty"`
	Fits                                                          []TableCandidate       `json:",omitempty"`
	Tried                                                         int                    `json:",omitempty"`
	ChallengeEnd                                                  time.Time              `json:"-"`
}

func newCSVTerms(cmd CSVCommand, pin CSVPin, started time.Time, attempts int) *CSVTerms {
	return &CSVTerms{Command: cmd, Intent: cmd.intentHash(pin, true), Stage: "PIN", Limit: 100, Started: started, Attempts: attempts}
}

func (j CSVTerms) Active() bool { return j.Stage != "CHANGE" && j.Stage != "CHOICE" }

func (j CSVTerms) WatchesCatalog(revision int64) bool {
	if j.Active() || j.Command.ExpectedRevision != revision {
		return false
	}
	switch j.Reason {
	case "NO_FIT_CANDIDATE", CSVTermUnverifiable, CSVLinkedChoice, CSVSearchIncomplete:
		return true
	}
	return false
}
func (j CSVTerms) Batches() int {
	limit := max(1, j.Limit)
	if j.BatchNumber == 0 {
		return (len(j.Missing) + limit - 1) / limit
	}
	return j.BatchNumber + (j.Remaining+limit-1)/limit
}

// RowCsvTerms.request projects only selected destinations. IRI references
// accepted by MCP are ASCII, so sorted keys also match Java TreeMap order.
func csvPlanTerms(m RowModel, groups []CSVGroup) ([]string, map[string]string, error) {
	if m.Plan.Roots["dataset"] != csvDataset {
		return nil, nil, ErrInvalid
	}
	kinds := map[string]string{}
	valid := true
	add := func(value any, kind string) {
		id, _ := value.(string)
		old := kinds[id]
		if !ValidTableReference(id) || old != "" && old != kind && !(old == "LINK" && kind == "PROPERTY") {
			valid = false
			return
		}
		kinds[id] = kind
	}
	add(m.Plan.Roots["record"], "CLASS")
	for _, g := range groups {
		if g.Action == "INCLUDE" {
			add(g.ClassIRI, "CLASS")
		}
	}
	for _, node := range m.Plan.Nodes {
		for _, step := range node.Path {
			add(step["propertyIri"], "LINK")
			add(step["classIri"], "CLASS")
		}
	}
	for _, leaf := range m.Plan.Leaves {
		if leaf.Action == "INCLUDE" && leaf.Target["role"] != "LOCAL_KEY" {
			add(leaf.Target["propertyIri"], "PROPERTY")
		}
	}
	for _, raw := range m.Plan.ValueMaps {
		var mapp struct {
			ValueMapRef string
			Definition  struct{ Entries []struct{ Concept string } }
		}
		if json.Unmarshal(raw, &mapp) != nil {
			return nil, nil, ErrInvalid
		}
		id, ok := strings.CutSuffix(mapp.ValueMapRef, "@"+m.Catalog.PublicationSetID)
		if !ok || m.Catalog.PublicationSetID == "" {
			return nil, nil, ErrInvalid
		}
		add(id, "VALUE_MAP")
		for _, entry := range mapp.Definition.Entries {
			add(entry.Concept, "CONCEPT")
		}
	}
	if !valid || len(kinds) > 512 {
		return nil, nil, ErrInvalid
	}
	return slices.Sorted(maps.Keys(kinds)), kinds, nil
}

func collectCSVTerms(d TableDraft, items []TableReviewItem, cmd CSVCommand) (*CSVTerms, error) {
	if d.RowClass.Pipeline.planPending(items) || pendingMeaning(items) {
		return nil, ErrConflict
	}
	j := newCSVTerms(cmd, d.Start.CSV.Pin, time.Now().UTC(), 0)
	return j.collect(d, items)
}

// NeedsTerm is the only definition of a column that must reach a published
// property. The plan can keep a technical key local, without any term.
func (j CSVTerms) NeedsTerm(item TableReviewItem) bool {
	return item.Disposition.Kind != "EXCLUDE" && j.Command.Reading.Fields[item.Name].Target == nil
}

// countColumns tells how far the verification is. Excluded columns and local
// keys have nothing to verify and are never counted.
func (j *CSVTerms) countColumns(items []TableReviewItem) {
	if j.Stage != "PIN" && j.Stage != "ASSESS" && j.Frontier == nil {
		return
	}
	for n, item := range items {
		if !j.NeedsTerm(item) {
			continue
		}
		if j.Stage != "PIN" && n < j.Index {
			j.ColumnsReady++
		} else {
			j.ColumnsLeft++
		}
	}
}

func (j CSVTerms) IsKey(name string) bool {
	return slices.Contains(j.Command.Reading.Key, name) || slices.ContainsFunc(j.Command.Reading.Groups, func(g CSVGroup) bool { return slices.Contains(g.Key, name) })
}

func (j *CSVTerms) collect(d TableDraft, items []TableReviewItem) (*CSVTerms, error) {
	j.RowClass = d.RowClass.ClassRef
	b := d.Start.CSV
	var m RowModel
	m.Plan.Roots = map[string]string{"record": d.RowClass.ClassRef, "dataset": csvDataset}
	m.Catalog = b.Pin.Catalog
	m.Plan.ValueMaps = j.Command.Reading.ValueMaps
	if nodes := j.Command.Reading.Nodes; len(nodes) > 0 && json.Unmarshal(nodes, &m.Plan.Nodes) != nil {
		return nil, ErrInvalid
	}
	var class *TableClassCandidate
	for _, c := range d.RowClass.Candidates {
		if c.ClassRef == d.RowClass.ClassRef && b.UsableClass(c) {
			class = &c
			break
		}
	}
	if class == nil {
		return nil, ErrProfile
	}
	seen := map[string]CSVTermUse{}
	linked := false
	for n, item := range items {
		v := item.Disposition
		if v.Kind == "EXCLUDE" && strings.TrimSpace(v.Reason) == "" {
			return nil, ErrInvalid
		}
		if !j.NeedsTerm(item) {
			continue
		}
		if len(d.linkedOptions(j.Command.Reading, item)) > 0 {
			linked = true
			continue
		}
		c := v.Preferred
		if c == nil || c.Verdict != "FIT" {
			j.Index = n
			j.transitionTerms(noFit)
			return j, nil
		}
		if item.Ordinal != n || c.SubjectRef != class.ClassRef || c.AssessmentBinding != tableAssessmentBinding(d.Start, c.SubjectRef, d.CatalogHash) || !b.validTerms(*c, v.Publication) {
			return nil, ErrProfile
		}
		m.Plan.Leaves = append(m.Plan.Leaves, RowLeaf{Action: "INCLUDE", Target: map[string]any{"propertyIri": c.TermRef}})
		for _, t := range c.Terms {
			p, _ := b.livePublication(t.Published, t.SemanticID)
			if t.Role == "ROW_CLASS" && !samePublication(class.Publication, p) {
				return nil, ErrProfile
			}
			if old, ok := seen[t.SemanticID]; ok {
				q, _ := b.livePublication(old.Published, t.SemanticID)
				if t.ArtifactType != old.ArtifactType || !samePublication(p, q) {
					return nil, ErrProfile
				}
				old.Ordinals = append(old.Ordinals, n)
				seen[t.SemanticID] = old
				continue
			}
			seen[t.SemanticID] = CSVTermUse{CSVTerm: t, Ordinal: n, Ordinals: []int{n}}
		}
	}
	if len(seen) == 0 && !linked {
		if j.Command.Reading.hasLocalChoice() || j.Command.Reading.RowNumbers {
			return nil, ErrRecordPropertyRequired
		}
		return nil, ErrInvalid
	}
	ids, kinds, err := csvPlanTerms(m, j.Command.Reading.Groups)
	if err != nil {
		return nil, err
	}
	j.Required = ids
	if linked {
		// Nothing is missing until the paths to the linked objects are proved.
		j.Renew = true
		return j, nil
	}
	for _, id := range ids {
		t, ok := seen[id]
		if !ok {
			// A path may still need a full assessment. A standalone class
			// has no adoption authority without an exact column proof.
			if j.needsAssessment(items) {
				j.Renew = true
				return j, nil
			}
			j.Unproven = id
			j.transitionTerms(unprovenTerm)
			return j, nil
		}
		if !matchesTermKind(kinds[id], t.ArtifactType) {
			return nil, ErrProfile
		}
		if string(t.Published) == "null" {
			j.Missing = append(j.Missing, t)
		}
	}
	j.partitionReview(d)
	return j, nil
}

// The current adoption contract supplies a ROW_CLASS receipt only as
// part of a column FIT. Never manufacture a standalone proof from a hint.
// Re-collect fields on the successor pin after the category is approved.
func (j *CSVTerms) partitionReview(d TableDraft) {
	if d.RowClass.Pipeline == nil || d.RowClass.Pipeline.Pending() || len(j.Missing) < 2 {
		return
	}
	for _, term := range j.Missing {
		if term.Role == "ROW_CLASS" && term.SemanticID == d.RowClass.ClassRef {
			j.ClassReview = true
			j.Missing = []CSVTermUse{term}
			return
		}
	}
}

func matchesTermKind(kind, typ string) bool {
	return kind == typ || kind == "LINK" && (typ == "PROPERTY" || typ == "RELATIONSHIP")
}

// Installs reports whether saving j puts fresh proofs in the draft. A wait in
// READY saves only its clock, because the proofs are already there.
func (j CSVTerms) Installs(saved *CSVTerms) bool {
	return (j.Stage == "READY" || j.Stage == "CHANGE" && j.Reason == CSVMeaningLookup) && (saved == nil || saved.Stage != j.Stage || saved.Reason != j.Reason)
}

// Install is applied only under the draft fence after fresh FITs for the
// exact retained paths. No evidence is carried over from an older catalog.
func (j CSVTerms) Install(d *TableDraft, items []TableReviewItem) error {
	if j.Pin == nil {
		return ErrProfile
	}
	b := *d.Start.CSV
	if version := j.Pin.SearchVersion(); b.Pin.SearchVersion() != version {
		// PublishedSearch also proves eligibility of an approved local key.
		// The explicit version keeps CSVHistory from inferring an old intent.
		for n := range items {
			items[n].Search.SearchedIntents = nil
			items[n].Search.SearchCatalog = version
			items[n].Search.UnverifiableTerms = nil
		}
	}
	b.Pin, b.PracticeVersion = *j.Pin, j.OwnerVersion
	d.Start.CSV = &b
	d.CatalogHash = b.catalog()
	j.installFits(d)
	verified := map[string]*PublishedMatch{}
	for n, item := range j.withLinked(items) {
		if len(j.Provisional) > 0 {
			items[n].Disposition = item.Disposition
		}
		if !j.NeedsTerm(item) {
			continue
		}
		old, c := item.Disposition.Preferred, j.Refreshed[n]
		path, err := j.path(item, &c)
		if err != nil || old == nil || !c.sameReader(*old) || c.SubjectRef != d.RowClass.ClassRef || !slices.Equal(c.Path, path) || c.AssessmentBinding != tableAssessmentBinding(d.Start, c.SubjectRef, b.catalog()) || !b.completeTerms(c) || c.Verdict != "FIT" {
			return ErrProfile
		}
		if !j.proven(c) {
			return ErrTableAssessmentExpired
		}
		for _, t := range c.Terms {
			p, _ := b.livePublication(t.Published, t.SemanticID)
			if q := verified[t.SemanticID]; q != nil && !samePublication(p, q) {
				return ErrProfile
			}
			verified[t.SemanticID] = p
		}
		pub := verified[c.TermRef]
		if pub == nil || c.Origin.TermRef != "" && c.Origin.TermRef != pub.RevisionID {
			return ErrProfile
		}
		items[n].Disposition = j.installedMeaning(&items[n], c, pub, d.RowClass.MeaningCache)
	}
	if len(verified) != len(j.Required) {
		return ErrProfile
	}
	for _, id := range j.Required {
		if verified[id] == nil {
			return ErrProfile
		}
	}
	for _, t := range j.PreviousApprovals {
		if p := verified[t.SemanticID]; p != nil && (p.RevisionID != t.RevisionID || p.SemanticVersion != t.Version) {
			return ErrConflict
		}
	}
	for _, t := range j.Missing {
		p := verified[t.SemanticID]
		if !t.Approved || p == nil || t.RevisionID != p.RevisionID || t.Version != p.SemanticVersion {
			return ErrConflict
		}
	}
	for _, c := range d.RowClass.Candidates {
		if c.ClassRef == d.RowClass.ClassRef {
			c.Publication = verified[c.ClassRef]
			if c.Publication == nil {
				return ErrProfile
			}
			c.Published = publicationJSON(*c.Publication)
			d.RowClass.Candidates = []TableClassCandidate{c}
			d.RowClass.RecommendedRef = c.ClassRef
			return nil
		}
	}
	return ErrProfile
}

func (c TableCandidate) matchesCSVPublication(p *PublishedMatch) bool {
	var q PublishedMatch
	return manifest.CSVMissingTermsEnabled() && c.Origin.TermRef == "" && json.Unmarshal(c.Published, &q) == nil && samePublication(&q, p)
}

func publicationJSON(p PublishedMatch) json.RawMessage {
	raw, _ := json.Marshal(csvObject{"semanticId": p.SemanticID, "semanticVersion": p.SemanticVersion, "revisionId": p.RevisionID, "publicationSetId": p.PublicationSetID})
	return raw
}

// Resolve the same parent chain as the model verifier. An assessment of a
// direct property cannot stand in for the path declared in the reading.
func (j CSVTerms) path(item TableReviewItem, proof *TableCandidate) ([]string, error) {
	return j.Command.Reading.assessmentPath(item, proof)
}

func (r CSVReading) assessmentPath(item TableReviewItem, proof *TableCandidate) ([]string, error) {
	c := item.Disposition.Preferred
	if c == nil {
		return nil, ErrProfile
	}
	m, err := r.catalogModel(c.SubjectRef)
	if err != nil {
		return nil, err
	}
	node := r.Fields[item.Name].Node
	if proof.requiresCodelist() {
		parents := map[string]string{}
		for _, n := range m.Plan.Nodes {
			parents[n.ID] = n.Parent
		}
		for parent := propertyNode(node); parent != "record"; parent = parents[parent] {
			if parent == "" || parent == "dataset" {
				return nil, ErrProfile
			}
		}
	}
	var path []string
	for n, link := range m.Paths[node] {
		p, ok := link["propertyIri"].(string)
		if !ok || link["direction"] != "FORWARD" || !ValidTableReference(p) {
			return nil, ErrInvalid
		}
		if proof != nil {
			iri, ok := link["classIri"].(string)
			position := 2*n + 1
			if !ok || position+1 >= len(proof.Terms) {
				return nil, ErrProfile
			}
			relation, target := proof.Terms[position], proof.Terms[position+1]
			if relation.Role != "LINK" || relation.SemanticID != p ||
				target.Role != "RANGE_CLASS" || target.ArtifactType != "CLASS" || target.SemanticID != iri {
				return nil, ErrProfile
			}
		}
		path = append(path, p)
	}
	if len(path) >= 8 {
		return nil, ErrInvalid
	}
	return append(path, c.TermRef), nil
}

// A FIT used by this journal stays good while pin, practice and authority are
// unchanged: every step and the proposal check them. Semantic's expiry limits
// the adoption of a receipt, and ADOPT renews it one term at a time. A clock
// over all columns would never let a wide table finish.
func (j CSVTerms) proven(c TableCandidate) bool { return j.Started.Before(c.ExpiresAt) }

// continues tells whether the next step needs neither a person nor a new read.
func (j CSVTerms) continues() bool {
	switch j.Stage {
	case "PIN", "READY", "CHANGE", "CHOICE", "HELD":
		return false
	case "REVIEW":
		return j.Offset > 0
	}
	return !j.Background && j.Recheck == nil
}

func (j CSVTerms) needsAssessment(items []TableReviewItem) bool {
	if j.Renew {
		return true
	}
	for _, item := range items {
		if !j.NeedsTerm(item) {
			continue
		}
		c := item.Disposition.Preferred
		path, err := j.path(item, c)
		if err != nil || !slices.Equal(path, c.Path) || !j.proven(*c) {
			return true
		}
	}
	return false
}

func (j *CSVTerms) finishAssessment(d TableDraft, items []TableReviewItem) error {
	if j.Submitted == 0 {
		// Preflight after a concurrent catalog change, target refinement or
		// expiration. Preserve the prefix already acknowledged by Semantic.
		selected := slices.Clone(items)
		d.RowClass.Candidates = slices.Clone(d.RowClass.Candidates)
		for n, c := range j.Refreshed {
			selected[n].Disposition.Preferred = &c
			selected[n].Disposition.Publication, _ = d.Start.CSV.livePublication(c.Published, c.TermRef)
			for k, v := range d.RowClass.Candidates {
				if v.ClassRef == c.SubjectRef {
					v.Published = c.Terms[0].Published
					v.Publication, _ = d.Start.CSV.livePublication(v.Published, v.ClassRef)
					d.RowClass.Candidates[k] = v
				}
			}
		}
		fresh, err := (&CSVTerms{Command: j.Command, Stage: "PIN"}).collect(d, selected)
		if err != nil {
			return err
		}
		j.Required = fresh.Required
		j.ClassReview = fresh.ClassReview
		if fresh.Stage == "CHANGE" {
			j.Unproven, j.Index = fresh.Unproven, fresh.Index
			if fresh.Unproven != "" {
				j.transitionTerms(unprovenTerm)
			} else {
				j.transitionTerms(noFit)
			}
			return nil
		}
		for _, t := range fresh.Missing {
			for _, p := range j.PreviousApprovals {
				if p.SemanticID == t.SemanticID {
					return ErrConflict
				}
			}
		}
		collected := j.Retained
		if j.Added > 0 || len(j.Obsolete) > 0 {
			collected = slices.Concat(j.Missing[:j.Added], j.Obsolete)
		}
		if err := j.restoreCollection(fresh.Missing, collected); err != nil {
			return err
		}
		j.Retained = slices.Clone(collected)
		if len(j.Missing) > 0 || len(j.Obsolete) > 0 || j.ExpiredID != "" {
			j.checkRefusals()
			if j.Stage == "CHANGE" {
				return nil
			}
			j.transitionTerms(needContext)
			return nil
		}
	}
	installed := slices.Clone(items)
	if err := j.Install(&d, installed); err != nil {
		return err
	}
	if pendingMeaning(installed) {
		j.Reason = CSVMeaningLookup
	}
	j.transitionTerms(proofsComplete)
	return nil
}

// CSVCanSave compares the caller's snapshot with the latest checkpoint under the draft lock.
func CSVCanSave(head, prev *CSVRevision, next CSVRevision) bool {
	if !next.validOffers() || next.NewProposal() && next.Meaning != nil {
		return false
	}
	if head == nil {
		return prev == nil && next.NewProposal() && next.Revision == 1
	}
	if prev == nil || head.Serial != prev.Serial || head.Attempts != prev.Attempts || head.Revision != prev.Revision || head.State != prev.State || head.BasisHash != prev.BasisHash || head.OwnerVersion != prev.OwnerVersion || head.CommandKey != prev.CommandKey || head.RequestHash != prev.RequestHash {
		return false
	}
	if next.NewProposal() {
		if head.waitingRows() {
			return next.DraftRevision == head.DraftRevision+1 && next.Intent != "" && next.RequestHash != "" && next.RequestHash != head.RequestHash &&
				Digest(next.Reading) == Digest(head.Reading) && Digest(previewObject(next.Basis)) == Digest(previewObject(head.Basis)) &&
				next.Started.Equal(head.Started) && next.Attempts == head.Attempts && head.KeyReturn != nil && head.KeyBinding == head.returnBinding() && next.CommandKey == head.keyAnswerForPage() && next.CommandKey != head.CommandKey && next.Revision == head.Revision && next.BasisHash == head.BasisHash && next.OwnerVersion >= head.OwnerVersion && next.Continuation == nil
		}
		return next.CommandKey != head.CommandKey && head.Admit(next.CommandKey, next.Intent) == nil && next.Revision == head.NextRevision() && (next.OwnerVersion == head.OwnerVersion || head.State == "STALE" && head.Reading != nil && next.OwnerVersion > head.OwnerVersion)
	}
	return head.CanAdvance(next)
}
