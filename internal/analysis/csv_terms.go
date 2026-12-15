package analysis

import (
	"encoding/json"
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
			if t.ArtifactType != "PROPERTY" && !(p != nil && t.ArtifactType == "RELATIONSHIP") {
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
	Ordinal    int
	RevisionID string
	Version    string
	Approved   bool
}

// This journal precedes the first Onboarding revision. The original intent,
// term order, owner receipts and retry clock survive process replacement.
type CSVTerms struct {
	Checked                                                       map[string]bool
	AwaitPin                                                      bool
	Command                                                       CSVCommand
	Serial                                                        int64
	Started, Due                                                  time.Time
	Attempts                                                      int
	Stage, BatchID, RemainingBatchID, Reason                      string
	Offset, Slot, Index, Limit, Submitted, Remaining, BatchNumber int
	Missing                                                       []CSVTermUse
	Effect                                                        TableReviewEffect
	Pin                                                           *CSVPin
	OwnerVersion                                                  int64
	Added                                                         int
	Renew                                                         bool
	Refreshed                                                     map[int]TableCandidate
	ChallengeEnd                                                  time.Time `json:"-"`
}

func (j CSVTerms) CommandIntent() string { return j.Command.intent(true) }

func (j CSVTerms) Active() bool { return j.Stage != "CHANGE" }
func (j CSVTerms) Batches() int {
	limit := max(1, j.Limit)
	if j.BatchNumber == 0 {
		return (len(j.Missing) + limit - 1) / limit
	}
	return j.BatchNumber + (j.Remaining+limit-1)/limit
}

func collectCSVTerms(d TableDraft, items []TableReviewItem, cmd CSVCommand) (*CSVTerms, error) {
	b := d.Start.CSV
	j := &CSVTerms{Command: cmd, Stage: "PIN", Limit: 100, Started: time.Now().UTC()}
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
	seen := map[string]CSVTerm{}
	for n, item := range items {
		v := item.Disposition
		if v.Kind == "EXCLUDE" {
			if strings.TrimSpace(v.Reason) == "" {
				return nil, ErrInvalid
			}
			continue
		}
		c := v.Preferred
		if c == nil || c.Verdict != "FIT" {
			j.Stage, j.Reason, j.Index = "CHANGE", "NO_FIT_CANDIDATE", n
			return j, nil
		}
		if item.Ordinal != n || c.SubjectRef != class.ClassRef || c.AssessmentBinding != tableAssessmentBinding(d.Start, c.SubjectRef, d.CatalogHash) || !b.validTerms(*c, v.Publication) {
			return nil, ErrProfile
		}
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
				continue
			}
			seen[t.SemanticID] = t
			if p == nil {
				j.Missing = append(j.Missing, CSVTermUse{CSVTerm: t, Ordinal: n})
			}
		}
	}
	if len(seen) == 0 {
		return nil, ErrInvalid
	}
	return j, nil
}

// Install is applied only under the draft fence after fresh FITs for the
// exact retained paths. No evidence is carried over from an older catalog.
func (j CSVTerms) Install(d *TableDraft, items []TableReviewItem) error {
	if j.Pin == nil {
		return ErrProfile
	}
	b := *d.Start.CSV
	b.Pin, b.PracticeVersion = *j.Pin, j.OwnerVersion
	d.Start.CSV = &b
	d.CatalogHash = b.catalog()
	verified := map[string]*PublishedMatch{}
	for n, item := range items {
		if item.Disposition.Kind == "EXCLUDE" {
			continue
		}
		old, c := item.Disposition.Preferred, j.Refreshed[n]
		path, err := j.path(item, &c)
		if err != nil || old == nil || c.SubjectRef != d.RowClass.ClassRef || !slices.Equal(c.Path, path) || c.AssessmentBinding != tableAssessmentBinding(d.Start, c.SubjectRef, b.catalog()) || !b.completeTerms(c) || c.Verdict != "FIT" {
			return ErrProfile
		}
		if !time.Now().Before(c.ExpiresAt) {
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
		items[n].Disposition = TableDisposition{Kind: "PUBLISHED", Preferred: &c, Publication: pub, Reason: item.Disposition.Reason}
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
	var m RowModel
	if len(j.Command.Reading.Nodes) > 0 && json.Unmarshal(j.Command.Reading.Nodes, &m.Plan.Nodes) != nil {
		return nil, ErrInvalid
	}
	c := item.Disposition.Preferred
	if c == nil {
		return nil, ErrProfile
	}
	m.Plan.Roots = map[string]string{"record": c.SubjectRef, "dataset": j.Command.Reading.Dataset}
	if err := m.validateProjection(); err != nil {
		return nil, err
	}
	node := j.Command.Reading.Fields[item.Name].Node
	var path []string
	for _, link := range m.Paths[node] {
		p, ok := link["propertyIri"].(string)
		if !ok || link["direction"] != "FORWARD" || !ValidTableReference(p) {
			return nil, ErrInvalid
		}
		if proof != nil {
			iri, ok := link["classIri"].(string)
			if !ok || !slices.ContainsFunc(proof.Terms, func(t CSVTerm) bool { return t.ArtifactType == "CLASS" && t.SemanticID == iri }) {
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

func (j CSVTerms) needsAssessment(items []TableReviewItem) bool {
	if j.Renew {
		return true
	}
	for _, item := range items {
		if item.Disposition.Kind == "EXCLUDE" {
			continue
		}
		c := item.Disposition.Preferred
		path, err := j.path(item, c)
		if err != nil || !slices.Equal(path, c.Path) || !time.Now().Before(c.ExpiresAt) {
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
		fresh, err := collectCSVTerms(d, selected, j.Command)
		if err != nil {
			return err
		}
		if len(fresh.Missing) > 0 {
			if j.Added > len(fresh.Missing) {
				return ErrConflict
			}
			for n := 0; n < j.Added; n++ {
				if j.Missing[n].SemanticID != fresh.Missing[n].SemanticID {
					return ErrConflict
				}
				fresh.Missing[n] = j.Missing[n]
			}
			j.Missing = fresh.Missing
			j.Index = j.Added
			j.Stage = "CONTEXT"
			if j.Added > 0 {
				j.Stage = "ADOPT"
			}
			j.Renew = false
			return nil
		}
		if j.Added > 0 {
			return ErrConflict
		}
		j.Missing = nil
	}
	j.Stage, j.Renew = "READY", false
	return j.Install(&d, items)
}
