package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// LOOKUP gathers labels. Only an explicit decision can leave the offer
// state with an accepted meaning, even for an exact match.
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
	// Private checkpoint provenance. SafeMeanings removes it from the wire.
	FromCatalog bool `json:"fromCatalog,omitempty"`
}

// Path includes the leaf property. Pre-path checkpoints recorded only
// the IRI, so interpret those refusals as direct assignments.
func meaningPathKey(term string, path []string) string {
	if len(path) == 0 {
		path = []string{term}
	}
	return Digest([]any{term, path})
}

func rejectedMeaning(rejected []string, term string, path []string) bool {
	return len(rejected) > 0 && (slices.Contains(rejected, meaningPathKey(term, path)) || len(path) <= 1 && slices.Contains(rejected, term))
}

func (d TableDisposition) meaningCandidate(o CSVMeaningOption) *TableCandidate {
	matches := func(c *TableCandidate) bool { return c != nil && c.AssessRef == o.AssessRef && c.TermRef == o.TermRef }
	if matches(d.Preferred) {
		return d.Preferred
	}
	for n := range d.Alternatives {
		if matches(&d.Alternatives[n]) {
			return &d.Alternatives[n]
		}
	}
	return nil
}

func (s *TableWorkState) RejectMeanings(v TableDisposition) {
	for _, o := range v.MeaningOptions {
		if c := v.meaningCandidate(o); c != nil && !rejectedMeaning(s.RejectedMeanings, c.TermRef, c.Path) {
			s.RejectedMeanings = append(s.RejectedMeanings, meaningPathKey(c.TermRef, c.Path))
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

const csvLabelMatch = "CSV_LABEL_MATCH"
const absentLabel = "Etichetta assente · "

func (t csvCatalogTerm) meaning() CSVMeaningText {
	label := strings.Join(strings.Fields(t.Label["it"]), " ")
	if label == "" {
		label = absentLabel + t.SemanticID
	}
	m := meaningText(label, t.Definition.Text)
	m.FromCatalog = m.Definition != ""
	return m
}

func meaningText(label, definition string) CSVMeaningText {
	label = strings.Join(strings.Fields(label), " ")
	short := tablePrefix(label, 90)
	return CSVMeaningText{Label: short, Definition: tablePrefix(strings.Join(strings.Fields(definition), " "), 130), Truncated: short != label}
}

func discoveryMeaning(c BatchCandidate) *CSVMeaningText {
	if c.Label == c.Term || strings.TrimSpace(c.Label) == "" {
		return nil
	}
	m := meaningText(c.Label, SafeMatchDescription(c.Reason))
	m.Truncated = m.Truncated || slices.Contains(c.TruncatedFields, "label")
	return &m
}

// One projection for chat and the THS plan. Renewing a FIT can erase the
// discovery request ID. Only a verified catalog definition can carry free
// text. Keep the person's own explanation separate from discovery reasons.
func (d TableDisposition) SafeMeanings() TableDisposition {
	d.MeaningOptions = slices.Clone(d.MeaningOptions)
	for n := range d.MeaningOptions {
		o := &d.MeaningOptions[n]
		if !o.FromCatalog {
			o.Definition = SafeMatchDescription(o.Definition)
		}
		o.FromCatalog = false
	}
	filter := func(c *TableCandidate) {
		c.ReasonCodes = slices.DeleteFunc(slices.Clone(c.ReasonCodes), func(code string) bool {
			switch code {
			case "TABLE_ASSESSMENT_REQUIRED", "RANGE_MISMATCH", "DOMAIN_MISMATCH":
				return false
			default:
				return SafeMatchDescription(code) == ""
			}
		})
	}
	if d.Preferred != nil && len(d.Preferred.ReasonCodes) > 0 {
		c := *d.Preferred
		filter(&c)
		d.Preferred = &c
	}
	d.Alternatives = slices.Clone(d.Alternatives)
	for n := range d.Alternatives {
		filter(&d.Alternatives[n])
	}
	return d
}

func (d TableDisposition) hasMeaning() bool {
	if d.ReasonCode != CSVMeaningChosen && d.ReasonCode != csvMeaningProvisional || strings.TrimSpace(d.Reason) == "" || len(d.MeaningOptions) != 1 {
		return false
	}
	o := d.MeaningOptions[0]
	if o.TermRef == "" || strings.TrimSpace(o.Label) == "" || d.Publication != nil && d.Publication.SemanticID != o.TermRef {
		return false
	}
	if c := d.Preferred; c != nil {
		return c.TermRef == o.TermRef && c.AssessRef != "" && c.AssessRef == o.AssessRef
	}
	return d.Publication != nil
}

// The existing row model carries the verified label in the leaf reason.
// Keep the original human explanation separate when reconstructing a reading.
func (d TableDisposition) meaningPrefix() string {
	if d.Preferred == nil || !d.hasMeaning() {
		return ""
	}
	return "«" + d.MeaningOptions[0].Label + "» "
}

func (d TableDisposition) NeedsMeaning() bool {
	if d.ReasonCode == csvLabelMatch || d.Kind == "CANDIDATE" && (d.ReasonCode == CSVMeaningLookup || d.ReasonCode == CSVMeaningRequired) {
		return true
	}
	c := d.Preferred
	return (d.Kind == "PUBLISHED" || d.Kind == "CANDIDATE") && c != nil && c.Verdict == "FIT" && c.needsPropertyChoice() && !d.hasMeaning()
}

func pendingMeaning(items []TableReviewItem) bool {
	return slices.ContainsFunc(items, func(i TableReviewItem) bool { return i.Disposition.NeedsMeaning() })
}

// A FIT alone only starts consultation. Every completed choice binds the
// description and reason to the precise candidate and current receipt.
func csvChoice(c TableCandidate, p *PublishedMatch, alternatives []TableCandidate, m CSVMeaningText, code, reason string) TableDisposition {
	v := TableDisposition{Kind: "CANDIDATE", Preferred: &c, Publication: p, Alternatives: alternatives, ReasonCode: CSVMeaningLookup}
	// A person's choice already binds the FIT. The missing label blocks
	// delivery, but cannot reopen the competition among candidates.
	if code == CSVMeaningChosen && strings.TrimSpace(reason) != "" && strings.TrimSpace(m.Label) == "" {
		v.ReasonCode, v.Reason = code, strings.TrimSpace(reason)
		if p != nil {
			v.Kind = "PUBLISHED"
		}
		return v
	}
	if strings.TrimSpace(m.Label) == "" || code == "" {
		return v
	}
	v.MeaningOptions = []CSVMeaningOption{{c.TermRef, c.AssessRef, m}}
	v.ReasonCode, v.Reason = code, strings.TrimSpace(reason)
	if !v.hasMeaning() {
		v.ReasonCode, v.Reason = CSVMeaningRequired, ""
		return v
	}
	if p != nil {
		v.Kind = "PUBLISHED"
	}
	return v
}

func (o *TableWorkOption) retainMeaning(v TableDisposition) {
	if v.hasMeaning() {
		o.MeaningIRI, o.MeaningCode, o.MeaningReason = v.Preferred.TermRef, v.ReasonCode, v.Reason
		o.Meaning = &v.MeaningOptions[0].CSVMeaningText
	}
}

func (o TableWorkOption) renewMeaning(c TableCandidate) (TableDisposition, bool) {
	if o.Target == nil || !slices.Equal(o.Target.Path, c.Path) || o.Meaning == nil || o.MeaningIRI != c.TermRef || o.Publication.SemanticID != c.TermRef || c.Verdict != "FIT" || !c.needsPropertyChoice() {
		return TableDisposition{}, false
	}
	v := csvChoice(c, o.Publication, nil, *o.Meaning, o.MeaningCode, o.MeaningReason)
	return v, v.hasMeaning()
}

func sameMeaningVersion(p, q *PublishedMatch) bool {
	return p != nil && q != nil && p.SemanticID == q.SemanticID && p.RevisionID == q.RevisionID && p.SemanticVersion == q.SemanticVersion
}

func (j CSVTerms) installedMeaning(item *TableReviewItem, c TableCandidate, p *PublishedMatch, cache map[string]CSVMeaningText) TableDisposition {
	prior := item.Disposition
	// A mirror candidate gains its first publication through the approved
	// receipt, which replaces requestId/candidateId in the renewed proof.
	adopted := prior.Publication == nil && prior.Preferred != nil && prior.Preferred.TermRef == c.TermRef &&
		prior.Preferred.Origin.RequestID != "" && prior.Preferred.Origin.CandidateID != "" &&
		slices.ContainsFunc(slices.Concat(j.Missing, j.PreviousApprovals), func(t CSVTermUse) bool {
			return t.Approved && t.SemanticID == c.TermRef && t.RevisionID == p.RevisionID && t.Version == p.SemanticVersion
		})
	same := sameMeaningVersion(prior.Publication, p)
	if prior.Preferred != nil && !slices.Equal(prior.Preferred.Path, c.Path) {
		same, adopted = false, false
	}
	if !same {
		item.Search.MeaningOrigin = nil
	}
	if prev := prior.Preferred; prev != nil && (same || adopted) && prev.Origin.RequestID != "" {
		item.Search.MeaningOrigin = &prev.Origin
	}
	if prior.ReasonCode == CSVMeaningChosen && (same || adopted) {
		if reason := strings.TrimSpace(j.Command.Reading.Fields[item.Name].Reason); reason != "" {
			prior.Reason = reason
		}
	}
	if prior.ReasonCode == CSVMeaningChosen && !prior.hasMeaning() && (same || adopted) {
		return csvChoice(c, p, nil, cache[meaningKey(*p)], CSVMeaningChosen, prior.Reason)
	}
	if prior.hasMeaning() && (same || adopted) {
		return csvChoice(c, p, nil, prior.MeaningOptions[0].CSVMeaningText, prior.ReasonCode, prior.Reason)
	}
	for _, terms := range j.CatalogCache {
		for _, t := range terms {
			pub := t.publication()
			if t.Status == "ACTIVE" && t.ArtifactType == "PROPERTY" && samePublication(&pub, p) {
				return j.singleMeaning(*item, c, p, t.meaning())
			}
		}
	}
	if m, ok := cache[meaningKey(*p)]; ok {
		return j.singleMeaning(*item, c, p, m)
	}
	var m CSVMeaningText
	if prior.Publication == nil || sameMeaningVersion(prior.Publication, p) {
		m = sourceMeaning(c, p, item.Search.Sources)
	}
	if linked, ok := j.Linked[item.Ordinal]; ok && m.Label == "" && linked.TermRef == c.TermRef && prior.Publication == nil {
		m = sourceMeaning(linked, p, item.Search.Sources)
		if linked.Origin.RequestID != "" {
			item.Search.MeaningOrigin = &linked.Origin
		}
	}
	return j.singleMeaning(*item, c, p, m)
}

func (j CSVTerms) singleMeaning(item TableReviewItem, c TableCandidate, p *PublishedMatch, m CSVMeaningText) TableDisposition {
	code, reason := CSVMeaningRequired, ""
	if j.Chosen[item.Ordinal] == meaningVersion(*p, c.Path) {
		code, reason = CSVMeaningChosen, "La persona ha scelto questa definizione tra le alternative del catalogo."
	}
	return csvChoice(c, p, nil, m, code, reason)
}

func meaningVersion(p PublishedMatch, path []string) string {
	return Digest([]any{p.SemanticID, p.RevisionID, p.SemanticVersion, path})
}

func sourceMeaning(c TableCandidate, p *PublishedMatch, sources []TableWorkOption) CSVMeaningText {
	for _, s := range sources {
		if s.TermRef != c.TermRef || s.Meaning == nil {
			continue
		}
		if s.MeaningIRI != "" && (!sameMeaningVersion(p, s.Publication) || s.MeaningIRI != c.TermRef) {
			continue
		}
		if c.Origin.RequestID != "" && c.Origin.RequestID == s.RequestID && c.Origin.CandidateID != "" && c.Origin.CandidateID == s.CandidateID || samePublication(p, s.Publication) && p != nil && c.Origin.TermRef == p.RevisionID {
			return *s.Meaning
		}
	}
	return CSVMeaningText{}
}

func meaningWords(s string) string {
	return strings.Join(strings.FieldsFunc(strings.ToLower(ColumnIntent(s)), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) && !unicode.IsMark(r) }), " ")
}

func (m CSVMeaningText) matches(name, original string) bool {
	label := meaningWords(m.Label)
	return !strings.HasPrefix(m.Label, absentLabel) && !m.Truncated && label != "" && (label == meaningWords(name) || label == meaningWords(original))
}

func meaningKey(p PublishedMatch) string {
	return Digest([]string{p.SemanticID, p.RevisionID, p.SemanticVersion, p.PublicationSetID})
}

func lookupBatch(items []TableReviewItem) []TableItem {
	var batch []TableItem
	for _, item := range items {
		if v := item.Disposition; v.NeedsMeaning() && v.ReasonCode != CSVMeaningRequired {
			batch = append(batch, TableItem{Ordinal: item.Ordinal, Name: item.Name, OriginalIntent: item.OriginalIntent, Disposition: v, Sources: item.Search.Sources, SearchedIntents: item.Search.CSVHistory(item.Name), RejectedMeanings: item.Search.RejectedMeanings})
			if len(batch) == BatchMaxItems {
				break
			}
		}
	}
	return batch
}

func (d *TableDraft) resolveMeanings(search func(csvObject) ([]csvCatalogTerm, error)) []int {
	return d.lookupMeanings(search, nil)
}

func (d *TableDraft) lookupMeanings(search func(csvObject) ([]csvCatalogTerm, error), exact func(PublishedMatch) (csvCatalogTerm, error)) []int {
	cache := map[string]CSVMeaningText{}
	for k, v := range d.RowClass.MeaningCache {
		cache[k] = v
	}
	remember := func(terms []csvCatalogTerm) {
		for _, t := range terms {
			if t.Status == "ACTIVE" && t.ArtifactType == "PROPERTY" && d.Start.CSV.accepts(t.publication()) {
				cache[meaningKey(t.publication())] = t.meaning()
			}
		}
	}
	queried := map[string]bool{}
	var changed []int
	for n := range d.Items {
		item := &d.Items[n]
		v := item.Disposition
		if !v.NeedsMeaning() || v.Preferred == nil {
			continue
		}
		if v.ReasonCode == CSVMeaningRequired && !slices.ContainsFunc(v.MeaningOptions, func(o CSVMeaningOption) bool { return o.Label == "" }) {
			continue
		}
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
		candidates := append([]TableCandidate{*v.Preferred}, v.Alternatives...)
		chosen := v.ReasonCode == CSVMeaningChosen && strings.TrimSpace(v.Reason) != ""
		if chosen {
			candidates = candidates[:1]
		}
		var options []CSVMeaningOption
		var fit []int
		var publication *PublishedMatch
		incomplete := false
		for index, c := range candidates {
			if c.Verdict != "FIT" || !c.needsPropertyChoice() || rejectedMeaning(item.RejectedMeanings, c.TermRef, c.Path) || d.Terms != nil && d.Terms.refuses(c) {
				continue
			}
			p := d.Start.CSV.OriginalProperty(c, item.Sources)
			if index == 0 && p == nil && v.Publication != nil && v.Publication.SemanticID == c.TermRef && d.Start.CSV.accepts(*v.Publication) && (v.Publication.RevisionID == c.Origin.TermRef || c.matchesCSVPublication(v.Publication)) {
				p = v.Publication
			}
			desc := sourceMeaning(c, p, item.Sources)
			if p != nil && desc.Label == "" {
				k := meaningKey(*p)
				if cache[k].Label == "" {
					switch {
					case exact != nil && !queried[k]:
						queried[k] = true
						if t, err := exact(*p); err == nil {
							remember([]csvCatalogTerm{t})
						}
					case exact == nil && search != nil && probe.Query != "" && !queried[key]:
						queried[key] = true
						if terms, err := search(probe.arguments()); err == nil {
							remember(terms)
						}
					}
				}
				desc = cache[k]
				if desc.Label != "" && len(d.RowClass.MeaningCache) < 512*BatchMaxItems {
					if d.RowClass.MeaningCache == nil {
						d.RowClass.MeaningCache = map[string]CSVMeaningText{}
					}
					d.RowClass.MeaningCache[k] = desc
				}
			}
			if desc.Label == "" && p == nil && c.Origin.RequestID != "" && c.Origin.CandidateID != "" && string(c.Published) == "null" {
				desc = meaningText(absentLabel+c.TermRef, "")
			}
			if desc.Label == "" {
				incomplete = true
				continue
			}
			// Rehydrate only from the same pinned publication and FIT.
			if chosen && (sameMeaningVersion(p, v.Publication) || p == nil && v.Publication == nil) {
				v = csvChoice(c, p, v.Alternatives, desc, CSVMeaningChosen, v.Reason)
				break
			}
			if desc.matches(item.Name, item.OriginalIntent) {
				fit = append(fit, index)
				publication = p
			}
			options = append(options, CSVMeaningOption{c.TermRef, c.AssessRef, desc})
		}
		switch {
		case v.hasMeaning():
		case chosen:
			continue
		case incomplete:
			if v.ReasonCode == CSVMeaningLookup && len(v.MeaningOptions) == 0 {
				continue
			}
			v.Kind, v.ReasonCode, v.Reason, v.MeaningOptions = "CANDIDATE", CSVMeaningLookup, "", nil
		default:
			// Prefer the unique label match for presentation only. Other
			// FITs remain available for the person's decision.
			if len(fit) == 1 {
				idx := fit[0]
				c := candidates[idx]
				v.Preferred, v.Publication, v.Alternatives = &c, publication, slices.Delete(candidates, idx, idx+1)
			}
			v.Kind, v.ReasonCode, v.Reason, v.MeaningOptions = "CANDIDATE", CSVMeaningRequired, "", options
		}
		item.Disposition = v
		changed = append(changed, item.Ordinal)
	}
	return changed
}

func (d TableDisposition) confirmedAbsent(p PublishedMatch) bool {
	return d.hasMeaning() && d.ReasonCode == CSVMeaningChosen && samePublication(d.Publication, &p) && strings.HasPrefix(d.MeaningOptions[0].Label, absentLabel)
}

// The number is scoped by the locked draft revision and the column.
// It reveals neither the assessment receipt nor its digest.
func (d TableDisposition) AutomaticVocabulary() bool {
	automatic := func(c TableCandidate) bool { return c.Codelist != nil && c.Codelist.Automatic }
	return d.Preferred != nil && automatic(*d.Preferred) || slices.ContainsFunc(d.Alternatives, automatic)
}
func (d TableDisposition) MeaningChoice(i int) string {
	if d.AutomaticVocabulary() {
		return "scelta-" + strconv.Itoa(i+1)
	}
	return MeaningHandle(d.MeaningOptions[i].AssessRef)
}

func (d TableDisposition) ChooseMeaning(state TableWorkState, j *CSVTerms, change TableChange, now time.Time) (TableDisposition, bool) {
	if d.ReasonCode != CSVMeaningRequired || change.Action != "ADOPT" || strings.TrimSpace(change.Reason) == "" {
		return TableDisposition{}, false
	}
	var offered CSVMeaningOption
	for i, o := range d.MeaningOptions {
		if o.AssessRef == change.AssessRef || d.MeaningChoice(i) == change.AssessRef {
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
	if offered.Label == "" || d.Preferred == nil {
		return TableDisposition{}, false
	}
	// Install can discard work.assessments. The fenced offer retains the full FIT.
	state.Assessments = append([]TableCandidate{*d.Preferred}, d.Alternatives...)
	selected, ok := journal.selectFIT(state, offered.AssessRef, now, true)
	if !ok || selected.Preferred.TermRef != offered.TermRef {
		return TableDisposition{}, false
	}
	c := *selected.Preferred
	p := selected.Publication
	if p == nil && len(c.Path) > 1 {
		var pub PublishedMatch
		if json.Unmarshal(c.Published, &pub) == nil && pub.SemanticID == c.TermRef && pub.RevisionID == c.Origin.TermRef {
			p = &pub
		}
	}
	if p == nil && d.Publication != nil && d.Publication.SemanticID == c.TermRef {
		p = d.Publication
	}

	v := csvChoice(c, p, selected.Alternatives, offered.CSVMeaningText, CSVMeaningChosen, change.Reason)
	return v, v.hasMeaning()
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

// The same read-only consultation resumes on the next draft read. Keep its
// backoff and budget with the draft, outside the public projection.
type CSVMeaningRetry struct {
	Started, Due, Deadline time.Time
	Attempts               int
	Stop                   string
}

func (c Coordinator) CheckCSVMeanings(ctx context.Context, i orchestration.Identity, sum string, d TableDraft) (TableDraft, error) {
	if d.Start.CSV == nil || d.Terms != nil && d.Terms.Active() || d.Phase != "DRAFT" || d.Reason != "" || d.CSVState != "" && !CSVEditable(d.CSVState) || d.AdoptionPending || !slices.ContainsFunc(d.Items, func(item TableItem) bool { return item.Disposition.NeedsMeaning() }) {
		return d, nil
	}
	now := time.Now()
	retry := CSVMeaningRetry{Started: now, Deadline: minTime(now.Add(batchBudget), time.UnixMilli(d.Start.Mandate.BoundView().ExpiresAtMs))}
	if old := d.RowClass.MeaningRetry; old != nil {
		retry = *old
		if retry.Stop != "" || now.Before(retry.Due) {
			return d, nil
		}
	}
	// The per-read deadline never extends the original operation budget.
	limited, cancel := context.WithDeadline(ctx, minTime(retry.Deadline, now.Add(csvMeaningBudget)))
	defer cancel()
	w := BatchWorker{Service: c.Service, Manifest: c.Manifest, csvTermDetail: true}
	var failure error
	var search func(csvObject) ([]csvCatalogTerm, error)
	var exact func(PublishedMatch) (csvCatalogTerm, error)
	if c.Service != nil && slices.Contains(i.Scopes, "ouf.semantic.consultation.read") {
		exact = func(p PublishedMatch) (csvCatalogTerm, error) {
			if failure != nil || limited.Err() != nil {
				return csvCatalogTerm{}, ErrUnavailable
			}
			args := csvObject{"semanticId": p.SemanticID, "revisionId": p.RevisionID, "publicationSetId": p.PublicationSetID}
			result, err := w.executeTableReview(limited, i, sum, &d.Start, "semantic.get", args, "", ErrUnavailable, false)
			var term csvCatalogTerm
			if err == nil {
				if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &term) != nil || term.Status != "ACTIVE" || term.ArtifactType != "PROPERTY" || !samePublication(&p, new(term.publication())) {
					err = ErrProfile
				}
			}
			failure = err
			return term, err
		}
	} else if c.Service != nil && slices.Contains(i.Scopes, "ouf.semantic.search") {
		search = meaningSearch(limited, func(args csvObject) ([]csvCatalogTerm, error) {
			terms, err := w.csvSearchCatalog(limited, i, sum, d, args, "")
			if err != nil {
				failure = err
			}
			return terms, err
		})
	}
	semanticCount := d.SemanticCount
	for _, item := range d.Items {
		if item.Disposition.Kind == "CANDIDATE" {
			semanticCount--
		}
	}
	ordinals := d.lookupMeanings(search, exact)
	waiting := -1
	for _, item := range d.Items {
		if item.Disposition.Kind == "CANDIDATE" {
			semanticCount++
		}
		if item.Disposition.NeedsMeaning() && item.Disposition.ReasonCode != CSVMeaningRequired {
			waiting = item.Ordinal
		}
	}
	if waiting >= 0 {
		decision := mandateDecision(failure)
		retry.Attempts++
		if failure != nil && limited.Err() == nil && failure != ErrUnavailable && decision.Action() != orchestration.Wait && decision.Action() != orchestration.Retry {
			retry.Stop = TableErrorCode(failure)
		} else {
			next := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Result: orchestration.Result{Decision: decision}, Backoff: batchBackoff(retry.Attempts), Number: retry.Attempts, Limit: MaxRetryAttempts, Deadline: retry.Deadline})
			retry.Due = next.Due()
			if next.Action() == orchestration.Stop {
				retry.Stop = next.Code()
			}
		}
		d.RowClass.MeaningRetry = &retry
		if !slices.Contains(ordinals, waiting) {
			ordinals = append(ordinals, waiting)
		}
	} else if d.RowClass.MeaningRetry != nil && len(ordinals) > 0 {
		d.RowClass.MeaningRetry = nil
	}
	if len(ordinals) > 0 {
		store, ok := c.Store.(csvMeaningStore)
		if !ok {
			return d, ErrUnavailable
		}
		d.SemanticCount = max(0, semanticCount)
		d.SemanticReviewRequired = d.SemanticCount > 0
		if err := store.SaveCSVMeanings(ctx, IdentityScope(i), sum, d, ordinals); err != nil {
			return d, err
		}
		d.Revision++
	}
	return d, nil
}
