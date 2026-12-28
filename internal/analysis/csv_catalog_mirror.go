package analysis

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Each discovery belongs to the practice, revision, pin, column and exact
// partial path. Only the ordinary discovery arguments leave MCP.
type csvCatalogMirror struct {
	LabelChecked      bool
	ActiveIntent      string
	Intent            int
	Gap, OptionsStart int
	Stage, RequestID  string
	FailedRequests    orchestration.CSVLinkFailures `json:",omitempty"`
	FrameRestarts     int                           `json:",omitempty"`
	CompletedCount    *int
	OwnerEnd          time.Time
}

func (j *CSVTerms) noteCatalogGaps(current csvCatalogPath) {
	f := j.Frontier
	for _, t := range f.Seeds {
		targets := t.Definition.DomainRefs
		if dest := f.Destination; dest != "" {
			via := t.inheritedVia(dest)
			if !slices.Contains(targets, dest) && (via == "" || !slices.Contains(targets, via)) {
				continue
			}
			targets = []string{dest}
		}
		for _, target := range targets {
			if !ValidCSVClassIRI(target) || current.contains(f.Root, target) {
				continue
			}
			found := slices.ContainsFunc(f.Queue, func(path csvCatalogPath) bool {
				return path.Class == target && len(path.Hops) == len(current.Hops)+1 && slices.Equal(path.Hops[:len(current.Hops)], current.Hops)
			})
			if found {
				continue
			}
			if len(f.Gaps) == csvCatalogPathLimit {
				f.Truncated = true
				return
			}
			hops := append(slices.Clone(current.Hops), csvCatalogHop{Class: target})
			j.rememberCatalogTerm(t)
			f.Gaps = append(f.Gaps, csvCatalogOption{Path: hops, Property: t.option()})
		}
	}
}

func (j *CSVTerms) discoverCatalogRelation(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, onCall ...func()) error {
	f := j.Frontier
	if f == nil || j.Pin == nil {
		return ErrConflict
	}
	if !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
		f.Truncated = true
		j.Mirror = &csvCatalogMirror{}
		j.transitionTerms(assessCatalog)
		return nil
	}
	if j.Mirror == nil {
		j.Mirror = &csvCatalogMirror{Stage: BatchRequest, OptionsStart: len(f.Options)}
	}
	m := j.Mirror
	if m.Gap == len(f.Gaps) {
		f.Options = f.Options[m.OptionsStart:]
		f.Checked = 0
		f.PlanIndex = 0
		j.orderCatalogOptions()
		j.transitionTerms(assessCatalog)
		return nil
	}
	gap := f.Gaps[m.Gap]
	last := gap.Path[len(gap.Path)-1]
	intents := j.relationIntents(last.Class)
	if m.Intent >= len(intents) {
		return ErrConflict
	}
	intent := intents[m.Intent]
	if m.Stage == BatchRequest {
		m.ActiveIntent = intent
	} else if m.ActiveIntent != "" {
		intent = m.ActiveIntent
	}
	key := csvCommandKey([]any{"CSV_MIRROR_LINK_V2", d.AnalysisID, d.Revision, d.Start.CSV.Pin, f.Ordinal, gap.Path, intent})
	if f.Shared {
		from := f.Root
		if len(gap.Path) > 1 {
			from = gap.Path[len(gap.Path)-2].Class
		}
		key = csvCommandKey([]any{"CSV_SHARED_LINK_V1", d.AnalysisID, d.Start.CSV.Pin, from, intent})
	}
	if candidates, found := f.Relations[key]; found && m.Stage == BatchRequest {
		j.completeRelation(key, candidates)
		return nil
	}
	if !m.OwnerEnd.IsZero() && !w.now().Before(m.OwnerEnd) {
		return orchestration.ErrAttemptBudget
	}
	requestKey := key
	if m.FrameRestarts > 0 {
		requestKey = csvCommandKey([]any{key, m.FrameRestarts})
	}
	from := f.Root
	if len(gap.Path) > 1 {
		from = gap.Path[len(gap.Path)-2].Class
	}
	args := csvObject{"requestId": m.RequestID}
	tool := "semantic.discovery." + strings.ToLower(m.Stage)
	if m.Stage == BatchRequest {
		if j.CatalogReads >= csvCatalogReadLimit {
			f.Truncated = true
			m.Gap = len(f.Gaps)
			return nil
		}
		tool = "semantic.discovery.request"
		ctx = m.FailedRequests.Context(ctx)
		args = csvObject{"intent": intent, "rowClass": from,
			"requestedArtifactType": "RELATIONSHIP", "preferredLanguages": []string{"it"}, "idempotencyKey": "csv-link:" + requestKey}
	} else if m.Stage == BatchCandidates {
		args["includeState"] = true
	}
	if len(onCall) > 0 {
		onCall[0]()
	}
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, tool, args, csvMirrorRequestKey(f, m, requestKey), ErrUnavailable, false)
	if m.Stage == BatchRequest {
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Result: result, Err: passing(result, err)})
		// Different properties can share one path. A successful admission
		// retains the request ID, not the response body. Resume the owner
		// read under the original terms deadline, including after a crash.
		if err == nil && result.Replay && decision.Action() == orchestration.Retry && decision.State() == orchestration.Succeeded {
			if result.ResultID == nil || !CanonicalUUID(result.ResultID.String()) {
				return ErrConflict
			}
			m.Stage, m.RequestID = BatchStatus, result.ResultID.String()
			end := j.progress(d).Deadline(d.Start)
			if m.OwnerEnd.IsZero() || end.Before(m.OwnerEnd) {
				m.OwnerEnd = end
			}
			return nil
		}
		if decision.Action() != orchestration.Accept && decision.Action() != orchestration.Proceed {
			m.FailedRequests.Record(result, decision)
			return attemptFailure(decision, err)
		}
		j.CatalogReads++
	}
	if err != nil {
		return err
	}
	col := BatchWorkColumn{Ordinal: f.Ordinal, RequestID: m.RequestID, CompletedCount: m.CompletedCount, OwnerEnd: m.OwnerEnd}
	now := time.Now().UTC()
	if m.Stage == BatchCandidates {
		body := result.Body
		if strings.HasPrefix(strings.TrimSpace(string(body)), "[") {
			body, _ = json.Marshal(csvObject{"requestId": m.RequestID, "state": "SUCCEEDED", "candidates": json.RawMessage(body), "completedCandidateCount": m.CompletedCount})
		}
		parsed := batchCandidateResult(col, body, now)
		if parsed.Outcome.State == "BLOCKED" {
			return ErrProfile
		}
		j.completeRelation(key, parsed.Candidates)
		return nil
	}
	parsed := batchDiscoveryResult(col, m.Stage, result)
	if parsed.RestartDiscovery {
		m.FrameRestarts++
		if attemptBudget(w.now, m.FrameRestarts, j.progress(d).Deadline(d.Start)).Action() == orchestration.Stop {
			return orchestration.ErrAttemptBudget
		}
		m.Stage, m.RequestID, m.CompletedCount, m.OwnerEnd = BatchRequest, "", nil, parsed.OwnerEnd
		return attemptFailure(maintenanceDecision(result.Observation), nil)
	}
	if parsed.Outcome.State == "BLOCKED" {
		return ErrConflict
	}
	m.Stage, m.RequestID, m.CompletedCount, m.OwnerEnd = parsed.Stage, parsed.Outcome.RequestID, parsed.CompletedCount, parsed.OwnerEnd
	if m.Stage == BatchStatus && !now.Before(m.OwnerEnd) {
		return orchestration.ErrAttemptBudget
	}
	if m.Stage == BatchCandidates && m.CompletedCount != nil && *m.CompletedCount == 0 {
		j.completeRelation(key, nil)
		return nil
	}
	if parsed.Due.After(now) {
		j.Due = parsed.Due
	}
	return nil
}

func csvMirrorRequestKey(f *csvCatalogFrontier, m *csvCatalogMirror, key string) string {
	if f.Shared && m.Stage == BatchRequest {
		return key
	}
	return ""
}

func (j *CSVTerms) completeRelation(key string, candidates []BatchCandidate) {
	f, m := j.Frontier, j.Mirror
	gap := f.Gaps[m.Gap]
	// Drain a pre-upgrade request under its original receipt. Its empty
	// result says nothing about the new wording.
	if m.ActiveIntent == "" && len(candidates) == 0 {
		j.Mirror = &csvCatalogMirror{Stage: BatchRequest, Gap: m.Gap, OptionsStart: m.OptionsStart}
		return
	}
	if f.Relations == nil {
		f.Relations = map[string][]BatchCandidate{}
	}
	f.Relations[key] = candidates
	next := csvCatalogMirror{Stage: BatchRequest, Gap: m.Gap + 1, OptionsStart: m.OptionsStart}
	if len(candidates) == 0 && m.Intent+1 < len(j.relationIntents(gap.Path[len(gap.Path)-1].Class)) {
		next.Gap, next.Intent = m.Gap, m.Intent+1
		next.LabelChecked = true
	}
	j.Mirror = &next
	j.addRelationCandidates(gap, candidates)
}

func (j *CSVTerms) needsRelationLabel() bool {
	if j.Frontier == nil || len(j.Frontier.Gaps) == 0 {
		return false
	}
	if j.Mirror == nil {
		j.Mirror = &csvCatalogMirror{Stage: BatchRequest, OptionsStart: len(j.Frontier.Options)}
	}
	m := j.Mirror
	return m.Stage == BatchRequest && !m.LabelChecked && m.Gap < len(j.Frontier.Gaps)
}

func (j *CSVTerms) lookupRelationLabel(search func(csvObject) ([]csvCatalogTerm, error)) error {
	path := j.Frontier.Gaps[j.Mirror.Gap].Path
	class := path[len(path)-1].Class
	if class != "" && j.CatalogLabels[class] == "" {
		terms, err := j.readCatalog(csvCatalogProbe{Type: "CLASS", Query: csvCatalogQuery(class)}, search)
		if err != nil {
			return err
		}
		for _, term := range terms {
			if term.SemanticID == class && term.ArtifactType == "CLASS" && term.reviewable() {
				j.rememberCatalogTerm(term)
				break
			}
		}
	}
	j.Mirror.LabelChecked = true
	return nil
}

// ClassTitle is the title read from the catalog with the class, never the
// technical name in its identifier. It is empty while the title is unknown.
func (j CSVTerms) ClassTitle(class string) string {
	if label := tablePrefix(strings.Join(strings.Fields(j.CatalogLabels[class]), " "), 60); label != "" && label != class {
		return "«" + label + "»"
	}
	return ""
}

func (j CSVTerms) RelationMessage() string {
	f := j.Frontier
	if f == nil || len(f.Gaps) == 0 || j.Mirror == nil {
		return ""
	}
	n := j.Mirror.Gap
	if n >= len(f.Gaps) {
		n = 0
	}
	path := f.Gaps[n].Path
	from, to := "la riga", j.ClassTitle(path[len(path)-1].Class)
	if to == "" {
		to = "l’oggetto collegato"
	}
	if len(path) > 1 {
		if from = j.ClassTitle(path[len(path)-2].Class); from == "" {
			from = "l’oggetto precedente"
		}
	}
	link := "tra " + from + " e " + to
	if j.Stage == "DISCOVERY" && j.ConsecutiveFailures > 0 {
		return "Il servizio che cerca il collegamento " + link + " non è disponibile in questo momento. La ricerca riprenderà automaticamente."
	}
	if j.Reason != "NO_FIT_CANDIDATE" {
		return ""
	}
	if f.HadRelation {
		return "Nessun collegamento compatibile " + link + "."
	}
	return "Nessuna relazione trovata " + link + "."
}

func (j *CSVTerms) addRelationCandidates(gap csvCatalogOption, candidates []BatchCandidate) {
	for _, c := range candidates {
		if !ValidCSVClassIRI(c.Term) || c.Term == gap.Property.TermRef || c.Term == j.Unverifiable ||
			slices.ContainsFunc(gap.Path[:len(gap.Path)-1], func(h csvCatalogHop) bool { return h.Relation == c.Term }) {
			continue
		}
		hops := slices.Clone(gap.Path)
		hops[len(hops)-1].Relation = c.Term
		if c.Label != "" && c.Label != c.Term {
			if j.CatalogLabels == nil {
				j.CatalogLabels = map[string]string{}
			}
			j.CatalogLabels[c.Term] = tablePrefix(c.Label, 90)
		}
		j.Frontier.HadRelation = true
		j.queueOption(csvCatalogOption{Path: hops, Property: gap.Property, ObjectProperty: gap.ObjectProperty})
	}
}

func (j *CSVTerms) relationIntents(class string) []string {
	if f := j.Frontier; class == "" && f != nil && f.Shared && len(f.Queries) > 0 {
		return []string{tablePrefix(f.Queries[0], 100)}
	}
	local := class[strings.LastIndexAny(class, "/#:")+1:]
	words := strings.ToLower(ColumnIntent(strings.NewReplacer("-", " ", ".", " ").Replace(local)))
	label := tablePrefix(strings.TrimSpace(j.CatalogLabels[class]), 100)
	words = tablePrefix(words, 100)
	if label == "" || label == class || strings.EqualFold(label, words) {
		return []string{words}
	}
	if words == "" {
		return []string{label}
	}
	return []string{label, words}
}

// Hints supply only an IRI. The normal pinned assessment must prove the
// entire path before any term can enter the review collection.
func (j *CSVTerms) planRelations() {
	f, r := j.Frontier, j.Command.Reading
	model, err := r.catalogModel(f.Root)
	if err != nil {
		return
	}
	path := model.Paths[r.Fields[f.Column].Node]
	for _, gap := range f.Gaps {
		if len(path) > 0 && catalogHopsMatch(path, gap.Path, false) && catalogHopsMatch(path[:len(path)-1], gap.Path[:len(path)-1], true) {
			iri, _ := path[len(path)-1]["propertyIri"].(string)
			j.addRelationCandidates(gap, []BatchCandidate{{Term: iri}})
		}
	}
}

func (j *CSVTerms) relationHints(items []TableReviewItem) {
	f := j.Frontier
	var candidates []BatchCandidate
	seen := map[string]bool{}
	add := func(term, id string) {
		if id != "" && !seen[term] && ValidCSVClassIRI(term) {
			seen[term] = true
			candidates = append(candidates, BatchCandidate{Term: term})
		}
	}
	for _, item := range items {
		for _, o := range item.Search.Options {
			add(o.TermRef, o.CandidateID)
		}
		for _, c := range item.Search.Assessments {
			add(c.TermRef, c.Origin.CandidateID)
		}
		if c := item.Disposition.Preferred; c != nil {
			add(c.TermRef, c.Origin.CandidateID)
		}
		for _, c := range item.Disposition.Alternatives {
			add(c.TermRef, c.Origin.CandidateID)
		}
	}
	for _, gap := range f.Gaps {
		j.addRelationCandidates(gap, candidates)
		if f.Truncated {
			break
		}
	}
}
