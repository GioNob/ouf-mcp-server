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
	Gap, OptionsStart int
	Stage, RequestID  string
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
			pub := t.publication()
			j.rememberCatalogTerm(t)
			f.Gaps = append(f.Gaps, csvCatalogOption{Path: hops, Property: TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}})
		}
	}
}

func (j *CSVTerms) discoverCatalogRelation(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft) error {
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
	key := csvCommandKey([]any{"CSV_MIRROR_LINK", d.AnalysisID, d.Revision, d.Start.CSV.Pin, f.Ordinal, gap.Path})
	if candidates, found := f.Relations[key]; found && m.Stage == BatchRequest {
		j.completeRelation(key, candidates)
		return nil
	}
	last := gap.Path[len(gap.Path)-1]
	from := f.Root
	if len(gap.Path) > 1 {
		from = gap.Path[len(gap.Path)-2].Class
	}
	// The catalog may identify the destination by IRI. The normal discovery
	// request accepts a human-readable intent and the immediate subject.
	name := last.Class[strings.LastIndexAny(last.Class, "/#:")+1:]
	if name == "" {
		name = last.Class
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
		args = csvObject{"intent": "Relazione verso " + tablePrefix(name, 100), "rowClass": from,
			"requestedArtifactType": "RELATIONSHIP", "preferredLanguages": []string{"it"}, "idempotencyKey": "csv-link:" + key}
	} else if m.Stage == BatchCandidates {
		args["includeState"] = true
	}
	result, err := w.executeTableReview(ctx, i, sum, &d.Start, tool, args, "", ErrUnavailable, false)
	if m.Stage == BatchRequest {
		decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: result, Err: err})
		// Different properties can share one path. A successful admission
		// retains the request ID, not the response body. Resume the owner
		// read under the original terms deadline, including after a crash.
		if err == nil && result.Replay && decision.Action() == orchestration.Retry && decision.State() == orchestration.Succeeded {
			if result.ResultID == nil || !CanonicalUUID(result.ResultID.String()) {
				return ErrConflict
			}
			m.Stage, m.RequestID = BatchStatus, result.ResultID.String()
			m.OwnerEnd = j.progress(d).Deadline(d.Start)
			return nil
		}
		if decision.Action() != orchestration.Accept && decision.Action() != orchestration.Proceed {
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

func (j *CSVTerms) completeRelation(key string, candidates []BatchCandidate) {
	f, m := j.Frontier, j.Mirror
	gap := f.Gaps[m.Gap]
	if f.Relations == nil {
		f.Relations = map[string][]BatchCandidate{}
	}
	f.Relations[key] = candidates
	for _, c := range candidates {
		if !ValidCSVClassIRI(c.Term) || c.Term == j.Unverifiable ||
			slices.ContainsFunc(gap.Path[:len(gap.Path)-1], func(h csvCatalogHop) bool { return h.Relation == c.Term }) {
			continue
		}
		hops := slices.Clone(gap.Path)
		hops[len(hops)-1].Relation = c.Term
		if c.Label != c.Term {
			if j.CatalogLabels == nil {
				j.CatalogLabels = map[string]string{}
			}
			j.CatalogLabels[c.Term] = tablePrefix(c.Label, 90)
		}
		j.addCatalogOption(hops, gap.Property, 0)
	}
	j.Mirror = &csvCatalogMirror{Stage: BatchRequest, Gap: m.Gap + 1, OptionsStart: m.OptionsStart}
}
