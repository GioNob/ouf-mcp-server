package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Private part of the revision-fenced CSV search. Keep the same request
// across reads and authentication sessions. Never persist a bearer.
type liveCatalogSearch struct {
	Started, Due             time.Time
	Attempts, Failures       int
	Stage, RequestID, Cursor string
	StaleHash                string                        `json:",omitempty"`
	Previous                 []string                      `json:",omitempty"`
	FailedRequests           orchestration.CSVLinkFailures `json:",omitempty"`
	Meaning                  json.RawMessage               `json:",omitempty"`
	LocalMatches             []localMatch                  `json:"localMatches,omitempty"`
	LocalOnlyReason          string                        `json:"localOnlyReason,omitempty"`
	CatalogWaits             map[string]string             `json:"catalogWaits,omitempty"`
	Offers                   []liveOffer                   `json:",omitempty"`
	Checked                  int
}

type localMatch struct{ ArtifactID, RevisionID, SemanticID, PublicationSetID string }
type liveOffer struct{ RequestID, CandidateID, CanonicalURI, ProviderID, ProviderTrust, Label string }

var catalogID = regexp.MustCompile("^[a-z][a-z0-9-]{0,31}$")

func (l *liveCatalogSearch) finish(reason string) {
	l.Stage, l.Meaning, l.Cursor = "DONE", nil, ""
	if reason != "" {
		l.LocalOnlyReason = reason
	}
}

func (l *liveCatalogSearch) observe(raw []byte, now time.Time) bool {
	var state struct {
		LocalMatches    []localMatch
		LocalOnlyReason string
		CatalogWaits    map[string]string
	}
	r := orchestration.Result{Body: raw, Observation: orchestration.OwnerObservation{At: now, Status: 200}}
	parsed := batchDiscoveryResult(BatchWorkColumn{RequestID: l.RequestID}, l.Stage, r)
	if parsed.State != "PENDING" || json.Unmarshal(raw, &state) != nil || len(state.CatalogWaits) > 16 || len(state.LocalMatches) > 100 {
		return false
	}
	for _, m := range state.LocalMatches {
		if !liveID(m.ArtifactID) || !liveID(m.RevisionID) || !liveID(m.PublicationSetID) || !ValidCSVClassIRI(m.SemanticID) {
			return false
		}
		if !slices.Contains(l.LocalMatches, m) && len(l.LocalMatches) < 100 {
			l.LocalMatches = append(l.LocalMatches, m)
		}
	}
	if state.LocalOnlyReason != "" {
		switch state.LocalOnlyReason {
		case "TERMS_ORIGIN_UNVERIFIED", "LIVE_TERMS_OR_CATALOG_UNAVAILABLE", "LIVE_CATALOG_CONFIGURATION_INVALID", "LIVE_CATALOG_NOT_REGISTERED":
			l.LocalOnlyReason = state.LocalOnlyReason
		default:
			return false
		}
	}
	// Never retain remote explanations. Only the provider and a fixed message
	// are needed to distinguish a partial answer from an empty search.
	l.CatalogWaits = nil
	for id := range state.CatalogWaits {
		if !catalogID.MatchString(id) {
			return false
		}
		if l.CatalogWaits == nil {
			l.CatalogWaits = map[string]string{}
		}
		l.CatalogWaits[id] = "Catalogo in attesa. La ricerca riprende automaticamente se serve ancora."
	}
	id := parsed.Outcome.RequestID
	var receipt struct{ RequestID string }
	if json.Unmarshal(raw, &receipt) != nil || !liveID(receipt.RequestID) || slices.Contains(l.Previous, id) {
		return false
	}
	if receipt.RequestID != id {
		l.Previous = append(l.Previous, receipt.RequestID)
	}
	l.Stage, l.RequestID, l.Due = parsed.Stage, id, parsed.Due
	l.Meaning = nil
	return true
}

func compactFields(raw []byte) bool {
	doc := previewObject(raw)
	if v, ok := doc["truncatedFields"]; ok {
		if v == nil {
			return false
		}
		delete(doc, "truncatedFields")
	}
	if len(doc) != 10 {
		return false
	}
	for _, k := range []string{"candidateId", "providerId", "providerName", "providerTrust", "canonicalUri", "term", "label", "score", "state", "provenance"} {
		if doc[k] == nil {
			return false
		}
	}
	origins, ok := doc["provenance"].([]any)
	if !ok || len(origins) == 0 {
		return false
	}
	for _, v := range origins {
		o, _ := v.(csvObject)
		id, _ := o["providerId"].(string)
		if len(o) != 2 || !catalogID.MatchString(id) {
			return false
		}
		switch o["providerTrust"] {
		case "HIGH", "MEDIUM", "LOW":
		default:
			return false
		}
	}
	return true
}

func (l *liveCatalogSearch) candidates(raw []byte) bool {
	var page struct {
		RequestID, State, NextCursor string
		Candidates                   []json.RawMessage
		AdoptableCandidateIDs        []string
	}
	if len(raw) > 4096 || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &page) != nil || page.RequestID != l.RequestID || page.State != "SUCCEEDED" || page.Candidates == nil || len(page.Candidates) > 16 || len(page.NextCursor) > 256 || page.NextCursor != "" && (page.NextCursor == l.Cursor || len(page.Candidates) == 0) {
		return false
	}
	for _, raw := range page.Candidates {
		var c struct {
			CandidateID, CanonicalURI, ProviderID, ProviderTrust, ProviderName, Term, Label, State string
			Score                                                                                  *float64
			Provenance                                                                             []struct{ ProviderID, ProviderTrust string }
			TruncatedFields                                                                        []string
		}
		if !compactFields(raw) || json.Unmarshal(raw, &c) != nil || !liveID(c.CandidateID) || !slices.Contains(page.AdoptableCandidateIDs, c.CandidateID) || c.State != "AVAILABLE" || !ValidCSVClassIRI(c.CanonicalURI) || c.Score == nil || c.Term == "" || c.Label == "" || c.ProviderName == "" || !catalogID.MatchString(c.ProviderID) || slices.Contains(c.TruncatedFields, "label") {
			continue
		}
		switch c.ProviderTrust {
		case "HIGH", "MEDIUM", "LOW":
		default:
			continue
		}
		if !slices.ContainsFunc(c.Provenance, func(v struct{ ProviderID, ProviderTrust string }) bool {
			return v.ProviderID == c.ProviderID && v.ProviderTrust == c.ProviderTrust
		}) {
			continue
		}
		if slices.ContainsFunc(l.Offers, func(o liveOffer) bool { return o.CandidateID == c.CandidateID }) {
			continue
		}
		if len(l.Offers) >= 100 {
			return false
		}
		l.Offers = append(l.Offers, liveOffer{l.RequestID, c.CandidateID, c.CanonicalURI, c.ProviderID, c.ProviderTrust, meaningText(c.Label, "").Label})
	}
	l.Cursor = page.NextCursor
	if l.Cursor == "" {
		l.Stage = TableAssess
	}
	return true
}

func (l *liveCatalogSearch) refusal(r orchestration.Result, err error, now time.Time) {
	code, status := r.Observation.Code, r.Observation.Status
	if r.Problem != nil {
		code, status = r.Problem.Code, r.Problem.Status
	}
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Result: r, Err: passing(r, err)})
	if d.Action() == orchestration.Wait || d.Action() == orchestration.Retry || orchestration.ExchangeTransient(status, err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUnavailable) {
		l.Failures++
		l.Due = maxTime(maxTime(r.Observation.Due, d.Due()), now.Add(batchBackoff(l.Failures)))
		return
	}
	switch code {
	case "SEM_DISCOVERY_CURSOR_EXPIRED":
		l.Stage, l.Cursor, l.Offers, l.Checked = BatchStatus, "", nil, 0
	case "MEANING_METADATA_STALE":
		// Re-read once under the original pin. Only a genuinely changed
		// proof can start a different command, with the remaining budget.
		var old meaningEvidence
		if l.Stage == BatchRequest && l.StaleHash == "" && json.Unmarshal(l.Meaning, &old) == nil && old.EvidenceHash != "" {
			l.StaleHash, l.Meaning, l.Stage = old.EvidenceHash, nil, ""
			return
		}
		l.finish(code)
	case "MEANING_ORIGIN_DENIED", "UNSAFE_MEANING_TERMS", "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED", "SEM_DISCOVERY_IDEMPOTENCY_CONFLICT":
		l.finish(code)
	default:
		l.finish(InvalidOwner)
	}
}

func (l *liveCatalogSearch) step(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, s *csvColumnSearch, revision int64) {
	n := item.Ordinal
	start := d.Start
	query, ok := meaningRead(start, n)
	if !ok || i.TenantID != start.CSV.Pin.Tenant || i.ActorType != "HUMAN" || i.Delegation == "" || !slices.Contains(i.Scopes, csvRead) || !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
		l.finish("NO_VERIFIED_MEANING")
		return
	}
	now := w.now()
	if (orchestration.AttemptEvent{Number: l.Attempts, Limit: MaxRetryAttempts, Deadline: l.Started.Add(batchBudget)}).Slow(now) {
		l.Stage = "PAUSED"
		return
	}
	l.Attempts++
	var r orchestration.Result
	var err error
	switch l.Stage {
	case "":
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		r, err = c.csvCall(ctx, i, sum, start.Epoch, csvRead, orchestration.RowRead, query, start.CSV.Pin)
		if err == nil {
			m, code := verifyMeaning(r.Body, start, n)
			if m == nil {
				l.finish(code)
				return
			}
			if m.Evidence.EvidenceHash == l.StaleHash {
				l.finish("MEANING_METADATA_STALE")
				return
			}
			l.FailedRequests = 0
			l.Meaning, l.Stage = r.Body, BatchRequest
		}
	case TableAssess:
		if l.Checked >= len(l.Offers) {
			l.finish("")
			return
		}
		o := l.Offers[l.Checked]
		if item.Search.excludesCSVTerm(o.CanonicalURI) || rejectedMeaning(item.Search.RejectedMeanings, o.CanonicalURI, []string{o.CanonicalURI}) {
			l.Checked++
			return
		}
		opt := TableWorkOption{TermRef: o.CanonicalURI, CandidateID: o.CandidateID, RequestID: o.RequestID}
		target := tableTarget(n, d.RowClass.ClassRef, o.CanonicalURI)
		target.Transform = start.CSV.csvTransform(n, opt, false)
		var candidate TableCandidate
		candidate, err = w.AssessTableTarget(ctx, i, sum, d, TableWorkItem{Ordinal: n, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}, opt, TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: revision, Candidate: tableWorkCandidateRef(opt), Target: target})
		if err == nil || withoutVerdict(err) {
			l.Checked++
			if err == nil && candidate.Verdict == "FIT" && candidate.ExpiresAt.After(w.now()) {
				s.addFit(candidate, o.Label, nil)
			}
			return
		}
	default:
		args := csvObject{"requestId": l.RequestID}
		tool := "semantic.discovery.status"
		switch l.Stage {
		case BatchRequest:
			m, _ := verifyMeaning(l.Meaning, start, n)
			if m == nil {
				l.finish("MEANING_ORIGIN_DENIED")
				return
			}
			args = m.request(IdentityScope(i), start.CSV.Pin)
			ctx = orchestration.WithMeaningRequest(l.FailedRequests.Context(ctx), args)
			tool = "semantic.discovery.request"
		case BatchCandidates:
			args["includeState"], args["projection"], args["limit"] = true, "COMPACT", 16
			if l.Cursor != "" {
				args["cursor"] = l.Cursor
			}
			tool = "semantic.discovery.candidates"
		case BatchStatus:
		default:
			l.finish(InvalidOwner)
			return
		}
		r, err = w.executeTableReview(ctx, i, sum, &start, tool, args, "", ErrUnavailable, false)
		if l.Stage == BatchRequest {
			decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Result: r, Err: passing(r, err)})
			if err == nil && r.Replay && decision.State() == orchestration.Succeeded && r.ResultID != nil && liveID(r.ResultID.String()) {
				l.RequestID, l.Stage, l.Meaning, l.Due = r.ResultID.String(), BatchStatus, nil, r.Observation.Due
				return
			}
			l.FailedRequests.Record(r, decision)
		}
		if err == nil && r.Problem == nil && !r.Replay {
			if l.Stage == BatchCandidates {
				if !l.candidates(r.Body) {
					l.finish(InvalidOwner)
				}
			} else if !l.observe(r.Body, w.now()) {
				l.finish(InvalidOwner)
			}
			l.Due = maxTime(l.Due, r.Observation.Due)
			l.Failures = 0
			return
		}
	}
	if err != nil || r.Problem != nil || r.Replay {
		l.refusal(r, err, w.now())
	}
}

// Drain local work first. Each turn touches at most one ready column,
// preserving other columns' clocks, including across worker replacement.
func (p *CSVPipeline) liveStep(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, items []TableReviewItem) bool {
	if !manifest.LiveCatalogsEnabled() || p.Plan != nil {
		return false
	}
	now := w.now()
	var due time.Time
	for n, item := range items {
		s := p.Columns[n]
		if s == nil || s.Live == nil && s.hasSpecificFit() || item.Ordinal != n || item.Disposition.Kind == "EXCLUDE" || item.Disposition.ReasonCode == CSVMeaningChosen {
			continue
		}
		if s.Live == nil {
			if _, ok := meaningRead(d.Start, n); !ok {
				if len(s.Fits) == 0 && s.Cause == "" {
					s.Cause = "Solo catalogo locale. Mancano metadati verificati per la ricerca esterna."
				}
				continue
			}
			s.Live = &liveCatalogSearch{Started: now}
		}
		l := s.Live
		if l.Stage == "DONE" || l.Stage == "PAUSED" {
			continue
		}
		if l.Due.After(now) {
			if due.IsZero() || l.Due.Before(due) {
				due = l.Due
			}
			continue
		}
		p.Stage = 7
		l.step(ctx, w, i, sum, d, item, s, p.Journal.AssessmentRevision)
		return true
	}
	if !due.IsZero() {
		p.Retry.Due, p.Stage = due, 7
		return true
	}
	return false
}

func (l *liveCatalogSearch) provider(c TableCandidateRef) string {
	if l == nil || l.Stage != "DONE" || l.Checked <= 0 {
		return ""
	}
	for _, o := range l.Offers[:min(l.Checked, len(l.Offers))] {
		if o.CandidateID == c.CandidateID && o.RequestID == c.RequestID {
			return o.ProviderID
		}
	}
	return ""
}

func (l *liveCatalogSearch) notice() string {
	if l == nil {
		return ""
	}
	if l.Stage == "PAUSED" {
		return "Ricerca esterna sospesa. I risultati locali restano disponibili."
	}
	if l.Stage != "DONE" && (len(l.CatalogWaits) > 0 || l.Failures > 0) {
		return "Un catalogo è in attesa. Conservo le proposte locali e riprendo la ricerca appena possibile."
	}
	switch l.LocalOnlyReason {
	case "LIVE_CATALOG_CONFIGURATION_INVALID":
		return "Solo catalogo locale. La configurazione dei cataloghi esterni richiede una verifica."
	case "LIVE_CATALOG_NOT_REGISTERED":
		return "Solo catalogo locale. Non risultano cataloghi esterni configurati."
	case "MEANING_METADATA_STALE":
		return "Solo catalogo locale. Occorre rileggere il profilo aggiornato."
	case "":
		return ""
	default:
		return "Solo catalogo locale. La ricerca esterna non è disponibile per questa colonna."
	}
}

func (p *CSVPipeline) LiveNotice() string {
	if p != nil && manifest.LiveCatalogsEnabled() {
		for _, s := range p.Columns {
			if s.Live != nil && s.Live.Stage != "DONE" && s.Live.Stage != "PAUSED" && s.Live.notice() != "" {
				return s.Live.notice()
			}
		}
	}
	return ""
}
