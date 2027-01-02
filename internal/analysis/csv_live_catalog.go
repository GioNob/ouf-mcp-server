package analysis

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Private part of the revision-fenced CSV search. Keep the same request
// across reads and authentication sessions. Never persist a bearer.
type liveCatalogSearch struct {
	V2                       *liveDiscovery `json:",omitempty"`
	ModelRevision            int64          `json:",omitempty"`
	AssessmentSlot           int            `json:",omitempty"`
	Proposal                 *csvCatalogFit `json:",omitempty"`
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
	OversizedIRIs            int                           `json:",omitempty"`
	Checked                  int
}

type localMatch struct{ ArtifactID, RevisionID, SemanticID, PublicationSetID string }
type liveOffer struct{ RequestID, CandidateID, CanonicalURI, ProviderID, ProviderTrust, Label string }

var catalogID = regexp.MustCompile("^[a-z][a-z0-9-]{0,31}$")

const (
	maxLiveCatalogs   = 16
	maxLiveCandidates = maxLiveCatalogs * 16
)

func (l *liveCatalogSearch) finish(reason string) {
	if l.V2 != nil {
		l.endDiscovery(reason)
	}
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
	if parsed.State != "PENDING" || json.Unmarshal(raw, &state) != nil || len(state.LocalMatches) > 100 {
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
	_, local := state.CatalogWaits[localMirrorID]
	if !validSourceCount(len(state.CatalogWaits), local) {
		return false
	}
	l.CatalogWaits = nil
	for id := range state.CatalogWaits {
		if id != localMirrorID && !catalogID.MatchString(id) {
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
	return l.V2 == nil || l.progress(raw, false, now)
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
	if len(raw) > 16384 || !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &page) != nil || len(raw) > 4096 && len(page.Candidates) != 1 {
		return false
	}
	if page.RequestID != l.RequestID || page.State != "SUCCEEDED" || page.Candidates == nil || len(page.Candidates) > 16 || len(page.NextCursor) > 256 || page.NextCursor != "" && (page.NextCursor == l.Cursor || len(page.Candidates) == 0) {
		return false
	}
	before := len(l.Offers)
	external := len(page.Candidates)
	for _, raw := range page.Candidates {
		var c struct {
			CandidateID, CanonicalURI, ProviderID, ProviderTrust, ProviderName, Term, Label, State string
			Score                                                                                  *float64
			Provenance                                                                             []struct{ ProviderID, ProviderTrust string }
			TruncatedFields                                                                        []string
		}
		if json.Unmarshal(raw, &c) != nil {
			continue
		}
		if c.ProviderID == localMirrorID {
			external--
			continue
		}
		if len(c.CanonicalURI) > 2048 {
			l.OversizedIRIs++
			continue
		}
		if !compactFields(raw) || !liveID(c.CandidateID) || !slices.Contains(page.AdoptableCandidateIDs, c.CandidateID) || c.State != "AVAILABLE" || !validPropertyIRI(c.CanonicalURI) || c.Score == nil || c.Term == "" || strings.TrimSpace(c.Label) == "" || utf8.RuneCountInString(c.Label) > 90 || c.ProviderName == "" || !catalogID.MatchString(c.ProviderID) || slices.Contains(c.TruncatedFields, "label") {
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
		if len(l.Offers) >= maxLiveCandidates {
			return false
		}
		l.Offers = append(l.Offers, liveOffer{l.RequestID, c.CandidateID, c.CanonicalURI, c.ProviderID, c.ProviderTrust, c.Label})
	}
	if l.V2 != nil && len(l.Offers)-before != external {
		l.V2.Incomplete = true
	}
	l.Cursor = page.NextCursor
	if l.Cursor == "" {
		l.Stage = TableAssess
	}
	return l.V2 == nil || l.progress(raw, true, time.Now())
}

func (l *liveCatalogSearch) refusal(r orchestration.Result, err error, now time.Time) {
	code, status := r.Observation.Code, r.Observation.Status
	if r.Problem != nil {
		code, status = r.Problem.Code, r.Problem.Status
	}
	if (status == 401 || status == 403 || errors.Is(err, ErrScope) || errors.Is(err, orchestration.ErrUnauthorized)) && r.Observation.Reason != orchestration.CredentialWait {
		l.stopDelivery("MEANING_ORIGIN_DENIED")
		return
	}
	d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.CSVSearch, Result: r, Err: passing(r, err)})
	if r.Observation.Reason == orchestration.CredentialWait || d.Action() == orchestration.Wait || d.Action() == orchestration.Retry || orchestration.ExchangeTransient(status, err) || errors.As(err, new(tls.AlertError)) || errors.As(err, new(tls.RecordHeaderError)) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUnavailable) {
		l.Failures++
		if l.V2 != nil {
			l.V2.State = "RETRY_WAIT"
		}
		if l.Stage == liveWaiting {
			l.LocalOnlyReason = ""
		}
		l.Due = maxTime(maxTime(r.Observation.Due, d.Due()), now.Add(batchBackoff(l.Failures)))
		return
	}
	switch code {
	case "SEM_DISCOVERY_CURSOR_EXPIRED":
		if v := l.V2; v != nil {
			v.VerifiedPage = false
			v.LastCursor = nil
		}
		l.Stage, l.Cursor, l.Offers, l.Checked = BatchStatus, "", nil, 0
	case "MEANING_METADATA_STALE":
		// Re-read once under the original pin. Only a genuinely changed
		// proof can start a different command, with the remaining budget.
		var old meaningEvidence
		if l.Stage == BatchRequest && l.StaleHash == "" && json.Unmarshal(l.Meaning, &old) == nil && old.EvidenceHash != "" {
			if v := l.V2; v != nil {
				v.Evidence = meaningEvidence{}
				v.State = liveWaiting
				v.Delivery = nil
			}
			l.StaleHash, l.Meaning, l.Stage = old.EvidenceHash, nil, ""
			return
		}
		l.finish(code)
	case "NO_VERIFIED_MEANING", "COLUMN_RESTRICTED", "MEANING_ORIGIN_DENIED", "UNSAFE_MEANING_TERMS", "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED", "SEM_DISCOVERY_IDEMPOTENCY_CONFLICT":
		l.finish(code)
	default:
		l.finish(InvalidOwner)
	}
}

const (
	liveWaiting           = "WAIT_CLASSIFICATION"
	classificationPending = "PROFILE_CLASSIFICATION_PENDING"
)

func (l *liveCatalogSearch) exhausted(now time.Time) bool {
	return l.V2 == nil && (orchestration.AttemptEvent{Number: l.Attempts, Limit: MaxRetryAttempts, Deadline: l.Started.Add(batchBudget)}).Slow(now)
}

// The immutable typed-reader selector belongs to OPEN. Metadata instead
// follows the revision attested by the practice, including HUMAN changes.
func (l *liveCatalogSearch) metadataStart(start BatchStart) BatchStart {
	if l.ModelRevision > 0 {
		b := *start.CSV
		b.ReaderRevision = &l.ModelRevision
		start.CSV = &b
	}
	return start
}

func (l *liveCatalogSearch) step(ctx context.Context, w BatchWorker, i orchestration.Identity, sum string, d TableDraft, item TableReviewItem, s *csvColumnSearch, revision int64) {
	n := item.Ordinal
	start := d.Start
	metadata := l.metadataStart(start)
	query, ok := meaningReadVersion(metadata, n, l.V2 != nil)
	if !ok {
		l.finish("NO_VERIFIED_MEANING")
		return
	}
	if i.TenantID != start.CSV.Pin.Tenant || i.ActorType != "HUMAN" || i.Delegation == "" || !slices.Contains(i.Scopes, csvRead) || !slices.Contains(i.Scopes, "ouf.semantic.discovery") {
		l.finish("MEANING_ORIGIN_DENIED")
		return
	}
	now := w.now()
	if l.exhausted(now) {
		l.Stage = "PAUSED"
		return
	}
	l.Attempts++
	var r orchestration.Result
	var err error
	switch l.Stage {
	case "", liveWaiting:
		c := Coordinator{Service: w.Service, Manifest: w.Manifest}
		r, err = c.csvCall(ctx, i, sum, start.Epoch, csvRead, orchestration.RowRead, query, start.CSV.Pin)
		if err == nil {
			if l.V2 != nil {
				l.classify(r, metadata, n, w.now(), IdentityScope(i))
				return
			}
			m, code := verifyMeaning(r.Body, metadata, n)
			if code == classificationPending {
				l.Stage, l.LocalOnlyReason = liveWaiting, classificationPending
				l.Failures++
				l.Due = maxTime(r.Observation.Due, w.now().Add(batchBackoff(l.Failures)))
				return
			}
			if m == nil {
				l.finish(code)
				return
			}
			if m.Evidence.EvidenceHash == l.StaleHash {
				l.finish("MEANING_METADATA_STALE")
				return
			}
			l.FailedRequests, l.Failures, l.LocalOnlyReason = 0, 0, ""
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
			if l.V2 != nil {
				l.V2.Incomplete = true
			}
			return
		}
		opt := TableWorkOption{TermRef: o.CanonicalURI, CandidateID: o.CandidateID, RequestID: o.RequestID}
		target := tableTarget(n, d.RowClass.ClassRef, o.CanonicalURI)
		target.Transform = start.CSV.csvTransform(n, opt, false)
		var candidate TableCandidate
		if v := l.V2; v != nil && v.Renewals > 0 && l.AssessmentSlot == 0 {
			l.AssessmentSlot = v.Renewals + 1
		}
		candidate, err = w.AssessTableTarget(orchestration.WithColumnAssessment(ctx, &l.AssessmentSlot), i, sum, d, TableWorkItem{Ordinal: n, Name: item.Name, Metadata: BatchPreviewColumn{InvalidCount: item.InvalidCount}}, opt, TableAssessInput{AnalysisID: d.AnalysisID, ExpectedRevision: revision, Candidate: tableWorkCandidateRef(opt), Target: target})
		if err == nil || withoutVerdict(err) {
			l.Checked++
			if l.V2 != nil && l.AssessmentSlot > 0 {
				l.V2.Renewals = max(l.V2.Renewals, l.AssessmentSlot-1)
			}
			l.AssessmentSlot, l.Failures = 0, 0
			if l.V2 != nil && (err != nil || candidate.Verdict == "INSUFFICIENT_EVIDENCE" || candidate.Verdict == "FIT" && (!externalFit(candidate, n, o.ProviderID, start.CSV) || !candidate.ExpiresAt.After(w.now()))) {
				l.V2.Incomplete = true
				return
			}
			if err == nil && candidate.Verdict == "FIT" && candidate.ExpiresAt.After(w.now()) {
				// Keep the issued card's ranked options intact. Only a scoped
				// correction may replace them with a later alternative.
				var proposed csvColumnSearch
				proposed.addFit(candidate, o.Label, nil)
				if proposed.hasSpecificFit() && !slices.ContainsFunc(s.Fits, func(f csvCatalogFit) bool {
					return f.Candidate.TermRef == candidate.TermRef && slices.Equal(f.Candidate.Path, candidate.Path)
				}) {
					l.Proposal = &proposed.Fits[0]
					l.finish("")
					return
				}
			}
			return
		}
	default:
		args := csvObject{"requestId": l.RequestID}
		tool := "semantic.discovery.status"
		switch l.Stage {
		case BatchRequest:
			var m *verifiedMeaning
			if v := l.V2; v != nil {
				m, _, _, _ = readMeaningV2(l.Meaning, metadata, n)
				if m != nil && (m.Evidence != v.Evidence || Digest(m.request(IdentityScope(i), start.CSV.Pin)) != v.SearchHash) {
					m = nil
				}
			} else {
				m, _ = verifyMeaning(l.Meaning, metadata, n)
			}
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
				if l.V2 != nil {
					l.Failures = 0
					l.V2.State = "SEARCHING"
				}
				l.RequestID, l.Stage, l.Meaning, l.Due = r.ResultID.String(), BatchStatus, nil, r.Observation.Due
				return
			}
			l.FailedRequests.Record(r, decision)
		}
		if err == nil && r.Problem == nil && !r.Replay {
			if l.Stage == BatchCandidates {
				if !l.candidates(r.Body) {
					l.finish(InvalidOwner)
				} else if l.Stage == TableAssess && len(l.Offers) == 0 {
					l.finish("")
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

// A draft can be offered as soon as local work is complete. These
// checkpoints never own the local stage or the local retry clock.
func (p *CSVPipeline) queueLive(items []TableReviewItem, now time.Time) {
	if !manifest.LiveCatalogsEnabled() || p.Plan != nil {
		return
	}
	for n, item := range items {
		if s := p.Columns[n]; s.eligibleLive(n, item) && s.Live == nil {
			s.Live = &liveCatalogSearch{Started: now, Stage: liveWaiting}
			if manifest.ExternalDiscoveryEnabled() {
				s.Live.V2 = &liveDiscovery{State: liveWaiting, Incomplete: s.Truncated}
			}
		}
	}
}

func (s *csvColumnSearch) eligibleLive(n int, item TableReviewItem) bool {
	if s == nil || s.Stage != 8 || item.Ordinal != n || s.hasSpecificFit() || item.Disposition.ReasonCode == CSVMeaningChosen || item.Disposition.KeyPosition != nil || item.Disposition.KeyRef != "" || item.Disposition.Role == "IDENTITY" {
		return false
	}
	switch item.Disposition.Kind {
	case "EXCLUDE":
		return manifest.ExternalDiscoveryEnabled() && item.Disposition.Reason == provisionalReason
	case "", "OPEN":
		return true
	case "CANDIDATE", "PUBLISHED":
		// Installing the card's generic fallback changes the reason, not the
		// person's choice. Never resume a legacy search through this branch.
		provisional := item.Disposition.ReasonCode == csvMeaningProvisional &&
			manifest.ExternalDiscoveryEnabled() && (s.Live == nil || s.Live.V2 != nil)
		return (item.Disposition.ReasonCode == CSVMeaningRequired || provisional) && s.onlyGenericFits()
	}
	return false
}

func (p *CSVPipeline) nextLive(items []TableReviewItem, now time.Time, owner *CSVRevision) int {
	if p == nil || p.Pending() || p.Plan != nil || !manifest.LiveCatalogsEnabled() || p.LiveUntil.After(now) {
		return -1
	}
	// A slow owner or repeated WAIT_HUMAN must not starve higher ordinals.
	for offset := range items {
		n := (offset + max(0, p.LiveNext)%len(items)) % len(items)
		item := items[n]
		s := p.Columns[n]
		if !s.eligibleLive(n, item) || s.Live == nil {
			continue
		}
		if owner != nil {
			if a := owner.MeaningOffers; a != nil && (n >= len(a.Columns) || a.Columns[n].Use != "VALUE") {
				continue
			}
			if h := owner.Meaning; h != nil && slices.ContainsFunc(h.Columns, func(c meaningSelection) bool {
				return c.Ordinal != nil && *c.Ordinal == n && (c.Action == "EXCLUDE" || c.Open == nil || !*c.Open)
			}) {
				continue
			}
		}
		l := s.Live
		if v := l.V2; v != nil {
			if !manifest.ExternalDiscoveryEnabled() {
				continue
			}
			if v.replacing(owner) && !v.reconciling() {
				return n
			}
			if owner != nil && v.Card.ExpectedVersion > 0 && owner.OwnerVersion > v.Card.ExpectedVersion && !v.reconciling() && p.LiveIncidents["METADATA"].Due.After(now) {
				continue
			}
			if p.LiveIncidents[l.dependency()].Due.After(now) {
				continue
			}
			if v.pending() {
				if !v.Delivery.Due.After(now) {
					return n
				}
				continue
			}
			if l.Stage != "DONE" && !l.Due.After(now) {
				return n
			}
			continue
		}
		switch l.Stage {
		case "DONE":
			// Repair old checkpoints without renewing the original budget.
			if l.LocalOnlyReason != classificationPending {
				continue
			}
		case "PAUSED":
			continue
		}
		if owner != nil && owner.MeaningReview != nil && !owner.MeaningReview.Settled && !l.exhausted(now) {
			continue // the owner cannot release any column before settlement
		}
		if !l.Due.After(now) || l.exhausted(now) {
			return n
		}
	}
	return -1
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
	if l.V2 != nil {
		switch l.V2.State {
		case "WAIT_HUMAN":
			return "Scegli il significato da cercare nella scheda."
		case "PARTIAL":
			return "Ricerca incompleta. Le proposte locali restano disponibili."
		case "CANDIDATE_AVAILABLE":
			if l.V2.Delivery != nil && l.V2.Delivery.Phase == "RECORDED" {
				return "Nuova proposta disponibile nella scheda."
			}
			return "Consegna della proposta in corso."
		case "STALE":
			return "La scheda è cambiata."
		case "BLOCKED", "CANCELLED":
			return "Ricerca esterna interrotta."
		}
	}
	if l.Stage == "PAUSED" {
		return "Ricerca esterna sospesa. I risultati locali restano disponibili."
	}
	if l.Stage == liveWaiting && l.Failures == 0 || l.LocalOnlyReason == classificationPending {
		return "Classificazione in corso. Le proposte locali restano disponibili."
	}

	if l.Stage != "DONE" && (len(l.CatalogWaits) > 0 || l.Failures > 0) {
		return "Un catalogo è in attesa. Conservo le proposte locali e riprendo la ricerca appena possibile."
	}
	switch l.LocalOnlyReason {
	case "MEANING_ORIGIN_DENIED", "SEM_DISCOVERY_RECEIPT_OR_POLICY_DENIED":
		return "Solo catalogo locale. Ricerca esterna non autorizzata."
	case "COLUMN_RESTRICTED":
		return "Solo catalogo locale. La colonna è riservata."
	case "NO_VERIFIED_MEANING":
		return "Solo catalogo locale. Manca un significato verificato."
	case "UNSAFE_MEANING_TERMS":
		return "Solo catalogo locale. I termini non sono ammessi per la ricerca esterna."
	case "LIVE_CATALOG_CONFIGURATION_INVALID":
		return "Solo catalogo locale. La configurazione dei cataloghi esterni richiede una verifica."
	case "LIVE_CATALOG_NOT_REGISTERED":
		return "Solo catalogo locale. Non risultano cataloghi esterni configurati."
	case "MEANING_METADATA_STALE":
		return "Solo catalogo locale. Occorre rileggere il profilo aggiornato."
	case "":
		if l.Proposal != nil {
			return "Nuova proposta esterna nella bozza. La scheda in revisione conserva le scelte già fatte."
		}
		if l.Stage == "DONE" {
			return "Nessuna nuova proposta adatta dai cataloghi esterni."
		}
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
