package analysis

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const discoveryContract = "ouf.csv.discovery-update.v1"

// Only a fresh IN_REVIEW observation can supply the card. The persisted
// copy fences a result, it never grants permission to use a challenge.
type liveCard struct {
	Revision, ExpectedVersion                        int64
	ChallengeID, ConfigurationHash, PublicationSetID string
}

func (r CSVRevision) liveCard(pin CSVPin) (liveCard, bool) {
	if r.MeaningOffers == nil || r.MeaningOffers.PublicationSetID != pin.Catalog.PublicationSetID || r.OwnerVersion < 1 || !liveID(r.LiveChallenge) || !unitHash.MatchString(r.LiveConfiguration) || !liveID(pin.Catalog.PublicationSetID) {
		return liveCard{}, false
	}
	return liveCard{r.Revision, r.OwnerVersion, r.LiveChallenge, r.LiveConfiguration, pin.Catalog.PublicationSetID}, true
}

// The search cursor and the independent dispatch cursor share one JSONB CAS.
type liveDiscovery struct {
	Card                  liveCard
	Evidence              meaningEvidence
	Sequence              int64
	State                 string
	Delivery              *liveDelivery
	Providers             []string
	Missing               []string
	Count                 *int
	Incomplete            bool
	VerifiedPage          bool
	Renewals              int
	LastCursor            []string
	SearchKey, SearchHash string
}
type liveDelivery struct {
	Phase, State, CommandKey, RequestHash string
	Arguments                             csvObject
	Dispatches, Failures                  int
	Due                                   time.Time
	Receipt                               json.RawMessage
}

func (v *liveDiscovery) pending() bool {
	return v != nil && v.Delivery != nil && (v.Delivery.Phase == "PREPARED" || v.Delivery.Phase == "RECONCILE_REQUIRED")
}
func (v *liveDiscovery) noMatchRecorded() bool {
	return v.State == "NO_MATCH" && v.Delivery != nil && v.Delivery.State == v.State && v.Delivery.Phase == "RECORDED"
}

func externalFit(c TableCandidate, n int, provider string, b *CSVBinding) bool {
	if c.Verdict != "FIT" || !liveID(c.AssessRef) || !batchDigest.MatchString(c.BindingHash) || len(c.Gaps) != 0 || len(c.ReasonCodes) != 0 || !b.validTerms(c, nil) || !liveID(c.Origin.RequestID) || !liveID(c.Origin.CandidateID) || !catalogID.MatchString(provider) {
		return false
	}
	verified := false
	for _, raw := range c.Evidence {
		var e struct {
			Code    string
			Ordinal *int
			Details struct{ ProviderID string }
		}
		if json.Unmarshal(raw, &e) != nil {
			return false
		}
		if e.Code == "EXTERNAL_RELEASE_VERIFIED" {
			if verified || e.Ordinal == nil || *e.Ordinal != n || e.Details.ProviderID != provider {
				return false
			}
			verified = true
		}
	}
	return verified
}

func (l *liveCatalogSearch) deliveryArgs(s BatchStart, key string, sequence int64) csvObject {
	v := l.V2
	e, card := v.Evidence, v.Card
	if !liveID(card.ChallengeID) || !unitHash.MatchString(card.ConfigurationHash) || card.ExpectedVersion < 1 || card.PublicationSetID != s.CSV.Pin.Catalog.PublicationSetID {
		return nil
	}
	if e.Contract != "MeaningEvidenceV2" || e.PracticeRef != s.CSV.Pin.PracticeRef || e.Revision != card.Revision || e.Generation <= 0 || !liveID(e.OperationID) || !unitHash.MatchString(e.EvidenceHash) || !liveID(key) || sequence <= 0 {
		return nil
	}
	u := csvObject{"contract": discoveryContract, "operationId": e.OperationID, "revision": card.Revision, "challengeId": card.ChallengeID, "configurationHash": card.ConfigurationHash, "publicationSetId": card.PublicationSetID, "ordinal": e.Ordinal, "classificationGeneration": e.Generation, "evidenceHash": e.EvidenceHash, "sequence": sequence, "state": v.State}
	switch v.State {
	case "CANDIDATE_AVAILABLE":
		if l.Proposal == nil {
			return nil
		}
		c := l.Proposal.Candidate
		provider := l.provider(c.Origin)
		if !externalFit(c, e.Ordinal, provider, s.CSV) {
			return nil
		}
		u["offer"] = csvObject{"requestId": c.Origin.RequestID, "candidateId": c.Origin.CandidateID, "providerId": provider, "semanticId": c.TermRef, "assessRef": c.AssessRef, "bindingHash": c.BindingHash, "expiresAt": c.ExpiresAt, "published": c.Published}
	case "NO_MATCH":
		if !v.VerifiedPage || v.Incomplete || l.Checked != len(l.Offers) || l.Cursor != "" || len(v.Missing) > 0 || len(l.CatalogWaits) > 0 || l.LocalOnlyReason != "" {
			return nil
		}
		u["reasonCode"] = "SEARCH_COMPLETE"
	case "QUEUED", "SEARCHING", "RETRY_WAIT", "PARTIAL", "BLOCKED", "CANCELLED":
		u["reasonCode"] = v.State
	default:
		return nil
	}
	return csvObject{"practiceRef": e.PracticeRef, "analysisId": s.CSV.ModelID, "batchId": s.ID, "expectedVersion": card.ExpectedVersion, "commandKey": key, "discoveryUpdate": u}
}

func (l *liveCatalogSearch) prepareDelivery(s BatchStart, key string) bool {
	v := l.V2
	if v.pending() || l.LocalOnlyReason == "MEANING_ORIGIN_DENIED" || v.Evidence.OperationID == "" || v.Delivery != nil && v.Delivery.State == v.State {
		return false
	}
	if key == "" {
		key = uuid.NewString()
	}
	args := l.deliveryArgs(s, key, v.Sequence+1)
	if args == nil {
		return false
	}
	h, err := mutationHash("PROPOSE", args)
	if err != nil {
		return false
	}
	v.Sequence++
	v.Delivery = &liveDelivery{Phase: "PREPARED", State: v.State, CommandKey: key, RequestHash: h, Arguments: args}
	return true
}

func (l *liveCatalogSearch) endDiscovery(reason string) {
	v := l.V2
	switch {
	case reason == "MEANING_METADATA_STALE" || reason == "DISCOVERY_CARD_STALE":
		v.State = "STALE"
	case reason == "HUMAN_EXCLUDED" || reason == "DISCOVERY_CANCELLED":
		v.State = "CANCELLED"
	case reason != "" || l.LocalOnlyReason != "":
		v.State = "BLOCKED"
	case l.Proposal != nil:
		v.State = "CANDIDATE_AVAILABLE"
	case v.Incomplete || !v.VerifiedPage || l.Checked != len(l.Offers) || l.Cursor != "" || len(v.Missing) > 0 || len(l.CatalogWaits) > 0:
		v.State = "PARTIAL"
	default:
		v.State = "NO_MATCH"
	}
}

// Semantic can finish one request while another provider is still pending.
// A missing page, a skipped candidate or a truncated answer cannot prove absence.
type liveProgress struct {
	State, RecoveryState, ContinuationRequestID, ReasonCode string
	SourceProviderIDs, MissingProviderIDs                   []string
	CandidateCount, CompletedCandidateCount                 *int
	Truncated, HasMore                                      bool
	ExcludedCandidates                                      map[string]int
	CatalogWaits                                            map[string]string
}

func (l *liveCatalogSearch) progress(raw []byte, page bool, now time.Time) bool {
	var r liveProgress
	v := l.V2
	if json.Unmarshal(raw, &r) != nil || len(r.MissingProviderIDs) > 16 || len(r.SourceProviderIDs) > 16 || r.CandidateCount != nil && *r.CandidateCount < 0 {
		return false
	}
	for _, id := range slices.Concat(r.MissingProviderIDs, r.SourceProviderIDs) {
		if !catalogID.MatchString(id) {
			return false
		}
	}
	for _, id := range r.SourceProviderIDs {
		if !slices.Contains(v.Providers, id) {
			v.Providers = append(v.Providers, id)
		}
	}
	v.Missing = r.MissingProviderIDs
	if r.Truncated || r.ReasonCode == "SEARCH_INCOMPLETE" && r.ContinuationRequestID == "" {
		v.Incomplete = true
	}
	partial := len(v.Missing) > 0 || len(r.CatalogWaits) > 0
	if r.State != "SUCCEEDED" || r.ContinuationRequestID != "" || l.Stage == BatchStatus {
		switch {
		case partial && r.CandidateCount != nil && *r.CandidateCount > 0, r.ContinuationRequestID != "":
			v.State = "PARTIAL"
		case partial || r.RecoveryState == "RETRY_WAIT" || r.State == "RETRY_WAIT" || r.RecoveryState == "PAUSED_EXHAUSTED" || r.State == "EXHAUSTED":
			v.State = "RETRY_WAIT"
		default:
			v.State = "SEARCHING"
		}
		return !page
	}
	if partial {
		l.Stage = BatchStatus
		l.Due = maxTime(l.Due, now.Add(batchBackoff(l.Failures+1)))
		v.State = "PARTIAL"
		return true
	}
	if r.CompletedCandidateCount != nil && (r.CandidateCount == nil || *r.CompletedCandidateCount != *r.CandidateCount) {
		v.Incomplete = true
	}
	if r.Truncated || r.HasMore && l.Cursor == "" || r.ReasonCode != "" || r.RecoveryState != "ACTIVE" || l.LocalOnlyReason != "" {
		v.Incomplete = true
	}
	for _, n := range r.ExcludedCandidates {
		if n != 0 {
			v.Incomplete = true
		}
	}
	if r.CandidateCount != nil {
		if v.Count != nil && *v.Count != *r.CandidateCount {
			v.Incomplete = true
		}
		v.Count = r.CandidateCount
	}
	v.State = "SEARCHING"
	if page {
		if r.CandidateCount == nil || l.Cursor == "" && *r.CandidateCount != len(l.Offers) {
			v.Incomplete = true
		}
		if l.Cursor != "" {
			if slices.Contains(v.LastCursor, l.Cursor) || len(v.LastCursor) >= 100 {
				return false
			}
			v.LastCursor = append(v.LastCursor, l.Cursor)
		}
		v.VerifiedPage = l.Cursor == ""
	}
	return true
}

// Negative classification states have no operation identity. Poll only the
// existing read, never derive a search term or command from the local column.
func (l *liveCatalogSearch) classify(r orchestration.Result, start BatchStart, n int, now time.Time, scope Scope) {
	m, state, reason, delay := readMeaningV2(r.Body, start, n)
	v := l.V2
	l.LocalOnlyReason, l.Failures = reason, 0
	switch state {
	case liveWaiting, "WAIT_HUMAN":
		l.Stage = liveWaiting
		if delay == 0 {
			delay = 15 * time.Second
		}
		l.Due = maxTime(r.Observation.Due, now.Add(delay))
	case "ALLOWED":
		if m.Evidence.EvidenceHash == l.StaleHash {
			l.finish("MEANING_METADATA_STALE")
			return
		}
		v.Evidence = m.Evidence
		args := m.request(scope, start.CSV.Pin)
		v.SearchKey = args["idempotencyKey"].(string)
		v.SearchHash = Digest(args)
		l.Meaning, l.Stage, l.Due = r.Body, BatchRequest, r.Observation.Due
		state = "QUEUED"
	default:
		l.finish(reason)
	}
	v.State = state
}

// A draft is already scoped by tenant, principal, practice and mandate.
// Group transport waits by channel. A Semantic job may also identify a
// single waiting provider. Never infer a common cause from ambiguous sets.
type liveIncident struct {
	ID                 string
	Since, Due         time.Time
	Failures, Affected int
}

func (l *liveCatalogSearch) dependency() string {
	if l.V2.pending() {
		return "DELIVERY"
	}
	switch l.Stage {
	case "", liveWaiting:
		return "METADATA"
	case BatchRequest:
		return "REQUEST"
	case BatchStatus:
		if v := l.V2; v != nil && len(v.Missing) == 1 && (v.State == "RETRY_WAIT" || v.State == "PARTIAL") {
			return "PROVIDER:" + v.Missing[0]
		}
		return "STATUS"
	case BatchCandidates:
		return "CANDIDATES"
	case TableAssess:
		return "ASSESS"
	}
	return ""
}

func (p *CSVPipeline) trackLive(n int, dependency string, l *liveCatalogSearch, now time.Time) {
	failures, due := l.Failures, l.Due
	if dependency == "DELIVERY" {
		failures, due = l.V2.Delivery.Failures, l.V2.Delivery.Due
	} else if l.Stage == BatchStatus && l.Failures == 0 && due.After(now) {
		if provider := l.dependency(); provider != "STATUS" {
			if provider != dependency {
				delete(p.LiveIncidents, dependency)
			}
			dependency, failures = provider, 1
		}
	}
	if failures == 0 || !due.After(now) || !l.V2.pending() && (dependency == "DELIVERY" || l.Stage == "DONE") {
		delete(p.LiveIncidents, dependency)
		return
	}
	if p.LiveIncidents == nil {
		p.LiveIncidents = map[string]liveIncident{}
	}
	incident := p.LiveIncidents[dependency]
	if incident.ID == "" {
		incident.ID = uuid.NewString()
		incident.Since = now
	}
	incident.Failures++
	incident.Due = maxTime(due, now.Add(batchBackoff(incident.Failures)))
	incident.Affected = 0
	for k, col := range p.Columns {
		if k == n || col != nil && col.Live != nil && col.Live.V2 != nil && col.Live.dependency() == dependency {
			incident.Affected++
		}
	}
	p.LiveIncidents[dependency] = incident
}
