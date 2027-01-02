package kernel

import (
	"encoding/json"
	"regexp"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

var publicProvider = regexp.MustCompile("^[a-z][a-z0-9-]{0,31}$")

// Server-side diagnostics can contain the query, sample values or arbitrary
// provider text. Project the observation before either MCP representation.
func discoveryForChat(raw []byte, request string) ([]byte, bool) {
	if !analysis.ValidEvidenceJSON(raw) {
		return nil, false
	}
	var in nextstep.Object
	if json.Unmarshal(raw, &in) != nil || in == nil {
		return nil, false
	}
	id, _ := in["requestId"].(string)
	if !analysis.CanonicalUUID(id) || request != "" && id != request {
		return nil, false
	}
	out := nextstep.Object{"requestId": id}
	if v, ok := in["continuationRequestId"].(string); ok {
		if !analysis.CanonicalUUID(v) || v == id {
			return nil, false
		}
		out["continuationRequestId"] = v
	}
	for _, k := range []string{"state", "recoveryState", "localOnlyReason"} {
		if in[k] == nil {
			continue
		}
		switch in[k] {
		case "RUNNING", "PENDING", "SUCCEEDED", "FAILED", "CANCELLED", "RETRY_WAIT", "EXHAUSTED", "ACTIVE", "BLOCKED", "PAUSED_EXHAUSTED", "TERMS_ORIGIN_UNVERIFIED", "LIVE_TERMS_OR_CATALOG_UNAVAILABLE", "LIVE_CATALOG_CONFIGURATION_INVALID", "LIVE_CATALOG_NOT_REGISTERED":
			out[k] = in[k]
		default:
			return nil, false
		}
	}
	for _, k := range []string{"nextAttemptAt", "createdAt", "completedAt", "budgetDeadline", "expiresAt", "notBefore"} {
		if v, ok := in[k]; ok {
			if v != nil {
				str, _ := v.(string)
				if _, err := time.Parse(time.RFC3339Nano, str); err != nil {
					return nil, false
				}
			}
			out[k] = v
		}
	}
	for _, k := range []string{"attemptCount", "candidateCount", "completedCandidateCount", "pollAfterSeconds", "retryAfterSeconds"} {
		if v, ok := in[k]; ok {
			n, valid := v.(float64)
			if !valid || n < 0 || n > 1<<53-1 || n != float64(int64(n)) {
				return nil, false
			}
			out[k] = n
		}
	}
	if states, ok := in["catalogStates"].(nextstep.Object); ok {
		clean := nextstep.Object{}
		for id, state := range states {
			if !publicProvider.MatchString(id) {
				continue
			}
			switch state {
			case "NEVER_SENT", "SENT", "ANSWERED", "WAITING", "REJECTED":
				clean[id] = state
			}
		}
		out["catalogStates"] = clean
	}
	for _, key := range []string{"sourceProviderIds", "missingProviderIds", "allowedActions"} {
		values, ok := in[key].([]any)
		if !ok {
			continue
		}
		clean := []string{}
		for _, v := range values {
			id, _ := v.(string)
			if key == "allowedActions" {
				if id != "POLL_DISCOVERY" && id != "LIST_CANDIDATES" && !(id == "ADOPT_CANDIDATE" && in["state"] == "SUCCEEDED") {
					continue
				}
			} else if !publicProvider.MatchString(id) {
				continue
			}
			clean = append(clean, id)
		}
		out[key] = clean
	}
	if waits, ok := in["catalogWaits"].(nextstep.Object); ok {
		clean := nextstep.Object{}
		for k := range waits {
			if publicProvider.MatchString(k) {
				clean[k] = "Catalogo in attesa. La ricerca riprende automaticamente se serve ancora."
			}
		}
		out["catalogWaits"] = clean
	}
	if matches, ok := in["localMatches"].([]any); ok {
		clean := []nextstep.Object{}
		for _, v := range matches {
			m, _ := v.(nextstep.Object)
			a, _ := m["artifactId"].(string)
			r, _ := m["revisionId"].(string)
			p, _ := m["publicationSetId"].(string)
			iri, _ := m["semanticId"].(string)
			if analysis.CanonicalUUID(a) && analysis.CanonicalUUID(r) && analysis.CanonicalUUID(p) && analysis.ValidCSVClassIRI(iri) {
				clean = append(clean, nextstep.Object{"artifactId": a, "revisionId": r, "publicationSetId": p, "semanticId": iri})
			}
		}
		out["localMatches"] = clean
	}
	if rows, ok := in["candidates"].([]any); ok {
		allowed := map[string]bool{}
		if ids, ok := in["adoptableCandidateIds"].([]any); ok && in["state"] == "SUCCEEDED" {
			for _, v := range ids {
				if id, ok := v.(string); ok {
					allowed[id] = true
				}
			}
		}
		clean := []nextstep.Object{}
		adoptable := []string{}
		for _, v := range rows {
			row, _ := v.(nextstep.Object)
			key := "candidateId"
			if row[key] == nil {
				key = "candidate_id"
			}
			id, _ := row[key].(string)
			if !analysis.CanonicalUUID(id) {
				return nil, false
			}
			c := nextstep.Object{key: id}
			provider, _ := row["providerId"].(string)
			trust, _ := row["providerTrust"].(string)
			if publicProvider.MatchString(provider) && (trust == "HIGH" || trust == "MEDIUM" || trust == "LOW") {
				c["providerId"], c["providerTrust"] = provider, trust
			}
			if allowed[id] && row["state"] == "AVAILABLE" {
				adoptable = append(adoptable, id)
			}
			clean = append(clean, c)
		}
		out["candidates"], out["adoptableCandidateIds"] = clean, adoptable
	}
	data, err := json.Marshal(out)
	return data, err == nil
}
