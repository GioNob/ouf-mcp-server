package analysis

import (
	"cmp"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"time"
)

type batchOwnerCandidate struct {
	ID                string          `json:"candidateId"`
	OwnerID           string          `json:"candidate_id"`
	Label             string          `json:"label"`
	Term              string          `json:"term"`
	CanonicalURI      string          `json:"canonical_uri"`
	Score             *float64        `json:"score"`
	Reason            json.RawMessage `json:"reason"`
	MatchReason       json.RawMessage `json:"match_reason"`
	MatchReasons      []string        `json:"match_reasons"`
	ScoreReason       json.RawMessage `json:"scoreReason"`
	LegacyScoreReason json.RawMessage `json:"score_reason"`
	Gaps              json.RawMessage `json:"gaps"`
	OwnerExpiry       *time.Time      `json:"expires_at"`
}

var batchGapCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{2,79}$`)

func batchCandidateResult(col BatchWorkColumn, raw []byte, now time.Time) BatchWorkResult {
	var receipt struct {
		RequestID, State string
		Candidates       []batchOwnerCandidate
	}
	blocked := batchBlocked(col, "DISCOVERY_EVIDENCE_UNAVAILABLE")
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &receipt) != nil || receipt.RequestID != col.RequestID ||
		receipt.State != "SUCCEEDED" || receipt.Candidates == nil || len(receipt.Candidates) > 100 {
		return blocked
	}
	count := CompletedCount(col.RequestID, raw)
	if count != nil && col.CompletedCount != nil && *count != *col.CompletedCount {
		return blocked
	}
	if count == nil {
		count = col.CompletedCount
	}
	if count == nil || *count != len(receipt.Candidates) {
		return blocked
	}
	state := "NO_CANDIDATES"
	if *count == 0 {
		if !EmptyCandidatePage(col.RequestID, raw) {
			return blocked
		}
	} else {
		out, _ := DiscoveryEvidenceWithCompletion("semantic.discovery.candidates", col.RequestID, raw, count, now, time.Time{})
		if out.State != "CANDIDATES_READY" {
			return blocked
		}
		state = out.State
	}
	candidates := make([]BatchCandidate, 0, *count)
	for _, row := range receipt.Candidates {
		id, term, label := row.OwnerID, row.CanonicalURI, row.Label
		if id == "" {
			id = row.ID
		}
		if term == "" {
			term = row.Term
		}
		if label == "" {
			label = term
		}
		if (row.ID != "" && id != row.ID) || !CanonicalUUID(id) || term == "" || row.Score == nil ||
			*row.Score < 0 || *row.Score > 1 || (row.OwnerExpiry != nil && !row.OwnerExpiry.After(now)) {
			return blocked
		}
		var reason string
		for _, value := range row.MatchReasons {
			if reason = strings.Join(strings.Fields(value), " "); reason != "" {
				break
			}
		}
		if reason == "" {
			for _, raw := range []json.RawMessage{row.ScoreReason, row.LegacyScoreReason, row.MatchReason, row.Reason} {
				if json.Unmarshal(raw, &reason) == nil {
					reason = strings.Join(strings.Fields(reason), " ")
					if reason != "" {
						break
					}
				}
			}
		}
		runes := []rune(reason)
		reason = string(runes[:min(120, len(runes))])
		var ownerGaps, gaps []string
		_ = json.Unmarshal(row.Gaps, &ownerGaps)
		for _, gap := range ownerGaps {
			if batchGapCode.MatchString(gap) && !slices.Contains(gaps, gap) && len(gaps) < 3 {
				gaps = append(gaps, gap)
			}
		}
		candidates = append(candidates, BatchCandidate{ID: id, Label: label, Term: term, Score: *row.Score, Reason: reason, Gaps: gaps})
	}
	slices.SortFunc(candidates, func(a, b BatchCandidate) int {
		if a.Score != b.Score {
			return cmp.Compare(b.Score, a.Score)
		}
		if a.Term != b.Term {
			return cmp.Compare(a.Term, b.Term)
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return BatchWorkResult{Ordinal: col.Ordinal, State: "READY_FOR_DECISION", CompletedCount: count,
		Candidates: candidates, EvidenceVersion: Digest([]any{col.RequestID, candidates}),
		Outcome: Outcome{State: state, RequestID: col.RequestID, Count: count, ObservedAt: now.UTC().Format(time.RFC3339Nano)}}
}
