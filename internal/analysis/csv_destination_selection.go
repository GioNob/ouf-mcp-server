package analysis

import (
	"encoding/json"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Revision identifies the human choice. CSVSelection.Revision continues
// to fence every local checkpoint, including leases and failed reads.
type CSVSelectionPage struct {
	Revision  int64
	Ref       string
	ExpiresAt time.Time
}

// A person has the working day to choose (D-256). Onboarding may set a shorter
// expiry, and version, access and publication are checked on every read.
const csvSelectionPageLife = 8 * time.Hour

func (s *CSVSelection) preparePage(now time.Time) {
	s.Code = ""
	s.Page = &CSVSelectionPage{Revision: s.Revision + 1, ExpiresAt: minTime(now.Add(csvSelectionPageLife), s.Deadline)}
	s.State, s.Asked, s.Lists, s.Hint, s.Due = "LOOKUP", true, nil, nil, time.Time{}
}

func (p CSVSelectionPage) arguments(id string) csvObject {
	if p.Ref != "" {
		return csvObject{"selectionRef": p.Ref}
	}
	return csvObject{"analysisId": id, "selectionRevision": p.Revision, "commandKey": csvCommandKey([]any{"destination-selection", id, p.Revision})}
}

func (s *CSVSelection) stalePage(code string) {
	s.State, s.Code, s.Changed, s.Page, s.Due = "DESTINATION_REQUIRED", code, true, nil, time.Time{}
}

// A stale or expired reference never becomes a new-list offer. Let the
// person request a fresh selector under a new revision.
func (s CSVSelection) pageQuestion(id string) *CSVQuestion {
	q := &CSVQuestion{State: "DESTINATION_REQUIRED", LegacyLists: s.LegacyLists}
	if s.Page == nil {
		q.State, q.PageToken = "BASE_CHANGED", s.pageToken(id, -1)
		if s.Code == "CSV_EXPIRED" || s.Code == "CSV_WITHDRAWN" {
			q.State = s.Code
		}
	} else {
		q.SelectionRef = s.Page.Ref
	}
	return q
}

// The privacy projection has checked the exact fields, including nulls.
// Reconcile the reference and the original deadline before using a choice.
func (s *CSVSelection) receivePage(id string, result orchestration.Result, now time.Time) {
	var r struct {
		SelectionRef, State string
		ExpiresAt           time.Time
		Destination         *CSVDestination
	}
	p := *s.Page
	if result.Replay || result.Observation.Status != 200 || json.Unmarshal(result.Body, &r) != nil || r.SelectionRef == "" || p.Ref != "" && p.Ref != r.SelectionRef {
		s.State, s.Code = "BLOCKED", "CSV_REF"
		return
	}
	p.ExpiresAt = minTime(p.ExpiresAt, r.ExpiresAt)
	if r.State == "EXPIRED" || !now.Before(p.ExpiresAt) {
		s.stalePage("CSV_EXPIRED")
		return
	}
	if r.State == "STALE" {
		s.stalePage("CSV_BASE_CHANGED")
		return
	}
	creating := p.Ref == ""
	p.Ref = r.SelectionRef
	s.Page, s.Due = &p, time.Time{}
	switch r.State {
	case "PENDING":
		s.State = "PENDING"
	case "SELECTED":
		if creating {
			// Even after a lost creation receipt, read back by reference.
			s.State = "LOOKUP"
			return
		}
		if r.Destination != nil && r.Destination.valid() {
			choice := CSVSelection{Revision: p.Revision}
			s.selectList(*r.Destination, choice.token(id, *r.Destination))
			s.Page = nil
			return
		}
		fallthrough
	default:
		s.State, s.Code = "BLOCKED", "CSV_DRIFT"
	}
}
