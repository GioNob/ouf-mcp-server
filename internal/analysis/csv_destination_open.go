package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

var ErrCSVCurrent = errors.New("CSV_CURRENT")

func currentCSV(body []byte, d CSVDestination) bool {
	var v struct {
		State, SourceID, PracticeRef, PublicationRef string
		SequenceNo                                   int64
	}
	_, ok := closedFields(body, "state", "sourceId", "practiceRef", "publicationRef", "sequenceNo")
	return ok && ValidEvidenceJSON(body) && d.Mode == "REPLACE" && json.Unmarshal(body, &v) == nil && v.State == "CURRENT" && v.SourceID == d.SourceID && v.PracticeRef == d.BasePracticeRef && v.PublicationRef == d.BasePublicationRef && v.SequenceNo > 0 && v.SequenceNo < 1<<53
}

func versionRefusal(r orchestration.Result) *CSVVersionRefusal {
	o := r.Observation
	if o.Status < 400 || o.Status >= 500 || orchestration.ExchangeTransient(o.Status, nil) || o.Reason == orchestration.CredentialWait {
		return nil
	}
	code := o.Code
	if !orchestration.CSVVersionCode(code) {
		code = "CSV_BLOCKED"
		if o.Status == 401 || o.Status == 403 {
			code = "CSV_AUTHORITY"
		}
	}
	return &CSVVersionRefusal{Code: code}
}

type csvSelectionStore interface {
	SaveCSVSelection(context.Context, Scope, BatchStart, CSVSelection) error
}

func (c Coordinator) checkpointSelection(ctx context.Context, scope Scope, start *BatchStart, next CSVSelection) error {
	store, ok := c.Store.(csvSelectionStore)
	if !ok {
		return ErrUnavailable
	}
	next.Revision = start.Selection.Revision + 1
	if err := store.SaveCSVSelection(ctx, scope, *start, next); err != nil {
		return err
	}
	start.Selection = &next
	return nil
}

func (start BatchStart) openingReader() string {
	if start.Selection != nil && !start.Selection.Typed {
		return ""
	}
	return savedContract(start.ReaderContract)
}
func (start BatchStart) validOpening() bool {
	if start.Selection != nil && !manifest.CSVVersionEnabled() {
		return false
	}
	if start.openingReader() == "" {
		return start.ReaderContract == ""
	}
	return negotiateReaders() && csvReaders[start.openingReader()] != nil
}

// The signed mandate and the profile pin are checked before entering here.
// Reserve a read before dispatch. A crash costs an attempt and the lease is
// the earliest time another reader can take over. No transaction spans I/O.
func (c Coordinator) versionedOpening(ctx context.Context, i orchestration.Identity, start *BatchStart, sum string) (*CSVBinding, error) {
	if !manifest.CSVVersionEnabled() || !slices.Contains(i.Scopes, csvRead) || !slices.Contains(i.Scopes, csvReview) || !slices.Contains(i.Scopes, csvOpen) {
		return nil, ErrScope
	}
	scope := IdentityScope(i)
	save := func(next CSVSelection) error { return c.checkpointSelection(ctx, scope, start, next) }
	answer := c.CSVChoice
	for {
		s := *start.Selection
		switch s.State {
		case "BLOCKED", "WITHDRAWN":
			return nil, &CSVVersionRefusal{Code: s.Code}
		case "CURRENT":
			return nil, ErrCSVCurrent
		case "DESTINATION_REQUIRED":
			if !s.choose(start.ID, answer) {
				return nil, s.question(start.ID, answer)
			}
		case "DESTINATION_SELECTED":
			s.State = "OPENING"
		case "OPENING":
			if s.Selected == nil || !s.Selected.valid() || answer != "" && answer != s.Answer || c.CSVPage != nil && *c.CSVPage != *s.Selected {
				return nil, ErrConflict
			}
			if err := VerifyTableMandate(ctx, *start); err != nil {
				return nil, openingFailure(err, true)
			}
			b, err := c.openCSV(ctx, i, start.Profile, start.Epoch, sum, start.openingReader(), *s.Selected)
			var refused *CSVVersionRefusal
			switch {
			case errors.Is(err, ErrCSVCurrent):
				s.State = "CURRENT"
			case errors.As(err, &refused):
				s.State, s.Code = "BLOCKED", refused.Code
				if s.Code == "CSV_WITHDRAWN" {
					s.State = "WITHDRAWN"
				}
				if s.Code == "CSV_BASE_CHANGED" {
					s.State, s.Changed, s.Selected, s.Answer, s.Code = "BASE_CHANGED", true, nil, "", ""
					answer = ""
				}
			default:
				if err != nil {
					return nil, openingFailure(err, true)
				}
				return b, nil
			}
		case "LOOKUP", "WAITING", "READING", "BASE_CHANGED":
			now := time.Now().UTC()
			if s.Deadline.IsZero() {
				s.Deadline = minTime(now.Add(batchBudget), time.UnixMilli(start.Mandate.BoundView().ExpiresAtMs))
			}
			if now.Before(s.Due) {
				d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: s.Due, Deadline: s.Deadline})
				if d.Action() != orchestration.Wait {
					return nil, ErrUnavailable
				}
				return nil, &CSVOpeningWait{d}
			}
			if attemptBudget(time.Now, s.Attempts, s.Deadline).Action() != orchestration.Proceed {
				s.State, s.Code = "BLOCKED", "BUDGET_EXHAUSTED"
				break
			}
			s.Attempts++
			s.State, s.Due = "READING", minTime(now.Add(10*time.Second+batchBackoff(s.Attempts)), s.Deadline)
			if err := save(s); err != nil {
				return nil, err
			}
			readCtx, cancel := context.WithDeadline(ctx, s.Deadline)
			result, err := c.csvCall(readCtx, i, sum, start.Epoch, csvRead, orchestration.RowDestinations, csvObject{})
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			now = time.Now().UTC()
			refusal := versionRefusal(result)
			switch {
			case !now.Before(s.Deadline):
				s.State, s.Code = "BLOCKED", "BUDGET_EXHAUSTED"
			case refusal != nil:
				s.State, s.Code = "BLOCKED", refusal.Code
			case err != nil:
				d := orchestration.DecisionFromError(err)
				if d.Action() != orchestration.Wait && !orchestration.ExchangeTransient(result.Observation.Status, err) {
					s.State, s.Code = "BLOCKED", "CSV_BLOCKED"
				} else {
					s.pause(now, maxTime(result.Observation.Due, d.Due()))
				}
			default:
				lists, e := readCSVLists(result.Body)
				if e != nil || result.Replay || result.Observation.Status != 200 {
					s.State, s.Code = "BLOCKED", "CSV_DRIFT"
				} else {
					s.offer(lists)
					answer = ""
				}
			}
		default:
			return nil, ErrProfile
		}
		if err := save(s); err != nil {
			return nil, err
		}
	}
}
