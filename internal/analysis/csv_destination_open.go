package analysis

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

var ErrCSVCurrent = errors.New("CSV_CURRENT")

func currentCSV(r orchestration.Result, d CSVDestination) bool {
	if d.Mode != "REPLACE" {
		return false
	}
	if r.Replay {
		// The ledger keeps no body. It records a success without a practice
		// only for this answer, see csvOpeningReceipt.
		return r.AttemptState == "SUCCEEDED" && r.ResultID == nil
	}
	return orchestration.CSVCurrentReceipt(r.Body, d.SourceID, d.BasePracticeRef, d.BasePublicationRef)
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
	// EarlierCSVAsked checks earlier openings of this file by this person,
	// also under other permissions. A finished one tells only its destination.
	EarlierCSVAsked(context.Context, Scope, Profile) (bool, error)
}

func (c Coordinator) checkpointSelection(ctx context.Context, scope Scope, start *BatchStart, next CSVSelection) error {
	store, ok := c.Store.(csvSelectionStore)
	if !ok {
		return ErrUnavailable
	}
	next.Revision = start.Selection.Revision + 1
	if err := store.SaveCSVSelection(ctx, scope, *start, next); err != nil {
		if transient, _ := orchestration.StoreFault(err); transient {
			return openingFailure(err, true)
		}
		return err
	}
	start.Selection = &next
	return nil
}

// openingOver reports an opening that can no longer reach a practice: its
// mandate ended, or the service never answered in the time it had. The file is
// safe. No mandate is extended: only a new command of the person, with a new
// proof, opens the file again.
func (start BatchStart) openingOver(now time.Time) bool {
	if !start.ReaderOpening || start.Selection == nil {
		return false
	}
	m := start.Mandate
	return start.Selection.Code == openingExhausted || m.State == "EXPIRED" || m.State == "ACTIVE" && now.UnixMilli() >= m.BoundView().ExpiresAtMs
}

// reopeningKey is the same however often the closed opening is read.
func reopeningKey(id string) string { return csvAnswerKey([]any{"csv-reopening", id}) }

// latestOpening follows the openings of this file and version. At most one,
// the last, can still go on.
func (c Coordinator) latestOpening(ctx context.Context, store BatchStore, scope Scope, sum string, start BatchStart) (BatchStart, error) {
	first := BatchIDForVersion(scope, start.Profile, start.OpeningEpoch(), start.TableDiscoveryVersion)
	for start.openingOver(time.Now()) {
		next, err := store.ReadBatchStart(ctx, scope, ReopenedBatchID(first, start.Reopened+1), sum)
		if errors.Is(err, ErrScope) {
			return start, nil
		}
		if err != nil {
			return start, err
		}
		start = next
	}
	return start, nil
}

// recordedOutcome looks for the final answer of a closed opening before the
// person has to choose again. It reads the saved state and the ledger: nothing
// is sent, nothing is saved and the mandate stays closed. Nil means that no
// final answer is known.
func (c Coordinator) recordedOutcome(ctx context.Context, i orchestration.Identity, start BatchStart, sum string) error {
	s := start.Selection
	switch s.State {
	case "CURRENT":
		return ErrCSVCurrent
	case "BLOCKED", "WITHDRAWN":
		return &CSVVersionRefusal{Code: s.Code}
	case "OPENING":
	default:
		return nil
	}
	if s.Selected == nil || !start.validOpening() {
		return nil
	}
	args, _, err := openingCommand(i.TenantID, start.ID, start.Profile, start.openingReader(), *s.Selected)
	if err != nil {
		return err
	}
	c.savedOpening = true
	result, err := c.csvCall(ctx, i, sum, start.Epoch, csvOpen, 0, args)
	final := openingOutcome(result, err, *s.Selected)
	if refusal := (*CSVVersionRefusal)(nil); errors.As(final, &refusal) && refusal.Code == "CSV_BASE_CHANGED" {
		return nil // The answer itself is to choose again.
	}
	if final != nil {
		return final
	}
	if result.AttemptState == "RUNNING" || result.AttemptState == "ADMITTED" || err != nil && result.AttemptID == uuid.Nil && !errors.Is(err, orchestration.ErrAttemptNotFound) {
		// The answer is still on its way, or the ledger could not be read.
		if wait := openingFailure(err, true); wait != nil {
			return wait
		}
	}
	return nil
}

func (c Coordinator) reopening(ctx context.Context, i orchestration.Identity, store BatchStore, scope Scope, sum string, start BatchStart) (BatchStart, error) {
	last, err := c.latestOpening(ctx, store, scope, sum, start)
	if err != nil {
		return start, err
	}
	refusal := &CSVVersionRefusal{Code: CSVOpeningOver, Restart: last.Mandate.CommandKey}
	if !last.openingOver(time.Now()) {
		return last, refusal
	}
	final := c.recordedOutcome(ctx, i, last, sum)
	if final != nil && !errors.As(final, &refusal) {
		return last, final
	}
	refusal.Restart = reopeningKey(last.ID)
	return last, refusal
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
			refusal := &CSVVersionRefusal{Code: s.Code}
			if start.openingOver(time.Now()) {
				refusal.Restart = reopeningKey(start.ID)
			}
			return nil, refusal
		case "CURRENT":
			return nil, ErrCSVCurrent
		case "DESTINATION_REQUIRED":
			stale := s.Code == "CSV_EXPIRED" || s.Code == "CSV_WITHDRAWN" || s.Code == "CSV_BASE_CHANGED"
			if answer == s.pageToken(start.ID, -1) || !stale && s.needsPage() {
				s.Deadline = time.UnixMilli(start.Mandate.BoundView().ExpiresAtMs)
				s.preparePage(time.Now().UTC())
				answer = ""
			} else if stale {
				return nil, s.pageQuestion(start.ID)
			} else if !s.choose(start.ID, answer) {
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
			b, err := c.openCSV(ctx, i, start.ID, start.Profile, start.Epoch, sum, start.openingReader(), *s.Selected)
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
		case "LOOKUP", "WAITING", "READING", "BASE_CHANGED", "PENDING":
			now := time.Now().UTC()
			s.Deadline = time.UnixMilli(start.Mandate.BoundView().ExpiresAtMs)
			if now.Before(s.Due) {
				d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, SavedDue: s.Due, Deadline: s.Deadline})
				if d.Action() != orchestration.Wait {
					return nil, ErrUnavailable
				}
				return nil, &CSVOpeningWait{d}
			}
			if !now.Before(s.Deadline) {
				return nil, ErrExpired
			}
			if s.Page != nil && !now.Before(s.Page.ExpiresAt) {
				s.stalePage("CSV_EXPIRED")
				break
			}
			if s.State == "PENDING" && answer != "" {
				return nil, s.pageQuestion(start.ID)
			}
			budget := orchestration.AttemptEvent{Number: s.Attempts, Limit: MaxRetryAttempts, Deadline: s.Deadline}
			if budget.Slow(now) {
				s.State, s.Code = "BLOCKED", openingExhausted
				break
			}
			op, args := orchestration.RowDestinations, csvObject{}
			if s.Page != nil {
				op, args = orchestration.RowDestinationSelection, s.Page.arguments(start.ID)
				answer = ""
				if err := VerifyTableMandate(ctx, *start); err != nil {
					return nil, openingFailure(err, true)
				}
			}
			s.Attempts++
			s.State, s.Due = "READING", minTime(now.Add(csvDispatchLease+batchBackoff(s.Attempts)), s.Deadline)
			if err := save(s); err != nil {
				return nil, err
			}
			s = *start.Selection
			readCtx, cancel := context.WithDeadline(ctx, s.Deadline)
			result, err := c.csvCall(readCtx, i, sum, start.Epoch, csvRead, op, args)
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			now = time.Now().UTC()
			refusal := versionRefusal(result)
			status := result.Observation.Status
			switch {
			case !now.Before(s.Deadline):
				return nil, ErrExpired
			case s.Page == nil && (errors.Is(err, orchestration.ErrResultLimit) || status == 413 && refusal != nil && refusal.Code == "ROW_SIZE"):
				s.preparePage(now)
			case s.Page != nil && refusal != nil && (refusal.Code == "CSV_EXPIRED" || refusal.Code == "CSV_WITHDRAWN" || refusal.Code == "CSV_BASE_CHANGED"):
				s.stalePage(refusal.Code)
			case s.Page == nil && refusal != nil && (refusal.Code == orchestration.CSVVersionInvalid || status == 404 && refusal.Code != "CSV_AUTHORITY"):
				s.offer(nil)
				s.Code = orchestration.CSVVersionInvalid
				answer = ""
			case refusal != nil:
				s.State, s.Code = "BLOCKED", refusal.Code
			case err != nil:
				d := orchestration.DecisionFromError(err)
				if d.Action() != orchestration.Wait && !orchestration.ExchangeTransient(status, err) {
					s.State, s.Code = "BLOCKED", "CSV_BLOCKED"
				} else {
					s.pause(now, maxTime(result.Observation.Due, d.Due()))
				}
			case s.Page != nil:
				s.receivePage(start.ID, result, now)
			default:
				lists, e := readCSVLists(result.Body)
				if result.Replay || status != 200 || e != nil && lists == nil {
					s.State, s.Code = "BLOCKED", "CSV_DRIFT"
				} else {
					s.offer(lists)
					if e != nil {
						s.Code = orchestration.CSVVersionInvalid
					}
					if s.needsPage() {
						s.preparePage(now)
					}
					answer = ""
				}
			}
		default:
			return nil, ErrProfile
		}
		if err := save(s); err != nil {
			return nil, err
		}
		if s.State == "PENDING" {
			return nil, s.pageQuestion(start.ID)
		}
	}
}
