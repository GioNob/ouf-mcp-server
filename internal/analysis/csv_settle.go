package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// What a refused dispatch means for the proposal.
//
//	SENT_UNCERTAIN --known code on the content--------> REFUSED, the agent proposes again
//	SENT_UNCERTAIN --proof of a column out of date----> REFUSED, see csv_stale_proof.go
//	SENT_UNCERTAIN --refusal without a usable reason--> SENT_UNCERTAIN, ServiceWait
//	SENT_UNCERTAIN --the last of those, not received--> REFUSED, the person chooses
//	SENT_UNCERTAIN, ServiceWait --the owner has it----> VERIFYING
//	SENT_UNCERTAIN, ServiceWait --it never arrived----> PREPARED, same command after a growing wait
//	SENT_UNCERTAIN, ServiceWait --the practice moved--> HELD
//	SENT_UNCERTAIN --authorization withdrawn----------> HELD
//	HELD on an unexplained refusal, no ServiceWait ---> SENT_UNCERTAIN, ServiceWait
//
// ServiceWait is never cleared, so a closed proposal opens again only once.
// A status alone never proves that a proposal is wrong. The owner receipt
// always precedes another dispatch of the same command.

// CSVUnexplained closes a proposal that the owner keeps refusing without a
// reason. An answer 4xx is not a service that is down: sending the same
// proposal again a few times covers a passing defect, and then a person decides.
const (
	CSVUnexplained = "CSV_REFUSED_WITHOUT_REASON"
	maxUnexplained = 3
)

// CSVCorrectable lists the owner codes that name a defect of the proposal.
// Pins, authority and bindings are not here: a person cannot correct them.
func CSVCorrectable(code string) bool {
	switch orchestration.CSVRejection(orchestration.RowPropose, 422, code) {
	case orchestration.ErrCSVShape, orchestration.ErrLocalKeyInvalid, orchestration.ErrLocalKeyUsage, orchestration.ErrRecordPropertyRequired:
		return true
	}
	return false
}

// unexplained reports a refusal that does not say what to change.
func (r CSVRevision) unexplained(s BatchStart, d orchestration.Decision) bool {
	if !liveCSV(s.CSV) || r.Reading == nil {
		return false
	}
	o := d.Observation()
	switch o.Status {
	case 400, 413, 422:
		if d.Action() == orchestration.Stop {
			// Also a known code, while an earlier dispatch has no outcome.
			return d.Diagnosis() == nil || d.Diagnosis() == orchestration.ErrCSVShape || d.Diagnosis() == orchestration.ErrStaleBinding || CSVCorrectable(o.Code)
		}
		return d.Action() == orchestration.Correct && d.Diagnosis() == orchestration.ErrCSVShape && !CSVCorrectable(o.Code)
	case 409:
		return d.Action() == orchestration.Stop && d.Diagnosis() == orchestration.ErrRevisionConflict
	}
	return false
}

// The previous worker could close an unchanged proposal on a local limit.
// Preserve the open admission, owner key and any outstanding receipt.
func (r CSVRevision) reopens() bool {
	if r.State == "HELD" && r.Reading != nil && CanonicalUUID(r.CommandKey) &&
		slices.Equal(r.Reasons, []string{orchestration.AttemptBudgetCode}) {
		return r.StoppedAt == CSVUncertain || r.StoppedAt == CSVPrepared || r.StoppedAt == "VERIFYING"
	}
	return r.State == "HELD" && r.StoppedAt == CSVUncertain && r.Reading != nil && !r.ServiceWait && !r.DispatchOpen && CanonicalUUID(r.CommandKey) &&
		(slices.Equal(r.Reasons, []string{ErrConflict.Error()}) || slices.Equal(r.Reasons, []string{unnamedCode}))
}

func (r CSVRevision) reopened() CSVRevision {
	if slices.Equal(r.Reasons, []string{orchestration.AttemptBudgetCode}) {
		r.State, r.Reasons = r.StoppedAt, r.StoppedReasons
	} else {
		r.State, r.Delivery, r.Reasons = CSVUncertain, DeliveryUncertain, nil
		r.Due, r.ConsecutiveFailures = time.Time{}, 0
	}
	r.StoppedAt, r.StoppedReasons = "", nil
	r.ServiceWait = true
	r.Serial++
	return r
}

// Waiting tells the person that a service, and not a choice, holds the work.
func (r CSVRevision) Waiting() bool {
	switch r.State {
	case CSVRefused:
		return r.identicalQuestion() && !r.Due.IsZero()
	case CSVPrepared, CSVUncertain, "VERIFYING":
		return r.OwnerWait || r.ServiceWait && r.ConsecutiveFailures > 0
	}
	return false
}

// AtRequestLimit tells that a proposal not sent yet waits for our own window,
// and until when. Any other pause moves Due and ends it.
func (r CSVRevision) AtRequestLimit() bool {
	return r.State == CSVPrepared && !r.Due.IsZero() && r.WindowEnd.Equal(r.Due)
}

// Waiting is the same wait while the terms are collected.
func (j CSVTerms) Waiting() bool {
	return j.ServiceWait && j.ConsecutiveFailures > 0 || j.Stage == "HELD" && j.Reason == unnamedCode
}

const csvServiceWait = "CSV_SERVICE_WAIT"

const CSVComparisonEnded = "CSV_COMPARISON_ENDED"

// Only the continuation of this practice is evidence. Never forward the
// owner's command key, free text or arguments to the client.
func csvComparisonStep(raw json.RawMessage, state, source, practice string, version int64) (phase, id string, due, end time.Time) {
	var step struct {
		Action, Tool, ReasonCode string
		PollAfterSeconds         int
		Deadline                 time.Time
		Arguments                struct {
			SourceID, OnboardingVersionID, AnalysisID string
			ExpectedVersion                           int64
		}
	}
	if !rowOwnerNext(raw) || json.Unmarshal(raw, &step) != nil {
		return
	}
	versions := manifest.CSVVersionEnabled()
	if versions && state == "HELD" && step.Action == "BLOCKED" && step.ReasonCode == CSVComparisonEnded {
		phase = CSVComparisonEnded
		return
	}
	a := step.Arguments
	if state != "VERIFIED" && state != "PASS" || a.SourceID != source || a.OnboardingVersionID != practice {
		return
	}
	switch {
	case versions && step.Action == "POLL" && step.Tool == "source.onboarding.read" && (step.ReasonCode == "CSV_VERIFYING" || step.ReasonCode == csvServiceWait):
		if step.PollAfterSeconds > 0 && step.PollAfterSeconds <= 900 && !step.Deadline.IsZero() {
			phase, due, end = "WAITING", time.Now().Add(time.Duration(step.PollAfterSeconds)*time.Second), step.Deadline
			if step.ReasonCode == csvServiceWait {
				phase = csvServiceWait
			}
		}
	case step.Action == "CALL_TOOL" && step.Tool == "source.onboarding.review.prepare" && step.ReasonCode == "PREPARE_SOURCE_REVIEW" && a.ExpectedVersion == version && ValidateID(a.AnalysisID) == nil:
		id = a.AnalysisID
		if versions {
			phase = "READY"
		}
	}
	return
}

func (r CSVRevision) Comparing() bool {
	return r.State == "PASS" && (r.Comparison == "WAITING" || r.Comparison == csvServiceWait)
}

// observeWait reads the wait that the owner declares for its own check.
func (r *CSVRevision) observeWait(raw json.RawMessage) {
	var step struct{ Action, ReasonCode string }
	r.OwnerWait = json.Unmarshal(raw, &step) == nil && step.Action == "POLL" && step.ReasonCode == csvServiceWait
	r.ServiceWait = r.ServiceWait || r.OwnerWait
}

// settle finds out what the owner did with a dispatch that it refused without
// a reason. It only reads.
func (c Coordinator) settle(ctx context.Context, i orchestration.Identity, sum string, s BatchStart, rev CSVRevision) (next CSVRevision, wait orchestration.Decision, obs orchestration.OwnerObservation, err error) {
	later := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule})
	if err = c.csvAuthority(ctx, i, s); err != nil {
		return rev, wait, obs, err
	}
	query := rev.reconcileQuery(s)
	result, err := c.csvCall(ctx, i, sum, s.Epoch, csvRead, orchestration.RowReconcile, query, s.CSV.Pin)
	if errors.Is(err, ErrCSVFileChanged) {
		return rev, wait, obs, err
	}
	if err == nil {
		if err = rev.reconcile(s, result.Body); err == nil {
			rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
			return rev, wait, obs, nil
		}
		if !errors.Is(err, ErrUnavailable) {
			return rev, wait, obs, err
		}
		if status, _ := previewObject(result.Body)["status"].(string); status != "UNKNOWN" {
			return rev, later, obs, nil
		}
		if time.Now().Before(rev.ResendAt) {
			return rev, later, obs, nil // The answer may still arrive, see csv_receipt.go.
		}
	} else if result.Observation.Status != 409 || rev.MeaningOffers != nil {
		// A conflict cannot authorize changing the evidence under this key.
		return rev, wait, result.Observation, err
	}
	// No receipt proves the delivery. The practice tells whether the command
	// can still be sent.
	p := s.CSV.Pin
	result, err = c.csvPracticeRead(ctx, i, sum, s.Epoch, p, s.CSV.ReviewMeanings())
	if err != nil {
		return rev, wait, result.Observation, err
	}
	var owner struct {
		State, BasisHash, SourceID, OnboardingVersionID, ProfileHash string
		Version, LockVersion                                         int64
		Revision                                                     *int64
		Next                                                         json.RawMessage
	}
	if !ValidEvidenceJSON(result.Body) || json.Unmarshal(result.Body, &owner) != nil || owner.Revision == nil || owner.LockVersion != owner.Version || owner.ProfileHash != p.ProfileHash ||
		owner.SourceID != p.SourceID || owner.OnboardingVersionID != p.PracticeRef || owner.Version < rev.OwnerVersion || !rowOwnerNext(owner.Next) {
		return rev, wait, obs, ErrProfile
	}
	control, valid := orchestration.ReadCSVContinuation(result.Body)
	if !valid || control != nil && (!control.For(p.SourceID, p.PracticeRef, p.ProfileHash) || control.Terminal) {
		return rev, wait, obs, ErrConflict
	}
	switch *owner.Revision {
	case rev.Revision:
		if owner.BasisHash == rev.BasisHash && owner.State != "REJECTED" && owner.Version > rev.OwnerVersion {
			// The practice holds exactly this proposal.
			if err = rev.accept(s, reconcileReply{Status: "SUCCEEDED", PracticeRef: p.PracticeRef, Version: owner.Version, State: "VERIFYING"}); err != nil {
				return rev, wait, obs, err
			}
			rev.Due, rev.ConsecutiveFailures = time.Time{}, 0
			rev.Continuation = control
			return rev, wait, obs, nil
		}
	case rev.Revision - 1:
		if !csvDraftContinuation(result.Body, p) {
			return rev, wait, obs, ErrConflict
		}
		free := owner.Version == rev.OwnerVersion
		if !free {
			// Only a new catalog can move the version of the same revision.
			// The prepared proposal is then checked again before it is sent.
			pin, e := c.csvPin(ctx, i, s.Profile, s.Epoch, sum, s)
			if e != nil {
				return rev, wait, obs, propagationDelay(e)
			}
			free = s.CSVSuccessor(pin)
		}
		if free && rev.Unexplained >= maxUnexplained && owner.Version == rev.OwnerVersion {
			slog.Error(CSVUnexplained, "refusals", rev.Unexplained, "action", "CHECK_ONBOARDING_ANSWER")
			rev.refuse(CSVUnexplained)
			return rev, wait, obs, nil
		}
		if free {
			rev.State, rev.Delivery, rev.EarlierUnknown = CSVPrepared, DeliveryPrepared, false
			if rev.RefreshedBy != "" {
				rev.Continuation = nil
			}
			rev.answered()
			return rev, later, obs, nil
		}
	}
	rev.stop(ErrConflict.Error())
	return rev, wait, obs, nil
}
