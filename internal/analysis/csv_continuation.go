package analysis

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// Only the public fields are part of the attestation. Keep the existing
// checks for missing fields, wrong types, ordinals and mismatched hashes.
func retainCSVFields(obj csvObject, keys ...string) {
	for k := range obj {
		if !slices.Contains(keys, k) {
			delete(obj, k)
		}
	}
}
func projectPublicModel(raw any) {
	model, _ := raw.(csvObject)
	retainCSVFields(model, "contract", "analysisId", "revision", "result")
	result, _ := model["result"].(csvObject)
	retainCSVFields(result, "status", "binding")
	binding, _ := result["binding"].(csvObject)
	retainCSVFields(binding, "basisHash", "profileHash")
}

func CSVPublication(publication, canonical any) bool {
	ref, _ := publication.(string)
	typ, _ := canonical.(string)
	return len(ref) <= 128 && csvBundle.MatchString(ref) && csvType.MatchString(typ)
}

func csvDraftContinuation(body []byte, p CSVPin) bool {
	c, ok := orchestration.ReadCSVContinuation(body)
	return ok && (c == nil || c.For(p.SourceID, p.PracticeRef, p.ProfileHash) && !c.Terminal && c.Next.Actor != "HUMAN_THS")
}

func (r CSVRevision) Closed() bool { return r.Continuation != nil && r.Continuation.Terminal }
func (r CSVRevision) waitingRows() bool {
	c := r.Continuation
	return c != nil && !c.Terminal && c.Next.Actor == "HUMAN_THS" && c.Next.Reason == CSVAllRowsQuarantined && r.State == CSVRefused && r.AllRowsQuarantined()
}

// The terms registry can pause or resume a live card without issuing a new one.
func (r CSVRevision) termsWaitChanged(next CSVRevision) bool {
	a, b := r.Continuation, next.Continuation
	if a == nil || b == nil || a.Terminal || b.Terminal || a.State != "IN_REVIEW" || b.State != a.State ||
		!b.For(a.SourceID, a.PracticeRef, a.ProfileHash) || a.Version != b.Version || a.Revision != b.Revision ||
		a.BasisHash != b.BasisHash || a.ReceiptRef != b.ReceiptRef || r.Receipt != next.Receipt {
		return false
	}
	if b.WaitingForTerms() && !next.ChallengeRenewable && next.ReviewURL == "" && next.ReviewEnd.IsZero() {
		// Expiry can remove the link before the registry finishes or the
		// recorded status changes. Never bring a card back this way.
		return a.Next.Action == "WAIT_FOR_HUMAN" && !r.ReviewEnd.IsZero() && !time.Now().Before(r.ReviewEnd) ||
			a.WaitingForTerms() && a.ChallengeStatus == "CREATED" && b.ChallengeStatus == "EXPIRED"
	}
	return a.Next.Action == "WAIT_FOR_HUMAN" && b.Next.Action == a.Next.Action &&
		(a.Next.Reason == orchestration.CSVTermRecheck) != (b.Next.Reason == orchestration.CSVTermRecheck) &&
		next.ReviewURL != "" && r.ReviewLinkHash == Digest(next.ReviewURL) && next.ReviewLinkHash == r.ReviewLinkHash && next.ReviewEnd.Equal(r.ReviewEnd)
}

func (r CSVRevision) anomaliesResolved(next CSVRevision) bool {
	a, b := r.Continuation, next.Continuation
	return a != nil && b != nil && !a.Terminal && b.Terminal && a.AnomalyReviewPending != nil && *a.AnomalyReviewPending &&
		b.AnomalyReviewPending != nil && !*b.AnomalyReviewPending && b.For(a.SourceID, a.PracticeRef, a.ProfileHash) &&
		b.Revision == a.Revision && b.BasisHash == a.BasisHash && b.ReceiptRef == a.ReceiptRef && b.OutcomeReceiptRef == a.OutcomeReceiptRef && next.Receipt == r.Receipt
}

// A withdrawn publication no longer exposes the lot. Only a read or a
// final stop can replace the visible checkpoint, never another command.
func withdrawalAfterVisible(old, c *orchestration.CSVContinuation) bool {
	return old != nil && c != nil && old.State == "VISIBLE" && old.OutcomeReceiptRef != "" && c.ReceiptRef == old.ReceiptRef && c.BasisHash == old.BasisHash && c.For(old.SourceID, old.PracticeRef, old.ProfileHash) && CSVWithdrawal(c)
}

func (r CSVRevision) withdrawn(c *orchestration.CSVContinuation) CSVRevision {
	r.Serial++
	r.State, r.LastPublication, r.OwnerVersion, r.Continuation = "HELD", "VISIBLE", c.Version, c
	r.PublicationRef, r.CanonicalType, r.Outcome, r.LoadOutcome = "", "", nil, nil
	r.OwnerWait, r.ServiceWait = !c.Terminal, !c.Terminal
	r.Due = time.Time{}
	return r
}

// CSVWithdrawal identifies the two owner responses that no longer carry a lot.
func CSVWithdrawal(c *orchestration.CSVContinuation) bool {
	if c.OutcomeReceiptRef != "" || c.State != "HELD" {
		return false
	}
	if c.Terminal {
		return c.WorkflowState == "WITHDRAWN" && c.ReasonCode == "PUBLICATION_WITHDRAWN" && c.Next.Action == "BLOCKED" && c.Next.Actor == "HUMAN_THS" && c.Next.Reason == "CSV_WITHDRAWN"
	}
	return c.WorkflowState == "APPROVED" && c.ReasonCode == "READINESS_BACKOFF" && c.Next.Action == "POLL" && c.Next.Reason == "CSV_SERVICE_WAIT" && slices.Equal(c.Next.TerminalStates, []string{"BLOCKED"})
}

// Compare after applying any separately verified change of plan.
func (r *CSVRevision) continuation(p CSVPin, body []byte) error {
	c, ok := orchestration.ReadCSVContinuation(body)
	if !ok || c == nil && r.Continuation != nil {
		return ErrProfile
	}
	if c == nil {
		return nil
	}
	if !c.For(p.SourceID, p.PracticeRef, p.ProfileHash) || c.Revision != r.Revision || c.BasisHash != r.BasisHash || c.Version < r.OwnerVersion ||
		r.Receipt != "" && c.ReceiptRef != r.Receipt && c.State != "STALE" {
		return ErrConflict
	}
	if old := r.Continuation; old != nil && old.Revision == c.Revision && !withdrawalAfterVisible(old, c) {
		if old.ReceiptRef != "" && old.ReceiptRef != c.ReceiptRef && c.State != "STALE" || old.OutcomeReceiptRef != "" && c.OutcomeReceiptRef != old.OutcomeReceiptRef || old.Terminal && !c.Terminal {
			return ErrConflict
		}
	}
	var wire struct{ VerifiedReceiptRef, ReviewURL, ChallengeID string }
	if json.Unmarshal(body, &wire) != nil || wire.VerifiedReceiptRef != "" && wire.VerifiedReceiptRef != c.ReceiptRef {
		return ErrProfile
	}
	if c.State == "VISIBLE" {
		r.ReviewEnd = time.Time{}
	}
	if c.AnomalyReviewPending != nil && *c.AnomalyReviewPending {
		if !orchestration.CSVChallengeLink(wire.ReviewURL, wire.ChallengeID) {
			return ErrProfile
		}
		r.ReviewURL = wire.ReviewURL
	} else if c.State == "VISIBLE" {
		r.ReviewURL = ""
	}
	r.Continuation = c
	return nil
}

func (r *CSVRevision) refusalContinuation(p CSVPin, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	c, ok := orchestration.ReadCSVContinuation(body)
	if !ok {
		return ErrProfile
	}
	if c == nil {
		return nil
	}
	if !c.For(p.SourceID, p.PracticeRef, p.ProfileHash) || c.Version != r.OwnerVersion || c.Revision != r.Revision-1 {
		return ErrConflict
	}
	r.Continuation = c
	return nil
}

// A lost refusal has the same meaning and safeguards as the original 422.
func (r *CSVRevision) quarantine(b *CSVBinding, code string, body []byte) error {
	if err := r.refusalContinuation(b.Pin, body); err != nil {
		return err
	}
	r.refuse(CSVAllRowsQuarantined)
	if r.waitingRows() {
		code = CSVAllRowsQuarantined
	}
	r.keyReturned(code, body, nil, b)
	var reply struct{ ReviewURL string }
	r.ReviewURL = ""
	if ValidEvidenceJSON(body) && json.Unmarshal(body, &reply) == nil {
		if !b.Pin.public() {
			r.Outcome = csvOutcome(body).withHeader(nil)
		}
		r.rememberReasons(b.Pin.PracticeRef, reply.ReviewURL)
	}
	return nil
}

func (r CSVRevision) reconcileQuery(s BatchStart) csvObject {
	return csvObject{"batchId": s.ID, "analysisId": s.CSV.ModelID, "operation": "PROPOSE", "commandKey": r.CommandKey, "requestHash": r.RequestHash, "practiceRef": s.CSV.Pin.PracticeRef}
}
