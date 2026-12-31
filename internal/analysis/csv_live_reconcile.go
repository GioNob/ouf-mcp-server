package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func (d *liveDelivery) query(s BatchStart) csvObject {
	return CSVRevision{CommandKey: d.CommandKey, RequestHash: d.RequestHash}.reconcileQuery(s)
}

// Only a scoped discovery UNKNOWN may rearm the original delivery.
func (d *liveDelivery) accept(raw []byte, lookup bool) bool {
	if !ValidEvidenceJSON(raw) {
		return false
	}
	var r struct {
		Contract, State, CommandKey, OperationID, OfferID, RequestHash string
		Sequence, DiscoveryVersion, PracticeVersion, Revision          int64
	}
	if json.Unmarshal(raw, &r) != nil || r.Contract != discoveryContract || r.CommandKey != d.CommandKey {
		return false
	}
	if lookup && r.State == "UNKNOWN" && r.RequestHash == d.RequestHash {
		if _, ok := closedFields(raw, "contract", "state", "commandKey", "requestHash"); !ok {
			return false
		}
		d.Phase = "PREPARED"
		return true
	}
	keys := []string{"contract", "state", "commandKey", "operationId", "sequence", "discoveryVersion", "practiceVersion", "revision"}
	if d.State == "CANDIDATE_AVAILABLE" {
		if !liveID(r.OfferID) {
			return false
		}
		keys = append(keys, "offerId")
	}
	if _, ok := closedFields(raw, keys...); !ok || r.State != "RECORDED" || r.DiscoveryVersion < 1 {
		return false
	}
	var sent struct {
		ExpectedVersion int64
		DiscoveryUpdate struct {
			OperationID        string
			Sequence, Revision int64
		}
	}
	body, _ := json.Marshal(d.Arguments)
	if json.Unmarshal(body, &sent) != nil || r.PracticeVersion != sent.ExpectedVersion || r.OperationID != sent.DiscoveryUpdate.OperationID || r.Sequence != sent.DiscoveryUpdate.Sequence || r.Revision != sent.DiscoveryUpdate.Revision {
		return false
	}
	d.Receipt, d.Phase, d.Failures, d.Due = raw, "RECORDED", 0, time.Time{}
	return true
}

func (l *liveCatalogSearch) stopDelivery(reason string) {
	l.finish(reason)
	if v := l.V2; v != nil && v.pending() {
		v.Delivery.Phase = v.State
	}
}

// PREPARED -> RECONCILE_REQUIRED is persisted before I/O, including the
// very first send. The next worker can only read the owner after a crash.
func (l *liveCatalogSearch) deliver(ctx context.Context, c Coordinator, i orchestration.Identity, sum string, s BatchStart, lookup, truncated bool, replacement *liveCard) {
	v := l.V2
	d := v.Delivery
	args := l.deliveryArgs(s, d.CommandKey, v.Sequence)
	h, err := mutationHash("PROPOSE", args)
	saved, e := mutationHash("PROPOSE", d.Arguments)
	if args == nil || err != nil || e != nil || h != d.RequestHash || saved != h || d.State != v.State {
		l.stopDelivery("IDEMPOTENCY_KEY_REUSE")
		return
	}
	var r orchestration.Result
	if lookup {
		r, err = c.csvCall(ctx, i, sum, s.Epoch, csvRead, orchestration.RowReconcile, d.query(s), s.CSV.Pin)
	} else {
		r, err = c.csvRequest(ctx, i, sum, s.Epoch, csvReview, orchestration.RowPropose, args, d.Dispatches, false, false, s.CSV.Pin)
	}
	if err == nil && r.Problem == nil && !r.Replay && r.Observation.Status == 200 {
		if lookup && replacement != nil {
			// The canonical hash above binds command key, batch, analysis and practice.
			// Ordinary UNKNOWN covers both journals. Retire without rearming.
			reply, receiptErr := ownerReceipt(r.Body, d.RequestHash)
			cont := reply.continuation
			pin := s.CSV.Pin
			if errors.Is(receiptErr, ErrUnavailable) && reply.Status == "UNKNOWN" &&
				cont.For(pin.SourceID, pin.PracticeRef, pin.ProfileHash) && !cont.Terminal &&
				cont.State == "UNKNOWN" && cont.Next.Reason == "CSV_COMMAND_UNKNOWN" && cont.Next.Action == "BLOCKED" {
				fields := previewObject(r.Body)
				for key, want := range d.query(s) {
					if got, present := fields[key]; present && got != want {
						l.stopDelivery(InvalidOwner)
						return
					}
				}
				d.Phase = "RETIRED"
				l.reclassify(*replacement, "DISCOVERY_CARD_STALE", truncated)
				return
			}
		}
		if d.accept(r.Body, lookup) {
			return
		}
		if lookup {
			// A successful read with a foreign or malformed receipt is a contract error.
			l.stopDelivery(InvalidOwner)
			return
		}
	}
	code, status := r.Observation.Code, r.Observation.Status
	if r.Problem != nil {
		code, status = r.Problem.Code, r.Problem.Status
	}
	if status == 409 && !lookup && code == "DISCOVERY_RELEASE_CHANGED" && (d.State == "CANDIDATE_AVAILABLE" || d.State == "NO_MATCH") {
		d.Phase = "REJECTED"
		l.reclassify(v.Card, code, truncated)
		return
	}
	if status == 409 {
		switch code {
		case "DISCOVERY_CARD_STALE", "MEANING_METADATA_STALE", "DISCOVERY_SELECTION_CONFLICT":
			l.stopDelivery("DISCOVERY_CARD_STALE")
			return
		case "ASSESS_RECEIPT_EXPIRED":
			if !lookup && l.Checked > 0 && (l.Proposal != nil || d.State == "NO_MATCH") {
				// The conflict identifies the search, not individual negative receipts.
				// Recheck the complete negative set with fresh admission slots.
				if d.State == "NO_MATCH" {
					l.Checked = 0
				} else {
					l.Checked--
				}
				v.Renewals++
				l.Stage, l.Proposal, l.AssessmentSlot = TableAssess, nil, v.Renewals+1
				v.Delivery, v.State = nil, "SEARCHING"
				return
			}
		}
	}
	op := orchestration.Propose
	if lookup {
		op = orchestration.ReadOwner
	}
	decision := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: op, Result: r, Err: passing(r, err)})
	transient := orchestration.ExchangeTransient(status, err)
	renewing := r.Observation.Reason == orchestration.CredentialWait
	refused := status >= 400 && status < 500 || decision.Action() == orchestration.Stop && !decision.Uncertain()
	if errors.Is(err, ErrKeyReuse) || !renewing && (errors.Is(err, ErrScope) || errors.Is(err, orchestration.ErrUnauthorized) || refused && !transient) {
		l.stopDelivery("DISCOVERY_OFFER_INVALID")
		return
	}
	// No POST after a timeout, invalid receipt, local replay or lost response.
	// A definitive temporary refusal before execution retains the original key.
	if !lookup && decision.Action() == orchestration.Wait && !decision.Uncertain() && status != 200 && !r.Replay && (status < 500 || r.AttemptID == uuid.Nil) {
		d.Phase = "PREPARED"
	}
	d.Failures++
	d.Due = maxTime(maxTime(r.Observation.Due, decision.Due()), time.Now().Add(batchBackoff(d.Failures)))
}

// The owner can save another column during an assessment. Rebind only an
// unsent result on the same challenge, after checking the exact generation.
func (l *liveCatalogSearch) revalidate(ctx context.Context, c Coordinator, i orchestration.Identity, sum string, s BatchStart, n int, card liveCard) {
	start := l.metadataStart(s)
	query, ok := meaningReadVersion(start, n, true)
	if !ok {
		l.stopDelivery("MEANING_METADATA_STALE")
		return
	}
	r, err := c.csvCall(ctx, i, sum, s.Epoch, csvRead, orchestration.RowRead, query, s.CSV.Pin)
	v := l.V2
	if err != nil {
		state := v.State
		l.refusal(r, err, time.Now())
		if v.State != "RETRY_WAIT" {
			l.stopDelivery("MEANING_METADATA_STALE")
			return
		}
		v.State = state
		return
	}
	m, state, _, delay := readMeaningV2(r.Body, start, n)
	if state == liveWaiting {
		l.Due = time.Now().Add(delay)
		if v.pending() {
			v.Delivery.Due = l.Due
		}
		return
	}
	if m == nil || m.Evidence != v.Evidence || Digest(m.request(IdentityScope(i), s.CSV.Pin)) != v.SearchHash {
		l.stopDelivery("MEANING_METADATA_STALE")
		return
	}
	l.Failures = 0
	v.Card = card
	if v.pending() {
		v.Delivery = nil
		if !l.prepareDelivery(s, "") {
			l.stopDelivery("MEANING_METADATA_STALE")
		}
	}
}
