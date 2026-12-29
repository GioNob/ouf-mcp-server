package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// practiceOwner is the owner of one practice, separate from the MCP store.
type practiceOwner struct {
	run      *linkedRun
	propose  []func() orchestration.GatewayResponse // answers before the normal one
	receipt  func() orchestration.GatewayResponse
	state    string
	next     csvObject
	revision int64
	version  int64
	basis    string
	keys     []string
	reads    int
}

func newPracticeOwner(t *testing.T) *practiceOwner {
	t.Helper()
	return practiceWithRows(t, 2)
}

func practiceWithRows(t *testing.T, rows int64) *practiceOwner {
	r := linkedProfile(t, func(observed csvObject, items []TableReviewItem) {
		observed["rowCount"] = json.Number(strconv.FormatInt(rows, 10))
		observed["columns"].(csvObject)[items[0].Name].(csvObject)["distinctCount"] = observed["rowCount"]
	}, linkedWorlds()["luogo"], true, "codice")
	o := &practiceOwner{run: r, state: "PINNED", version: r.store.draft.Start.CSV.PracticeVersion, next: practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}
	if j := r.assess(t, r.cmd); j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	pin := r.store.draft.Start.CSV.Pin
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	original := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case req.RowOperation == orchestration.RowPropose:
			o.keys = append(o.keys, req.IdempotencyKey)
			if len(o.propose) > 0 {
				answer := o.propose[0]
				o.propose = o.propose[1:]
				return answer(), nil
			}
			o.accept(req)
			return liveResponse(csvObject{"practiceRef": pin.PracticeRef, "state": "VERIFYING", "version": o.version, "next": o.next}), nil
		case req.RowOperation == orchestration.RowReconcile:
			o.reads++
			if o.receipt != nil {
				return o.receipt(), nil
			}
			hash := previewObject(req.Arguments)["requestHash"]
			if o.revision == 0 {
				return liveResponse(csvObject{"status": "UNKNOWN", "requestHash": hash}), nil
			}
			return liveResponse(csvObject{"status": "SUCCEEDED", "requestHash": hash, "practiceRef": pin.PracticeRef, "version": o.version, "state": "VERIFYING"}), nil
		case req.CapabilityID == csvRead && req.RowOperation == 0:
			reply := csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": o.version, "lockVersion": o.version, "revision": o.revision, "state": o.state, "next": o.next}
			if o.basis != "" {
				reply["basisHash"] = o.basis
			}
			return liveResponse(reply), nil
		}
		return original(req)
	}
	return o
}

func (o *practiceOwner) accept(orchestration.GatewayRequest) {
	o.state, o.revision, o.version, o.basis = "VERIFYING", o.run.store.rev.Revision, o.version+1, o.run.store.rev.BasisHash
}

func (o *practiceOwner) refuse(status int, code string) func() orchestration.GatewayResponse {
	return func() orchestration.GatewayResponse { return semanticProblem(status, code) }
}

// step reads once, as the chat does after the due time.
func (o *practiceOwner) step(t *testing.T) (CSVRevision, error) {
	t.Helper()
	if r := o.run.store.rev; r != nil {
		r.Due, r.ResendAt = time.Time{}, time.Time{}
	}
	return o.run.step(nil)
}

func (o *practiceOwner) until(t *testing.T, done func(CSVRevision) bool) CSVRevision {
	t.Helper()
	for range 40 {
		r, err := o.step(t)
		if err != nil {
			t.Fatal(err, r.State, r.Reasons)
		}
		if done(r) {
			return r
		}
	}
	t.Fatal("no progress", o.run.store.rev.State, o.run.store.rev.Reasons)
	return CSVRevision{}
}

func state(want string) func(CSVRevision) bool {
	return func(r CSVRevision) bool { return r.State == want }
}

// RowModelApi:446-447. The permission stop survives another read. After
// a verified policy change the owner receipt must precede any resend.
func TestRowDeniedStopsUntilRightsChange(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(403, "ROW_DENIED"))
	for range 40 {
		_, err := o.step(t)
		if len(o.keys) > 0 {
			if err != nil && !errors.Is(err, orchestration.ErrUnauthorized) {
				t.Fatal(err)
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	h := o.run.store.rev
	if h == nil {
		t.Fatal("proposal not saved")
	}
	if h.State != "HELD" || !slices.Equal(h.Reasons, []string{"ROW_DENIED"}) || h.RecoveryKey() != "" || h.Waiting() {
		t.Fatal("missing authorization stop", h.State, h.Reasons)
	}
	o.step(t)
	if len(o.keys) != 1 || o.reads != 0 {
		t.Fatal("retried without new rights")
	}
	next, ok := h.ReopenRights()
	if !ok || next.CommandKey != h.CommandKey || next.RequestHash != h.RequestHash || next.Attempts != h.Attempts {
		t.Fatal("lost original intent")
	}
	o.run.store.rev = &next
	o.step(t)
	if o.reads != 1 || len(o.keys) != 1 {
		t.Fatal("did not reconcile first", o.reads, o.keys)
	}
	o.until(t, state("VERIFYING"))
	if len(o.keys) != 2 || o.keys[0] != o.keys[1] {
		t.Fatal("changed key")
	}
}

func TestRowDeniedDuringReconciliation(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(409, ""))
	o.until(t, func(r CSVRevision) bool { return r.ServiceWait })
	o.receipt = o.refuse(403, "ROW_DENIED")
	if _, err := o.step(t); !errors.Is(err, orchestration.ErrUnauthorized) {
		t.Fatal(err)
	}
	reads := o.reads
	o.receipt = nil
	o.step(t)
	h := o.run.store.rev
	if h.State != "HELD" || h.StoppedAt != CSVUncertain || o.reads != reads || len(o.keys) != 1 {
		t.Fatal("unattested resume", h.State, h.Reasons, o.reads)
	}
}

func TestQuarantineReasonsCheckpoint(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	for _, link := range []string{"https://other.invalid/page", "https://user@review.invalid/page", "http://review.invalid/page"} {
		r := CSVRevision{ReviewURL: "https://review.invalid/challenge"}
		r.rememberReasons(uuid.NewString(), link)
		if r.ReasonsURL != "" || r.ReviewURL != "" {
			t.Fatal("untrusted reasons page")
		}
	}
}

func TestAllRowsQuarantinedReconciliation(t *testing.T) {
	r := CSVRevision{State: CSVUncertain, RequestHash: Digest("request")}
	body := []byte(`{"status":"REJECTED","requestHash":"` + r.RequestHash + `","code":"CSV_ALL_ROWS_QUARANTINED"}`)
	if err := r.reconcile(BatchStart{}, body); err != nil || r.State != CSVRefused || len(r.Reasons) != 1 || r.Reasons[0] != CSVAllRowsQuarantined {
		t.Fatal(err, r.Reasons)
	}
}

func TestAllRowsQuarantinedStopsProposal(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	o := newPracticeOwner(t)
	link := "https://review.invalid/trusted-human/onboarding/?practice=" + o.run.store.draft.Start.CSV.Pin.PracticeRef
	o.propose = append(o.propose, func() orchestration.GatewayResponse {
		response := semanticProblem(422, CSVAllRowsQuarantined)
		response.Body = []byte(`{"code":"CSV_ALL_ROWS_QUARANTINED","reviewUrl":"` + link + `","message":"CANARY"}`)
		return response
	})
	r := o.until(t, state(CSVRefused))
	if len(o.keys) != 1 || len(r.Reasons) != 1 || r.Reasons[0] != "CSV_ALL_ROWS_QUARANTINED" || r.ReviewURL != link || CSVCorrectable(CSVAllRowsQuarantined) {
		t.Fatal(r.Reasons, len(o.keys))
	}
	if !errors.Is(r.Admit(uuid.NewString(), r.Intent), ErrConflict) {
		t.Fatal("new proposal admitted")
	}
	raw, err := json.Marshal(r)
	if err != nil || strings.Contains(string(raw), "CANARY") || !strings.Contains(string(raw), link) {
		t.Fatal("missing or unsafe refusal checkpoint", err)
	}
	if again, err := o.step(t); err != nil || again.State != CSVRefused || len(o.keys) != 1 {
		t.Fatal(err, again.State, len(o.keys))
	}
}

// The first proposal is refused, then the service recovers. Nobody acts.
func TestUnexplainedRefusalWaitsAndGoesOn(t *testing.T) {
	for name, answer := range map[string]struct {
		status int
		code   string
	}{"400 without body": {400, ""}, "409": {409, "ROW_STALE_VERSION"}, "409 without body": {409, ""}, "422 unknown": {422, "SOMETHING_NEW"}, "503": {503, ""}} {
		t.Run(name, func(t *testing.T) {
			o := newPracticeOwner(t)
			// The last one that is tried again without asking.
			for range maxUnexplained - 1 {
				o.propose = append(o.propose, o.refuse(answer.status, answer.code))
			}
			var last time.Duration
			waited := 0
			verified := o.until(t, func(r CSVRevision) bool {
				if r.State == "HELD" || r.State == CSVRefused {
					t.Fatal("closed", r.State, r.Reasons)
				}
				if len(o.keys) > 0 && !r.Due.IsZero() && r.ConsecutiveFailures > 0 && r.State != "VERIFYING" {
					waited++
					if answer.status != 503 && !r.Waiting() {
						t.Fatal("the wait is not readable", r.State)
					}
					if wait := time.Until(maxTime(r.Due, r.ResendAt)); waited < 5 && wait <= last {
						t.Fatal("the wait does not grow", last, wait)
					} else {
						last = wait
					}
				}
				return r.State == "VERIFYING"
			})
			if len(o.keys) != maxUnexplained || waited < maxUnexplained-1 || verified.Revision != 1 || verified.Waiting() {
				t.Fatal(len(o.keys), waited, verified.Revision)
			}
			for _, key := range o.keys {
				if key != o.keys[0] {
					t.Fatal("another command was sent", o.keys)
				}
			}
			if o.run.store.rev.Reading == nil {
				t.Fatal("choices lost")
			}
		})
	}
}

// The service keeps refusing without a reason. That is not a wait: the work
// goes back to the person, and only the person sends the proposal again.
func TestUnexplainedRefusalReturnsToThePerson(t *testing.T) {
	for _, answer := range []struct {
		status int
		code   string
	}{{400, ""}, {413, ""}, {422, ""}, {422, "SOMETHING_NEW"}, {409, ""}} {
		o := newKeyOwner(t)
		for range 2 * maxUnexplained {
			o.propose = append(o.propose, o.refuse(answer.status, answer.code))
		}
		var log bytes.Buffer
		before := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
		closed := func(r CSVRevision) bool { return r.State == CSVRefused }
		r := o.until(t, closed)
		slog.SetDefault(before)
		if len(o.keys) != maxUnexplained || !slices.Equal(r.Reasons, []string{CSVUnexplained}) || r.Waiting() || !r.Due.IsZero() || !CSVEditable(r.State) || r.Reading == nil || r.KeyOffer == nil {
			t.Fatal(answer, len(o.keys), r.Reasons, r.Waiting(), r.KeyOffer)
		}
		if n := strings.Count(log.String(), "level=ERROR msg="+CSVUnexplained); n != 1 {
			t.Fatal("alerts", n)
		}
		for range 5 {
			o.restart(t)
			if r, err := o.step(t); err != nil || !closed(r) || r.KeyOffer == nil || len(o.keys) != maxUnexplained {
				t.Fatal(err, r.State, len(o.keys))
			}
		}
		// The person asks for it, and it is refused again: the same question.
		o.answer(t, o.confirmation())
		r = o.until(t, func(r CSVRevision) bool { return closed(r) && len(o.keys) > maxUnexplained })
		if len(o.keys) != 2*maxUnexplained || o.keys[0] == o.keys[maxUnexplained] || r.Reasons[0] != CSVUnexplained {
			t.Fatal(len(o.keys), r.Reasons)
		}
		o.answer(t, o.confirmation())
		o.until(t, state("VERIFYING"))
	}
	// A service that is down stays a wait, however long.
	o := newPracticeOwner(t)
	for range 3 * maxUnexplained {
		o.propose = append(o.propose, o.refuse(503, ""))
	}
	if r := o.until(t, state("VERIFYING")); r.Unexplained != 0 || len(o.keys) != 3*maxUnexplained+1 {
		t.Fatal(r.Unexplained, len(o.keys))
	}
}

func TestExplainedRefusalReturnsToTheProposal(t *testing.T) {
	for _, code := range []string{"KEY_INCOMPLETE", "NODE_KEY", "SEM_TERM_NOT_IN_RELEASE"} {
		o := newPracticeOwner(t)
		o.propose = append(o.propose, o.refuse(422, code))
		r := o.until(t, state(CSVRefused))
		if len(r.Reasons) != 1 || r.Reasons[0] != code || !CSVEditable(r.State) || r.Reading == nil || len(o.keys) != 1 {
			t.Fatal(code, r.Reasons, len(o.keys))
		}
	}
	// The check can also refuse after the owner has recorded the proposal.
	o := newPracticeOwner(t)
	o.until(t, state("VERIFYING"))
	o.state, o.version, o.next = "STALE", o.version+1, csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "reasonCode": "KEY_INCOMPLETE", "userMessage": "Correggi."}
	r := o.until(t, state("STALE"))
	if len(r.Reasons) != 1 || r.Reasons[0] != "KEY_INCOMPLETE" || r.Reading == nil {
		t.Fatal("reason lost", r.Reasons)
	}
}

// The first dispatch was lost, the second is refused. The receipt decides, then
// the reason reaches the person or the wait goes on.
func TestRefusalAfterALostDispatch(t *testing.T) {
	for _, code := range []string{"", "KEY_INCOMPLETE"} {
		for _, status := range []int{400, 422} {
			o := newPracticeOwner(t)
			o.propose = append(o.propose, o.refuse(503, ""), o.refuse(status, code))
			if code != "" {
				o.propose = append(o.propose, o.refuse(status, code))
			}
			r := o.until(t, func(r CSVRevision) bool {
				if r.State == "HELD" {
					t.Fatal("closed", status, code, r.Reasons)
				}
				return r.State == CSVRefused || r.State == "VERIFYING"
			})
			if want := map[bool]string{true: "VERIFYING", false: CSVRefused}[code == ""]; r.State != want || code != "" && r.Reasons[0] != code || o.reads == 0 {
				t.Fatal(status, code, r.State, r.Reasons, o.reads)
			}
		}
	}
}

// The permission is withdrawn: the practice closes and nothing sends it again.
func TestDeniedProposalStaysClosed(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(403, "EXPLICIT_DENY"))
	for range 40 {
		if r, err := o.step(t); err != nil || r.State == "HELD" {
			break
		}
	}
	for range 3 {
		if r, _ := o.step(t); r.State != "HELD" {
			t.Fatal("reopened", r.State)
		}
	}
	if o.run.store.rev.State != "HELD" || len(o.keys) != 1 {
		t.Fatal(o.run.store.rev.State, len(o.keys))
	}
	// While settling, a denied read neither sends nor closes.
	o = newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(409, ""))
	o.until(t, func(r CSVRevision) bool { return r.ServiceWait })
	o.receipt = o.refuse(403, "EXPLICIT_DENY")
	if _, err := o.step(t); err == nil || o.run.store.rev.State != CSVUncertain || len(o.keys) != 1 {
		t.Fatal(err, o.run.store.rev.State)
	}
	o.receipt = nil
	o.until(t, state("VERIFYING"))
}

// The answer was lost or refused, but the owner has the proposal.
func TestRefusedDispatchFindsItsReceipt(t *testing.T) {
	for _, viaPractice := range []bool{false, true} {
		o := newPracticeOwner(t)
		o.propose = append(o.propose, func() orchestration.GatewayResponse {
			o.accept(orchestration.GatewayRequest{})
			return semanticProblem(409, "")
		})
		if viaPractice {
			o.receipt = o.refuse(409, "ROW_STALE_VERSION")
		}
		o.until(t, state("VERIFYING"))
		if len(o.keys) != 1 {
			t.Fatal("sent twice", len(o.keys))
		}
	}
}

func TestSupersededProposalStaysClosed(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(409, ""))
	o.until(t, func(r CSVRevision) bool { return r.ServiceWait })
	// Another command advanced the practice in the meantime.
	o.revision, o.version, o.basis, o.state = 1, o.version+1, "sha256:"+Digest("other"), "IN_REVIEW"
	o.receipt = o.refuse(409, "ROW_STALE_VERSION")
	if _, err := o.step(t); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	for range 3 {
		r, err := o.step(t)
		if err != nil || r.State != "HELD" || r.Reasons[0] != ErrConflict.Error() {
			t.Fatal(err, r.State, r.Reasons)
		}
	}
	if len(o.keys) != 1 {
		t.Fatal("sent after another proposal")
	}
}

// Two processes read the same checkpoint: the second save is refused, and the
// owner sees one key.
func TestSettlementIsFenced(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(409, ""))
	o.until(t, func(r CSVRevision) bool { return r.ServiceWait })
	stale := *o.run.store.rev
	o.until(t, state("VERIFYING"))
	next := stale
	next.State, next.Delivery, next.Serial, next.Attempts = CSVPrepared, DeliveryPrepared, stale.Serial+1, stale.Attempts+1
	if err := o.run.store.SaveCSV(t.Context(), Scope{}, "", o.run.store.draft, &stale, next); !errors.Is(err, ErrConflict) {
		t.Fatal("late process overwrote the receipt", err)
	}
	if o.keys[0] != o.keys[len(o.keys)-1] {
		t.Fatal("another key")
	}
}

// A practice that the previous version closed goes on by itself, once.
func TestPracticeClosedByThePreviousVersionReopens(t *testing.T) {
	held := func(t *testing.T, reason string, arrived bool) *practiceOwner {
		o := newPracticeOwner(t)
		o.propose = append(o.propose, func() orchestration.GatewayResponse {
			if arrived {
				o.accept(orchestration.GatewayRequest{})
			}
			return semanticProblem(409, "")
		})
		r := o.until(t, func(r CSVRevision) bool { return r.ServiceWait })
		r.ServiceWait, r.ConsecutiveFailures = false, 0
		r.stop(reason)
		o.run.store.rev = &r
		return o
	}
	for _, reason := range []string{ErrConflict.Error(), "ANALYSIS_OPERATION_HELD", orchestration.AttemptBudgetCode} {
		for _, arrived := range []bool{false, true} {
			o := held(t, reason, arrived)
			o.until(t, state("VERIFYING"))
			if want := map[bool]int{false: 2, true: 1}[arrived]; len(o.keys) != want || o.keys[0] != o.keys[len(o.keys)-1] {
				t.Error(reason, arrived, "dispatches", len(o.keys))
			}
		}
	}
	for _, reason := range []string{ErrScope.Error(), "MANDATE_EXPIRED"} {
		o := held(t, reason, false)
		if r, err := o.step(t); err != nil || r.State != "HELD" || len(o.keys) != 1 {
			t.Error(reason, "reopened", r.State, err)
		}
	}
	o := held(t, ErrConflict.Error(), false)
	o.run.store.rev.ServiceWait = true
	if r, _ := o.step(t); r.State != "HELD" {
		t.Error("opened again a second time")
	}
}

// The owner itself waits for a service: only the mandate ends that wait.
func TestOwnerServiceWaitIsReadable(t *testing.T) {
	o := newPracticeOwner(t)
	o.until(t, state("VERIFYING"))
	o.next = csvObject{"contract": "ouf.next-step.v1", "action": "POLL", "reasonCode": "CSV_SERVICE_WAIT", "userMessage": "In attesa."}
	s := o.run.store.draft.Start
	r := *o.run.store.rev
	r.observeWait(wire255(o.next))
	if !r.Waiting() || !r.ServiceWait || !r.Deadline(s).Equal(time.UnixMilli(s.Mandate.BoundView().ExpiresAtMs)) {
		t.Fatal(r.Waiting(), r.Deadline(s))
	}
	r.observeWait(wire255(practiceDone("ROW_MODEL_RECORDED", "Fatto.")))
	if r.Waiting() || !r.ServiceWait {
		t.Fatal("the wait outlived its cause")
	}
}

// The commit of the MCP ledger is uncertain after the owner has answered: the
// slot stays the same and the owner sees one proposal.
func TestUncertainCommitKeepsTheDispatch(t *testing.T) {
	for _, fault := range []error{lostCommit{}, sqlFault("40001"), sqlFault("57P01"), errors.New("unnamed defect")} {
		o := newPracticeOwner(t)
		bridge := o.run.c.Service.Admission.(*tableAdoptionBridge)
		ledger := &faultyLedger{tableAdoptionBridge: bridge}
		o.run.c.Service.Admission = ledger
		o.propose = append(o.propose, func() orchestration.GatewayResponse {
			ledger.reconcile = fault
			o.accept(orchestration.GatewayRequest{})
			return liveResponse(csvObject{"practiceRef": o.run.store.draft.Start.CSV.Pin.PracticeRef, "state": "VERIFYING", "version": o.version, "next": o.next})
		})
		held := o.until(t, func(CSVRevision) bool { return ledger.reconcile != nil })
		if held.State != CSVUncertain || !held.DispatchOpen || held.Dispatches != 1 {
			t.Fatal(fault, held.State, held.DispatchOpen, held.Reasons)
		}
		ledger.reconcile = nil
		send := bridge.execute
		bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if req.RowOperation == orchestration.RowPin {
				return semanticProblem(403, "ROW_DENIED"), nil
			}
			return send(req)
		}
		if _, e := o.step(t); !errors.Is(e, orchestration.ErrUnauthorized) || o.run.store.rev.State != "HELD" {
			t.Fatal("missing pin denial", e)
		}
		bridge.execute = send
		next, ok := o.run.store.rev.ReopenRights()
		if !ok || !next.DispatchOpen || next.Dispatches != held.Dispatches || next.RequestHash != held.RequestHash || next.CommandKey != held.CommandKey {
			t.Fatal("open admission lost on policy change")
		}
		o.run.store.rev = &next
		// The lease of the attempt ends without an outcome.
		for id := range attemptIDs(o.run) {
			if a := bridge.Attempt(id); a.AttemptState == "RUNNING" {
				a.AttemptState = "UNKNOWN"
			}
		}
		o.receipt = func() orchestration.GatewayResponse {
			reply := semanticProblem(503, "ROW_UNAVAILABLE")
			reply.RetryAfter = "3600"
			return reply
		}
		before := time.Now()
		waiting, e := o.step(t)
		if e != nil || o.reads != 1 || waiting.Due.Before(before.Add(time.Hour)) {
			t.Fatal("lost receipt wait", e, o.reads, waiting.State, waiting.Due)
		}
		o.receipt = nil
		o.until(t, state("VERIFYING"))
		if len(o.keys) != 1 || o.reads < 2 {
			t.Fatal(fault, "sent twice", o.keys)
		}
	}
}

func attemptIDs(r *linkedRun) map[uuid.UUID]bool {
	ids := map[uuid.UUID]bool{}
	for _, call := range r.c.Service.Gateway.(*tableAdoptionBridge).calls {
		ids[uuid.MustParse(call.AttemptID)] = true
	}
	return ids
}

func TestPracticeGatewayTimeouts(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(409, ""))
	o.until(t, state("VERIFYING"))
	b := o.run.c.Service.Gateway.(*tableAdoptionBridge)
	seen := map[time.Duration]bool{}
	for n, r := range b.calls {
		want := 40 * time.Second
		switch {
		case r.CapabilityID == "ouf.semantic.discovery.assess" && len(r.TableContext) > 0:
			want = 55 * time.Second
		case r.RowOperation == 0 && r.CapabilityID != csvRead:
			continue
		}
		seen[want] = true
		if b.timeouts[n] != want {
			t.Errorf("%s op %d got %v want %v", r.CapabilityID, r.RowOperation, b.timeouts[n], want)
		}
	}
	if len(seen) != 2 {
		t.Fatal(seen)
	}
}

func TestOpenDispatchBeforeAdmission(t *testing.T) {
	o := newPracticeOwner(t)
	// Model the commit before Reserve. No claim has been made for this key.
	w := &proposalWindow{tableAdoptionBridge: o.run.c.Service.Admission.(*tableAdoptionBridge), capability: csvReview}
	o.run.c.Service.Admission = w
	r := o.until(t, state(CSVPrepared))
	r.State, r.Delivery, r.DispatchOpen, r.Dispatches = CSVUncertain, DeliveryUncertain, true, 1
	r.stop("ROW_DENIED")
	next, ok := r.ReopenRights()
	if !ok {
		t.Fatal("not reopened")
	}
	o.run.store.rev = &next
	w.capability = ""
	o.receipt = o.refuse(403, "ROW_DENIED")
	if _, err := o.step(t); !errors.Is(err, orchestration.ErrUnauthorized) || o.reads != 1 || len(o.keys) != 0 {
		t.Fatal(err, o.reads, o.keys)
	}
	o.receipt = nil
	next, ok = o.run.store.rev.ReopenRights()
	if !ok {
		t.Fatal("second denial")
	}
	o.run.store.rev = &next
	got := o.until(t, state("VERIFYING"))
	if o.reads != 2 || len(o.keys) != 1 || o.keys[0] != r.CommandKey || got.Dispatches != 1 || got.DispatchOpen {
		t.Fatal("wrong admission", o.keys, o.reads, got.Dispatches)
	}
}
