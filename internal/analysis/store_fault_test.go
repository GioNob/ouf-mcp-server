package analysis

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type sqlFault string

func (e sqlFault) Error() string    { return "private value in " + string(e) }
func (e sqlFault) SQLState() string { return string(e) }

type lostCommit struct{}

func (lostCommit) Error() string     { return "connection lost" }
func (lostCommit) SafeToRetry() bool { return false }

// faultyLedger is the admission store of MCP while its database is in trouble.
type faultyLedger struct {
	*tableAdoptionBridge
	reserve, reconcile error
}

func (l *faultyLedger) Reserve(ctx context.Context, r orchestration.AdmissionRequest) (orchestration.AdmissionDecision, error) {
	if l.reserve != nil {
		return orchestration.AdmissionDecision{}, fmt.Errorf("reserve: %w", l.reserve)
	}
	return l.tableAdoptionBridge.Reserve(ctx, r)
}

func (l *faultyLedger) Reconcile(ctx context.Context, id uuid.UUID, c orchestration.Cost, o orchestration.AttemptOutcome) error {
	if l.reconcile != nil {
		return fmt.Errorf("commit: %w", l.reconcile)
	}
	return l.tableAdoptionBridge.Reconcile(ctx, id, c, o)
}

var storeFaults = map[string]error{
	"conflict": sqlFault("40001"), "deadlock": sqlFault("40P01"), "full": sqlFault("53300"), "stopping": sqlFault("57P01"), "starting": sqlFault("57P03"), "locked": sqlFault("55P03"),
	"absent": &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, "lost commit": lostCommit{}, "defect": errors.New("unnamed defect")}

// The search of the meanings survives every fault of the MCP database. It
// used to stop for good with ANALYSIS_OPERATION_HELD.
func TestStoreFaultNeverStopsTheSearch(t *testing.T) {
	for name, fault := range storeFaults {
		t.Run(name, func(t *testing.T) {
			now := time.Now().UTC()
			p := &CSVPipeline{Retry: CSVMeaningRetry{Started: now, Deadline: now.Add(time.Hour)}}
			var last time.Duration
			for n := range 6 {
				if !p.columnFailures(now, []error{fmt.Errorf("reserve: %w", fault)}) || p.Retry.Stop != "" {
					t.Fatal(n, p.Retry)
				}
				if wait := p.Retry.Due.Sub(now); wait < 5*time.Second || n < 4 && wait <= last || wait > 18*time.Minute {
					t.Fatal("the wait does not grow", n, last, wait)
				} else {
					last = wait
				}
				now = p.Retry.Due
			}
			p = restartPipeline(t, p)
			if p.columnFailures(now, []error{nil}) || p.Retry.Stop != "" {
				t.Fatal("the search did not start again", p.Retry)
			}
		})
	}
	p := &CSVPipeline{}
	if p.columnFailures(time.Now(), []error{ErrScope}); p.Retry.Stop != ErrScope.Error() {
		t.Fatal("a refusal must still stop", p.Retry)
	}
}

func TestStoreFaultWaitOutlivesTheDailyBudget(t *testing.T) {
	now := time.Now().UTC()
	m := BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	m.Binding = testCSVActiveBinding(m, "analysis", now.Add(71*time.Hour))
	start := BatchStart{Mandate: m}
	r := CSVMeaningRetry{Started: now, Deadline: now.Add(24 * time.Hour)}
	for at := now; at.Before(now.Add(48 * time.Hour)); at = maxTime(r.Due, at.Add(time.Hour)) {
		r.reopen(at, start)
		r.pause(mandateDecision(sqlFault("57P03")))
		if r.Stop != "" {
			t.Fatal(at.Sub(now), r)
		}
	}
	for _, stop := range []string{unnamedCode, orchestration.AttemptBudgetCode, "CSV_CLASS_NOT_OFFERED"} {
		r = CSVMeaningRetry{Stop: stop, Attempts: 9, Deadline: now.Add(-time.Hour)}
		if r.reopen(now, start); (r.Stop == "") != (stop == unnamedCode) {
			t.Error(stop, r)
		}
	}
}

func TestUnnamedFaultIsLoggedWithoutValues(t *testing.T) {
	var out bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	defer slog.SetDefault(old)
	if d := mandateDecision(errors.New("private row contents")); d.Action() != orchestration.Wait || !strings.Contains(out.String(), "ANALYSIS_OPERATION_HELD") || strings.Contains(out.String(), "private") {
		t.Fatal(d.Action(), out.String())
	}
	out.Reset()
	if code := SafeError(fmt.Errorf("read: %w", sqlFault("40001"))); code != orchestration.StoreUnavailable || !strings.Contains(out.String(), "40001") || strings.Contains(out.String(), "private") {
		t.Fatal(code, out.String())
	}
	out.Reset()
	for _, known := range []error{ErrScope, ErrConflict, ErrEpochChanged, ErrProfile} {
		if d := mandateDecision(known); d.Action() == orchestration.Wait || out.Len() != 0 {
			t.Error("a known refusal must stay a refusal", known, d.Action())
		}
	}
}

// The same routes that wait for a network fault wait for our own database.
func TestStoreFaultWaitsOnEveryOwnerRoute(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvOpen, csvRead, csvReview, "ouf.semantic.consultation.read", "ouf.semantic.search")
	sum, _ := snap.Checksum()
	pin := d.Start.CSV.Pin
	v := owner255(t)
	args := v["PROPOSE"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)
	_ = items
	for name, fault := range storeFaults {
		bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "test"}}
		ledger := &faultyLedger{tableAdoptionBridge: bridge, reserve: fault}
		service := &orchestration.Service{Auth: bridge, Admission: ledger, Gateway: bridge, FingerprintKey: make([]byte, 32)}
		c := Coordinator{Manifest: snap, Service: service}
		w := BatchWorker{Manifest: snap, Service: service}
		routes := map[string]func() error{
			"OPEN": func() error {
				_, err := c.csvCall(ctx, i, sum, "", csvOpen, 0, csvCreate(d.Start.Profile, i.TenantID))
				return err
			},
			"PIN": func() error {
				_, err := c.csvCall(ctx, i, sum, "", pinRead, orchestration.RowPin, csvObject{"profileId": pin.Unit.ProfileID, "profileVersion": pin.Unit.Version}, pin)
				return err
			},
			"READ": func() error {
				_, err := c.csvCall(ctx, i, sum, "", csvRead, orchestration.RowRead, csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}, pin)
				return err
			},
			"SEARCH": func() error {
				_, err := w.csvSearchCatalog(ctx, i, sum, d, csvObject{"query": "sigla"}, "")
				return err
			},
			"RECEIPT": func() error {
				_, err := w.callTableReview(ctx, i, sum, &d.Start, "semantic.proposal.read", csvObject{"requestId": uuid.NewString()}, "")
				return err
			},
			"PROPOSE": func() error {
				result, err := c.csvAttempt(ctx, i, sum, "", csvReview, orchestration.RowPropose, args, 1, pin)
				return attemptFailure(orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, Result: result, Err: passing(result, err)}), err)
			},
		}
		for route, call := range routes {
			if dec := mandateDecision(call()); dec.Action() != orchestration.Wait || !dec.Due().After(time.Now()) {
				t.Errorf("%s %s: %s %s", route, name, dec.Action(), dec.Code())
			}
		}
		if len(bridge.calls) != 0 {
			t.Error(name, "sent without an admission")
		}
	}
}

// A collection that a previous version stopped on an unnamed fault goes on by
// itself. A database fault during it is a wait, and the next step resumes.
func TestTermsStoppedByAFaultGoOn(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_MISSING_TERMS_ENABLED", "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvRead, "ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare")
	d.Start.Authority = BatchAuthorityBinding(i)
	sum, _ := snap.Checksum()
	p := d.Start.CSV.Pin
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPin {
			return liveResponse(p), nil
		}
		return liveResponse(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": 1, "lockVersion": 1, "revision": 0, "state": "PINNED", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
	}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	ledger := &faultyLedger{tableAdoptionBridge: bridge}
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: ledger, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	step := func() CSVRevision {
		t.Helper()
		store.restart(t)
		store.draft.Terms.Due = time.Time{}
		r, err := c.csvTermsStep(ctx, i, sum, store.draft, items, *store.draft.Terms, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for _, reason := range []string{unnamedCode, orchestration.AttemptBudgetCode} {
		store.draft.Terms = &CSVTerms{Stage: "HELD", StoppedAt: "ASSESS", Reason: reason, Started: time.Now().UTC().Add(-30 * time.Hour), Attempts: MaxRetryAttempts, Pin: &p, Command: CSVCommand{CommandKey: uuid.NewString()}}
		r := step()
		if reason != unnamedCode {
			if r.State != "HELD" {
				t.Fatal("another cause opened again", r.State)
			}
			continue
		}
		if r.Terms.Stage != "PIN" || !r.Terms.ServiceWait {
			t.Fatal(r.Terms.Stage, r.Terms.Reason)
		}
		ledger.reserve = sqlFault("57P03")
		var last time.Duration
		for range 4 {
			r = step()
			if wait := time.Until(r.Due); r.State == "HELD" || !r.Terms.Waiting() || wait <= last {
				t.Fatal(r.State, r.Terms.Reason, last, wait)
			} else {
				last = wait
			}
		}
		ledger.reserve = nil
		if r = step(); r.Terms.Stage != "ASSESS" || !r.Due.IsZero() {
			t.Fatal("the database is back", r.Terms.Stage, r.Terms.Reason)
		}
	}
}
