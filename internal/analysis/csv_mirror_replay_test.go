package analysis

import (
	"encoding/base64"
	"fmt"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type linkWorkerStore struct {
	*liveStore
	BatchWorkerStore
}

func TestCSVLinkWorker(t *testing.T) {
	r := newLinkedRun(t, linkedWorlds()["evento"], true)
	i := r.i
	i.Delegation = base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf(`{"v":1,"purpose":"mcp-execute","exp":%d}`, time.Now().Add(55*time.Second).Unix()))) + ".mac"
	d := &r.store.draft
	d.Start.Authority = BatchAuthorityBinding(i)
	for n := 1; n < len(r.store.items); n++ {
		item := &r.store.items[n]
		item.Search.PublishedSearch = true
		item.Search.Assessments = nil
		item.Disposition.Alternatives = nil
	}
	seen := map[string]bool{}
	r.catalog = func(args csvObject) []csvCatalogTerm {
		k := Digest(args)
		if seen[k] {
			t.Fatal("query repeated after restart")
		}
		seen[k] = true
		return []csvCatalogTerm{}
	}
	w := BatchWorker{Store: &linkWorkerStore{liveStore: r.store}, Manifest: r.c.Manifest, Service: r.c.Service, Mandates: tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}}}
	q := new(BatchDecisionAuthorities)
	ctx := WithCSVLinks(WithBatchMandateGateway(t.Context(), w.Mandates), q)
	rev, err := r.c.CSVStep(ctx, i, d.Start, r.cmd)
	if err != nil || rev.Terms == nil || !rev.Terms.Background {
		t.Fatal("dispatch", err, rev.State)
	}
	restarted := false
	for range 64 {
		if !d.Terms.LinkWork() {
			break
		}
		before := d.Terms.Serial
		if ok, err := w.runCSVLink(t.Context(), q); err != nil || !ok || d.Terms.Serial <= before {
			t.Fatal("worker", d.Terms.Stage, ok, err)
		}
		r.store.restart(t)
		if !restarted && len(seen) > 0 {
			// Losing the process loses credentials. A fresh authorized observation
			// reattaches to the saved cursor without executing the next query.
			q = new(BatchDecisionAuthorities)
			ctx = WithCSVLinks(ctx, q)
			resumed, err := r.c.CSVAdvance(ctx, i, d.Start)
			if err != nil || resumed.Terms.Serial != d.Terms.Serial || !resumed.Terms.Background {
				t.Fatal("restart", err)
			}
			restarted = true
		}
	}
	if d.Terms.Stage != "CHANGE" || len(seen) == 0 || len(q.proofs) > 0 || r.proposals != 0 {
		t.Fatal(d.Terms.Stage, len(seen), len(q.proofs))
	}
}

func TestCSVLinkWorkerLimit(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Store: store, Manifest: snap}
	for _, f := range []*csvCatalogFrontier{{csvLinkBudget: csvLinkBudget{Turns: csvLinkTurns}}, {csvLinkBudget: csvLinkBudget{Spent: csvLinkWindow}}} {
		j := CSVTerms{Stage: "DISCOVERY", Started: time.Now(), Frontier: f, Due: time.Now().Add(time.Minute), Command: CSVCommand{Reading: CSVReading{Fields: map[string]CSVField{items[0].Name: {Node: "linked"}}}}}
		store.draft.Terms = &j
		result, err := c.csvTermsStep(ctx, i, "sum", d, items, j, nil)
		if err != nil || result.Terms.Stage != "CHANGE" || result.Terms.Reason != CSVSearchIncomplete || !result.Due.IsZero() {
			t.Fatal(err, result)
		}
	}
}

func TestCSVMirrorReplayResumesStatus(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, i, ctx := interactiveCSV(t)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	w := BatchWorker{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
	sum, _ := snap.Checksum()
	requestID := uuid.NewString()
	// A-114115: the two properties project the same relationship command.
	d.Revision = 76
	path := []csvCatalogHop{{Class: "https://w3id.org/italia/onto/CPV/EducationLevel"}}
	j := CSVTerms{Stage: "DISCOVERY", Started: time.Now(), Attempts: 3, ConsecutiveFailures: 1, Index: 5, Pin: &d.Start.CSV.Pin,
		Frontier: &csvCatalogFrontier{Ordinal: 5, Root: d.RowClass.ClassRef, Gaps: []csvCatalogOption{
			{Path: path, Property: TableWorkOption{TermRef: "urn:fixture:educationLevelID"}},
			{Path: path, Property: TableWorkOption{TermRef: "urn:fixture:educationLevelDesc"}},
		}}}
	bridge.reply = liveResponse(csvObject{"requestId": requestID, "state": "SUCCEEDED", "completedCandidateCount": 0})

	store := &liveStore{draft: d}
	coordinator := Coordinator{Store: store}
	now := time.Now()
	j.Mirror = &csvCatalogMirror{Stage: BatchRequest}
	wait := orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "TOOL_CALLS", now, now.Add(time.Minute))
	paused, err := coordinator.csvTermsFailure(ctx, i, sum, d, j, wait)
	if err != nil || paused.State != "CSV_TERMS" || !paused.Due.After(now) || paused.Terms.RelationMessage() == "" {
		t.Fatal(err, paused.State)
	}
	store.restart(t)
	j = *store.draft.Terms
	j.Due = time.Time{}
	j.ConsecutiveFailures = 0

	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || j.Mirror.Gap != 1 {
		t.Fatal(err)
	}
	empty := j
	empty.Stage, empty.Reason = "CHANGE", "NO_FIT_CANDIDATE"
	none := empty.RelationMessage()
	// The class is named with the title read from the catalog, never with its
	// technical name. Without a title the message stays neutral.
	if none != "Nessuna relazione trovata tra la riga e l’oggetto collegato." {
		t.Fatal(none)
	}
	titled := empty
	titled.CatalogLabels = map[string]string{path[0].Class: "Livello di istruzione"}
	if msg := titled.RelationMessage(); msg != "Nessuna relazione trovata tra la riga e «Livello di istruzione»." {
		t.Fatal(msg)
	}
	empty.Frontier.HadRelation = true
	if none == "" || empty.RelationMessage() == none {
		t.Fatal(none)
	}
	empty.Frontier.HadRelation = false
	// Completed negative evidence serves every property on the same path.
	j = reloadTerms(t, j)
	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || j.Mirror.Gap != 2 || len(bridge.calls) != 1 {
		t.Fatal("repeated completed lookup", err, j.Mirror, len(bridge.calls))
	}
	// A legacy checkpoint with no outcome still reconciles the receipt.
	j.Mirror.Gap = 1
	j.Frontier.Relations = nil
	saved := bridge.Attempt(uuid.MustParse(bridge.calls[0].AttemptID))
	saved.Observation.Due = time.Now().Add(-time.Minute)
	j = reloadTerms(t, j)
	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil {
		dec := orchestration.DecisionFromError(err)
		t.Fatal(dec.Action(), dec.Code(), dec.State(), len(bridge.calls))
	}
	j = reloadTerms(t, j)
	if j.Mirror.Stage != BatchStatus || j.Mirror.RequestID != requestID || len(bridge.calls) != 1 {
		t.Fatal(j.Mirror, len(bridge.calls))
	}
	t.Run("FrameMaintenance", func(t *testing.T) {
		copy := reloadTerms(t, j)
		previous := bridge.reply
		defer func() { bridge.reply = previous; bridge.calls = bridge.calls[:1] }()
		bridge.reply = liveResponse(csvObject{"requestId": requestID, "state": "FAILED", "errorCode": orchestration.DiscoveryFrameWait, "retryAfterSeconds": 90})
		start := time.Now()
		err := copy.discoverCatalogRelation(ctx, w, i, sum, d)
		decision := mandateDecision(err)
		if decision.Action() != orchestration.Wait || decision.Due().Before(start.Add(90*time.Second)) || copy.Mirror.Stage != BatchRequest || copy.Mirror.RequestID != "" {
			t.Fatal(err, decision, copy.Mirror)
		}
		copy = reloadTerms(t, copy)
		bridge.reply = liveResponse(csvObject{"requestId": uuid.NewString(), "state": "RUNNING"})
		if err := copy.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || copy.Mirror.Stage != BatchStatus || copy.Mirror.RequestID == requestID || len(bridge.calls) != 3 || string(bridge.calls[0].Arguments) == string(bridge.calls[2].Arguments) {
			t.Fatal(err, copy.Mirror, len(bridge.calls))
		}
	})
	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || j.Mirror.Gap != 2 || len(bridge.calls) != 2 || bridge.calls[1].CapabilityID != "ouf.semantic.discovery.status" {
		t.Fatal(err, j.Mirror)
	}
}

func TestCSVTermsLocalRetryBudget(t *testing.T) {
	d, items, _, i, ctx := interactiveCSV(t)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Store: store}
	now := time.Now()
	j := CSVTerms{Stage: "DISCOVERY", Started: now, Attempts: MaxRetryAttempts - 1, ConsecutiveFailures: 2, Mirror: &csvCatalogMirror{Gap: 1, Stage: BatchRequest}}
	due := now.Add(30 * time.Second)
	refusal := orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "TOOL_CALLS", now, due)
	r, err := c.csvTermsFailure(ctx, i, "sum", d, j, refusal)
	if err != nil || r.Attempts != MaxRetryAttempts-1 || r.ConsecutiveFailures != 2 || !r.Due.Equal(due) || r.State != "CSV_TERMS" {
		t.Fatal(err, r.State, r.Attempts, r.ConsecutiveFailures, r.Due)
	}
	store.restart(t)
	j = *store.draft.Terms
	j.Due = time.Time{}
	retry := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Mandate, Result: orchestration.Result{Replay: true, AttemptState: "SUCCEEDED"}})
	r, err = c.csvTermsFailure(ctx, i, "sum", store.draft, j, &BatchMandateError{retry})
	if err != nil || r.State != "HELD" || r.Terms.Reason != orchestration.AttemptBudgetCode || r.Attempts != MaxRetryAttempts || r.ConsecutiveFailures != 3 || r.Terms.Mirror.Gap != 1 {
		t.Fatal(err, r.State, r.Attempts, r.ConsecutiveFailures, r.Reasons)
	}
}
