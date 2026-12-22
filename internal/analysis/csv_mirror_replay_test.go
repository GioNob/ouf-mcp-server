package analysis

import (
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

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

	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || j.Mirror.Gap != 1 {
		t.Fatal(err)
	}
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
	if err := j.discoverCatalogRelation(ctx, w, i, sum, d); err != nil || j.Mirror.Gap != 2 || len(bridge.calls) != 2 || bridge.calls[1].CapabilityID != "ouf.semantic.discovery.status" {
		t.Fatal(err, j.Mirror)
	}
}

func TestCSVTermsLocalRetryBudget(t *testing.T) {
	d, items, _, i, ctx := interactiveCSV(t)
	store := &liveStore{draft: d, items: items}
	c := Coordinator{Store: store}
	now := time.Now()
	j := CSVTerms{Stage: "DISCOVERY", Started: now, Attempts: MaxRetryAttempts - 2, ConsecutiveFailures: 1, Mirror: &csvCatalogMirror{Gap: 1, Stage: BatchRequest}}
	due := now.Add(30 * time.Second)
	refusal := orchestration.NewWindowBudgetError(orchestration.ErrToolSelectionStall, "ADMISSION_WINDOW_WAIT", "TOOL_CALLS", now, due)
	r, err := c.csvTermsFailure(ctx, i, "sum", d, j, refusal)
	if err != nil || r.Attempts != MaxRetryAttempts-1 || r.ConsecutiveFailures != 2 || r.Due.Before(due) || r.State != "CSV_TERMS" {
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
