package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// The widest plan resumes from its citation, with the same checks and the
// same replay as the full plan.
func TestCSVCitedPlanResumes(t *testing.T) {
	d, items, snap, i, ctx := interactiveCSV(t)
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	b := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	d.Start.Epoch = decisionEpoch(b.decision)
	plan := CSVReading{Grain: "Una riga", Reason: strings.Repeat("&", 2048), Key: []string{"codice"}, Nodes: json.RawMessage(`[{"b":1,"a":2}]`), Fields: map[string]CSVField{}}
	for n := range CSVMaxColumns {
		plan.Fields[fmt.Sprintf("colonna_%d", n)] = CSVField{Reason: strings.Repeat("&", 2048)}
	}
	ref := plan.Offer()
	if raw, _ := json.Marshal(ref); len(raw) > csvOfferBytes {
		t.Fatal("wide citation", len(raw))
	}
	for _, terms := range []bool{false, true} {
		cmd := CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), ExpectedRevision: d.Revision, Reading: plan}
		store := &liveStore{draft: d, items: items}
		var key string
		if terms {
			j := newCSVTerms(cmd, d.Start.CSV.Pin, time.Now().UTC(), MaxRetryAttempts)
			j.StoppedAt, j.Stage, j.Reason, j.Serial = "ADD", "HELD", orchestration.AttemptBudgetCode, 1
			store.draft.Terms, key = j, j.RecoveryKey()
		} else {
			rev := CSVRevision{State: "VERIFYING", Revision: 1, Serial: 4, DraftRevision: d.Revision, CommandKey: cmd.CommandKey, Reading: &plan, Attempts: MaxRetryAttempts, Started: time.Now().UTC().Add(-30 * time.Hour), BasisHash: "basis"}
			rev.stop(orchestration.AttemptBudgetCode)
			store.rev, key = &rev, rev.RecoveryKey()
		}
		store.restart(t)
		c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: b, Admission: b, Gateway: b, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
		cmd.CommandKey = key
		for _, change := range []func(*CSVReading){
			func(r *CSVReading) { r.Reason = "sha256:" + strings.Repeat("0", 64) },
			func(r *CSVReading) { r.Answer = "altro" },
		} {
			cmd.Reading = ref
			change(&cmd.Reading)
			if _, err := c.CSVStep(ctx, i, store.draft.Start, &cmd); !errors.Is(err, ErrConflict) {
				t.Fatal(terms, "another plan resumed", err)
			}
		}
		// The citation, its replay and the full plan are the same command.
		for n, reading := range []CSVReading{ref, ref, plan} {
			cmd.Reading = reading
			got, err := c.CSVStep(ctx, i, store.draft.Start, &cmd)
			if err != nil || got.State == "HELD" || len(got.Recoveries) != 1 {
				t.Fatal(terms, n, "not resumed", err, got.State, len(got.Recoveries))
			}
		}
	}
	t.Setenv(manifest.CSVMissingTermsSetting, "false")
	if Digest(plan.Offer()) != Digest(plan) {
		t.Fatal("cited with missing terms off")
	}
}

// A correction offers plans that MCP rebuilds. Their citations must be found.
func TestCSVCitedPlanOption(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, reading := csvFixture(t)
	items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "non serve"}
	reading.Reason = strings.Repeat("motivo ", 200)
	reading.Groups = []CSVGroup{{ID: "g", Action: "INCLUDE", When: []CSVCondition{}, Key: reading.Key, Scope: "LOT", ClassIRI: "urn:specimen:Altro", Reason: "chiave"}}
	reading.Key = nil
	j := newCSVTerms(CSVCommand{AnalysisID: d.AnalysisID, CommandKey: uuid.NewString(), Action: "PROPOSE", ExpectedRevision: d.Revision, Reading: reading}, d.Start.CSV.Pin, time.Now(), 0)
	j.Stage, j.Reason, j.Unproven = "CHANGE", "CSV_TERM_PROOF_REQUIRED", "urn:specimen:Altro"
	d.Terms = j
	option := d.CSVCorrection(items, nil).Terms.PlanOption
	if option == nil {
		t.Fatal("no option")
	}
	got, err := d.citedPlan(option.Offer(), items, nil)
	if err != nil || got.Reason != reading.Reason || got.Groups[0].ClassIRI != d.RowClass.ClassRef {
		t.Fatal(err, got)
	}
	// A new class asks for the plan again: its grain describes the old class.
	j.Reason, j.RowClass = "NO_FIT_CANDIDATE", d.RowClass.ClassRef
	j.Command.Reading = *option
	d.Revision++
	if d.resumePlan(items, nil).CSVPlan == nil {
		t.Fatal("plan lost")
	}
	j.RowClass = "urn:specimen:Precedente"
	if d.resumePlan(items, nil).CSVPlan != nil {
		t.Fatal("old grain offered for another class")
	}
}

func TestCountedKeyChoice(t *testing.T) {
	for _, changed := range []bool{false, true} {
		r := flatProfile(t, func(observed csvObject, items []TableReviewItem) {
			observed["rowCount"] = json.Number("50")
			observed["columns"].(csvObject)[items[0].Name].(csvObject)["distinctCount"] = json.Number("49")
		})
		d := r.store.draft
		d.AnalysisID, d.Revision = r.cmd.AnalysisID, r.cmd.ExpectedRevision
		d.Items = []TableItem{{Name: r.cmd.Reading.Key[0]}}
		d.ProjectKeyCounts(d.Items)
		raw, _ := json.Marshal(d.Items[0].KeyCounts)
		var offer map[string]any
		json.Unmarshal(raw, &offer)
		key, _ := offer["confirmationCommandKey"].(string)
		if key == "" {
			t.Fatal("missing informed choice", string(raw))
		}
		r.cmd.CommandKey = key
		if changed {
			d.Start.CSV.Source = json.RawMessage(fmt.Sprintf(`{"observed":{"rowCount":50,"columns":{%q:{"distinctCount":48}}}}`, d.Items[0].Name))
			if r.cmd.confirmation(nil, d) != nil {
				t.Fatal("changed counts confirmed")
			}
			continue
		}
		if j := r.assess(t, r.cmd); j.Stage != "READY" {
			t.Fatal(j.Stage, j.Reason)
		}
	}
}

func TestHeadingRank(t *testing.T) {
	s := csvColumnSearch{}
	for i, label := range []string{"temperatura", "quota media", "quota", "quota minima", "quotazione"} {
		s.Fits = append(s.Fits, csvCatalogFit{Label: "Quota → " + label, Generic: i == 2, Candidate: TableCandidate{AssessRef: label, Path: []string{"a", "b"}}})
	}
	var item TableReviewItem
	item.Name = "Quota"
	got := s.disposition(item)
	if got.Preferred.AssessRef != "quota media" || got.MeaningOptions[1].Label != "Quota → quota minima" || got.MeaningOptions[2].Label != "Quota → temperatura" || len(got.MeaningOptions) != 5 {
		t.Fatal(got.MeaningOptions)
	}
}
