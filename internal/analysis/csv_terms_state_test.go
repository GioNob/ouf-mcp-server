package analysis

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

func reloadTerms(t *testing.T, j CSVTerms) CSVTerms {
	t.Helper()
	raw, err := json.Marshal(j)
	var out CSVTerms
	if err != nil || json.Unmarshal(raw, &out) != nil {
		t.Fatal("checkpoint")
	}
	return out
}

func TestCSVLiveTransitionMatrix(t *testing.T) {
	stages := []string{"PIN", "ASSESS", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "SUBMIT", "REVIEW", "READY", "CHANGE", "HELD"}
	allowed := map[termEvent][]string{
		resumeTerms: stages, replayTerms: stages, stopTerms: stages[:10], pauseTerms: stages[:10],
		changeColumn: {"CHANGE"}, changeClass: {"CHANGE"}, changePlan: {"CHANGE"},
		pinCurrent: {"PIN"}, pinAssess: {"PIN"}, needContext: {"ASSESS"}, proofsComplete: {"ASSESS"},
		noFit: {"PIN", "ASSESS"}, unprovenTerm: {"PIN", "ASSESS"},
		contextEmpty: {"CONTEXT"}, contextCollected: {"CONTEXT"}, adoptedTerm: {"ADOPT"}, validatedTerm: {"VALIDATE"},
		addedTerm: {"ADD"}, checkedBatch: {"CHECK"}, submittedBatch: {"SUBMIT"},
		readTermReceipt: {"ADOPT", "VALIDATE", "ADD", "SUBMIT"},
		approvedBatch:   {"REVIEW"}, partialBatch: {"REVIEW"}, refusedBatch: {"REVIEW"}, partialWithTail: {"REVIEW"},
	}
	allowed[stillRefused] = allowed[noFit]
	for _, e := range []termEvent{successor, expiredProof, referenceGone, catalogConflict409} {
		allowed[e] = []string{"PIN", "ASSESS", "CONTEXT", "ADOPT", "READY"}
	}
	for _, stage := range stages {
		for event := resumeTerms; event <= stopTerms; event++ {
			j := CSVTerms{Stage: stage, Attempts: 17, Missing: []CSVTermUse{{Ordinal: 1}}, Index: 0}
			before := Digest(j)
			effect := j.transitionTerms(event)
			if (effect != rejectEvent) != slices.Contains(allowed[event], stage) || (effect == rejectEvent || event == replayTerms) && before != Digest(j) || j.Attempts != 17 || (stage != "HELD" && event != stopTerms && j.Stage == "HELD") {
				t.Fatalf("%s / %d -> %s (%d)", stage, event, j.Stage, effect)
			}
		}
	}
}

// Generate admissible traces with a replay and a restart at every boundary.
// A committed command may have lost its response. A receipt must win over
// every intervening publication or expiry.
func TestCSVLiveGeneratedTraces(t *testing.T) {
	rng := rand.New(rand.NewPCG(127, 3))
	for run := range 64 {
		j := CSVTerms{Stage: "PIN", Attempts: 7, Started: time.Now().UTC(), Command: CSVCommand{CommandKey: uuid.NewString()}, Missing: []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:fit", Role: "COLUMN"}, Ordinal: run}}}
		chosen := Digest(j.Missing)
		effects := map[string]bool{}
		advance := func(event termEvent) {
			t.Helper()
			if j.transitionTerms(event) != saveTerms {
				t.Fatalf("%d: refused %d in %s", run, event, j.Stage)
			}
			j = reloadTerms(t, j)
			before := Digest(j)
			if j.transitionTerms(replayTerms) != returnProgress || Digest(j) != before || Digest(j.Missing) != chosen || j.Attempts != 7 || j.Stage == "HELD" {
				t.Fatal("lost progress", run, event)
			}
		}
		advance(pinCurrent)
		advance(contextEmpty)
		for range 1 + rng.IntN(7) {
			event := []termEvent{catalogConflict409, referenceGone, expiredProof, successor}[rng.IntN(4)]
			advance(event)
			if j.Stage == "ADOPT" {
				if j.transitionTerms(resumeTerms) != reconcileTerm {
					t.Fatal("lost lookup")
				}
				advance(event)
			}
			if j.transitionTerms(resumeTerms) != readPin {
				t.Fatal("expected pin")
			}
			advance(pinAssess)
			for range rng.IntN(3) {
				advance(successor)
				advance(pinAssess)
			}
			advance(needContext)
			advance(contextEmpty)
		}
		for _, event := range []termEvent{adoptedTerm, validatedTerm, addedTerm, checkedBatch, submittedBatch} {
			stage := j.Stage
			if effects[stage] || j.transitionTerms(resumeTerms) != querySemantic {
				t.Fatal("duplicate send", stage)
			}
			effects[stage] = true
			if stage != "CHECK" && rng.IntN(2) == 0 {
				advance(readTermReceipt)
				if j.transitionTerms(successor) != rejectEvent || j.transitionTerms(resumeTerms) != reconcileTerm {
					t.Fatal("effect before reconciliation")
				}
			}
			advance(event)
		}
		if len(effects) != 5 || j.Stage != "REVIEW" {
			t.Fatal("incomplete trace")
		}
		outcome := []termEvent{approvedBatch, partialBatch, refusedBatch, partialWithTail}[run%4]
		advance(outcome)
		if outcome == approvedBatch {
			advance(pinAssess)
			advance(proofsComplete)
			if j.transitionTerms(resumeTerms) != prepareCSV {
				t.Fatal("not ready")
			}
		} else if j.Stage != "CHANGE" || j.transitionTerms([]termEvent{changeColumn, changeClass, changePlan}[run%3]) != recollect {
			t.Fatal("missing correction")
		}
	}
}

func TestCSVLiveGeneratedResidual(t *testing.T) {
	d, _, _ := csvFixture(t)
	end := time.Now().Add(time.Hour)
	for _, count := range []int{101, 111, 125} {
		batch, rest := uuid.NewString(), uuid.NewString()
		j := CSVTerms{Stage: "SUBMIT", Limit: 100, BatchID: batch, Added: count, Index: count, Attempts: 9, Started: time.Now().UTC()}
		for n := range count {
			j.Missing = append(j.Missing, CSVTermUse{CSVTerm: CSVTerm{SemanticID: fmt.Sprintf("urn:term:%03d", n), Role: "COLUMN", ArtifactType: "PROPERTY"}, Ordinal: n, RevisionID: uuid.NewString(), Version: "1.0.0"})
		}
		observe := func(state string, terms []CSVTermUse, reject string, offset int, tail string, remaining int) {
			t.Helper()
			raw, _ := json.Marshal(reviewPage(d.AnalysisID, j.BatchID, state, "353556bf-faf1-475f-b013-63bf2247981d", end, terms, reject, offset, 100, tail, remaining))
			if err := j.observeBatch(d, raw); err != nil {
				t.Fatalf("%d %s %s %d: %v", count, j.Stage, state, offset, err)
			}
			j = reloadTerms(t, j)
		}
		observe("UNDER_REVIEW", j.Missing[:100], "", 0, rest, count-100)
		for n := 0; n < 100; n += 10 {
			observe("DECIDED", j.Missing[:100], j.Missing[1].RevisionID, n, rest, count-100)
		}
		if j.Stage != "CHANGE" || j.Index != 1 {
			t.Fatal("wrong refusal")
		}
		next := CSVTerms{Stage: "PIN", Limit: 100}
		if err := next.inherit(j); err != nil {
			t.Fatal(err)
		}
		if len(next.PreviousApprovals) != 99 || len(next.Refused) != 1 || next.BatchID != rest || next.Attempts != 9 {
			t.Fatal("lost receipt")
		}
		j = reloadTerms(t, next)
		fresh := []CSVTermUse{{CSVTerm: CSVTerm{SemanticID: "urn:alternate", Role: "COLUMN", ArtifactType: "PROPERTY"}, Ordinal: 1}}
		for _, r := range j.Retained {
			r.RevisionID, r.Version = "", ""
			fresh = append(fresh, r)
		}
		slices.Reverse(fresh[1:])
		if err := j.restoreCollection(fresh, j.Retained); err != nil {
			t.Fatal(err)
		}
		j.transitionTerms(pinAssess)
		j.transitionTerms(needContext)
		wrong := slices.Clone(j.Retained)
		wrong[0].RevisionID = uuid.NewString()
		raw, _ := json.Marshal(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, wrong, "", 0, 100, "", 0))
		bad := reloadTerms(t, j)
		if bad.observeBatch(d, raw) == nil {
			t.Fatal("foreign residual")
		}
		for n := 0; n < len(j.Retained); n += 10 {
			observe("COLLECTING", j.Retained, "", n, "", 0)
		}
		if j.Stage != "ADOPT" || j.Index != count-100 || j.Missing[j.Index].SemanticID != "urn:alternate" {
			t.Fatal("duplicate adoption")
		}
		j.Missing[j.Index].RevisionID, j.Missing[j.Index].Version = uuid.NewString(), "1.0.0"
		j.transitionTerms(adoptedTerm)
		j.transitionTerms(validatedTerm)
		observe("COLLECTING", j.Missing, "", 0, "", 0)
		for n := 0; n < len(j.Missing); n += 10 {
			observe("COLLECTING", j.Missing, "", n, "", 0)
		}
		observe("UNDER_REVIEW", j.Missing, "", 0, "", 0)
		for n := 0; n < len(j.Missing); n += 10 {
			observe("DECIDED", j.Missing, "", n, "", 0)
		}
		if j.Stage != "PIN" || len(j.PreviousApprovals)+j.Submitted != count || j.Attempts != 9 {
			t.Fatal("incomplete recovery")
		}
	}
}
