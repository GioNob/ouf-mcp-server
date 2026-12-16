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
	resume := map[string]termEffect{"PIN": readPin, "ASSESS": assessChoice, "CONTEXT": querySemantic, "ADOPT": querySemantic, "VALIDATE": querySemantic, "ADD": querySemantic, "CHECK": querySemantic, "REMOVE": querySemantic, "SUBMIT": querySemantic, "RESUBMIT": querySemantic, "REVIEW": querySemantic, "READY": prepareCSV, "CHANGE": returnProgress, "HELD": returnProgress}
	// Absent cells must reject and leave every field unchanged.
	edges := map[string]map[termEvent]string{
		"PIN":      {pinCurrent: "CONTEXT", pinAssess: "ASSESS", noFit: "CHANGE", unprovenTerm: "CHANGE", stillRefused: "CHANGE"},
		"ASSESS":   {fitChoice: "ASSESS", needContext: "CONTEXT", proofsComplete: "READY", noFit: "CHANGE", unprovenTerm: "CHANGE", stillRefused: "CHANGE"},
		"CONTEXT":  {contextEmpty: "ADOPT", contextCollected: "CHECK", resubmitReview: "RESUBMIT", rebuildReview: "CONTEXT", followReview: "REVIEW"},
		"ADOPT":    {adoptedTerm: "VALIDATE", reuseTerm: "ADD", readTermReceipt: "ADOPT"},
		"VALIDATE": {validatedTerm: "ADD", readTermReceipt: "VALIDATE"},
		"ADD":      {addedTerm: "CHECK", readTermReceipt: "ADD"},
		"CHECK":    {checkedBatch: "ADOPT", continuePage: "CHECK", removeTerm: "REMOVE"},
		"REMOVE":   {removedTerm: "CHECK", discardedCollection: "ADOPT", readTermReceipt: "REMOVE"},
		"SUBMIT":   {submittedBatch: "REVIEW", readTermReceipt: "SUBMIT"},
		"RESUBMIT": {readTermReceipt: "RESUBMIT", followReview: "REVIEW"},
		"REVIEW":   {approvedBatch: "PIN", partialBatch: "CHANGE", refusedBatch: "CHANGE", partialWithTail: "CHANGE", expiredReview: "CHANGE", followReview: "REVIEW", continuePage: "REVIEW", awaitReview: "REVIEW"},
		"READY":    {},
	}
	for _, stage := range []string{"PIN", "ASSESS", "CONTEXT", "ADOPT", "READY"} {
		for _, event := range []termEvent{successor, expiredProof, referenceGone, catalogConflict409} {
			next := "PIN"
			if stage == "ADOPT" && event != expiredProof {
				next = "ADOPT"
			}
			edges[stage][event] = next
		}
	}
	for stage, row := range edges {
		row[stopTerms], row[pauseTerms] = "HELD", stage
	}
	edges["READY"][pauseTerms] = "PIN"
	for stage, dispatch := range resume {
		for event := resumeTerms; event <= stopTerms; event++ {
			j := CSVTerms{Stage: stage, Attempts: 17, Missing: []CSVTermUse{{Ordinal: 1}}, Obsolete: []CSVTermUse{{}}}
			before := Digest(j)
			want, next := rejectEvent, stage
			switch {
			case event == resumeTerms:
				want = dispatch
			case event == replayTerms:
				want = returnProgress
			case stage == "CHANGE" && (event == changeColumn || event == changeClass || event == changePlan):
				want = recollect
			case edges[stage][event] != "":
				want, next = saveTerms, edges[stage][event]
			}
			got := j.transitionTerms(event)
			if got != want || j.Stage != next || j.Attempts != 17 || want != saveTerms && Digest(j) != before {
				t.Fatalf("%s / %d -> %s (%d), want %s (%d)", stage, event, j.Stage, got, next, want)
			}
			if got == saveTerms {
				after := resume[next]
				if event == readTermReceipt || stage == "ADOPT" && next == "ADOPT" && event != pauseTerms {
					after = reconcileTerm
				}
				if got = j.transitionTerms(resumeTerms); got != after {
					t.Fatalf("%s / %d dispatch %d want %d", stage, event, got, after)
				}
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

func TestCSVLiveRemoveTail(t *testing.T) {
	d, _, _ := csvFixture(t)
	link := CSVTermUse{CSVTerm: CSVTerm{SemanticID: "urn:link", ArtifactType: "PROPERTY", Role: "LINK"}, RevisionID: uuid.NewString(), Version: "1", Outcome: "REJECTED"}
	col := CSVTermUse{CSVTerm: CSVTerm{SemanticID: "urn:terminal", ArtifactType: "PROPERTY", Role: "COLUMN"}, RevisionID: uuid.NewString(), Version: "1"}
	other := CSVTermUse{CSVTerm: CSVTerm{SemanticID: "urn:other", ArtifactType: "PROPERTY", Role: "COLUMN"}, RevisionID: uuid.NewString(), Version: "1"}
	for _, keep := range []bool{false, true} {
		old := CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", BatchNumber: 1, RemainingBatchID: uuid.NewString(), Limit: 1, Missing: []CSVTermUse{link, col}, Remaining: 1}
		var fresh []CSVTermUse
		if keep {
			old.Missing = append(old.Missing, other)
			old.Remaining++
			fresh = []CSVTermUse{other}
		}
		j := CSVTerms{Stage: "PIN", Command: CSVCommand{CommandKey: uuid.NewString()}}
		if err := j.inherit(old); err != nil {
			t.Fatal(err)
		}
		if err := j.restoreCollection(fresh, j.Retained); err != nil {
			t.Fatal("authorized correction", err)
		}
		j.transitionTerms(pinAssess)
		j.transitionTerms(needContext)
		observe := func(state string, rows []CSVTermUse) error {
			raw, _ := json.Marshal(reviewPage(d.AnalysisID, old.RemainingBatchID, state, "", time.Time{}, rows, "", 0, 1, "", 0))
			return j.observeBatch(d, raw)
		}
		if keep {
			old.Missing[1].Outcome = "NOT_READY"
		}
		if err := observe("COLLECTING", old.Missing[1:]); err != nil || j.Stage != "REMOVE" {
			t.Fatal("missing removal", err, j.Stage)
		}
		before := reloadTerms(t, j)
		if observe("COLLECTING", old.Missing[1:]) == nil {
			t.Fatal("unconfirmed removal")
		}
		j = before
		if j.transitionTerms(readTermReceipt) != saveTerms || j.transitionTerms(resumeTerms) != reconcileTerm {
			t.Fatal("lost removal receipt")
		}
		j = reloadTerms(t, j)
		state, want := "DISCARDED", "ASSESS"
		if keep {
			state, want = "COLLECTING", "SUBMIT"
		}
		if err := observe(state, fresh); err != nil || j.Stage != want || j.Effect.Sent {
			t.Fatal("post-remove", j.Stage, err)
		}
	}
}
