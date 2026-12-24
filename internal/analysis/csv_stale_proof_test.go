package analysis

import (
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func staleProofNext() csvObject {
	return csvObject{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "AGENT", "alternatives": []any{}, "reasonCode": TableAssessBindingStale, "userMessage": "Verifica di nuovo le colonne."}
}

// staleOwner finds the proofs of the first proposals out of date, either when
// they are presented or during its own check. Nothing else changes.
type staleOwner struct {
	*practiceOwner
	stale    int
	refuses  bool
	assessed []string
	refs     []map[string]bool
}

func newStaleOwner(t *testing.T, stale int, refuses bool) *staleOwner {
	o := &staleOwner{practiceOwner: newPracticeOwner(t), stale: stale, refuses: refuses}
	bridge := o.run.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID == "ouf.semantic.discovery.assess" {
			o.assessed = append(o.assessed, req.IdempotencyKey)
		}
		if req.RowOperation == orchestration.RowPropose && o.stale > 0 && o.refuses {
			o.stale--
			o.keys = append(o.keys, req.IdempotencyKey)
			return semanticProblem(422, TableAssessBindingStale), nil
		}
		r, err := send(req)
		if req.RowOperation == orchestration.RowPropose && err == nil && r.Status == 200 {
			o.revision = o.run.store.rev.Revision
		}
		return r, err
	}
	return o
}

// check is the owner's own verification of the recorded proposal.
func (o *staleOwner) check() {
	if o.state == "VERIFYING" && o.stale > 0 && !o.refuses {
		o.stale--
		o.state, o.version, o.next = "STALE", o.version+1, staleProofNext()
	} else if o.state == "STALE" && o.run.store.rev.State == CSVUncertain {
		o.next = practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")
	}
}

// The person did nothing wrong and the pin did not move. Every column is
// examined again and the same choices are presented once more, by themselves.
func TestCSVStaleProofRepeatsTheCheck(t *testing.T) {
	for name, refuses := range map[string]bool{"during the check": false, "at presentation": true} {
		t.Run(name, func(t *testing.T) {
			o := newStaleOwner(t, 1, refuses)
			var first CSVRevision
			var readings, bases, keys []string
			examined := 0
			o.until(t, func(r CSVRevision) bool {
				if r.State == "HELD" {
					t.Fatal("closed", r.Reasons)
				}
				rev := *o.run.store.rev
				if first.CommandKey == "" {
					first, examined = rev, len(o.assessed)
				}
				if !slices.Contains(keys, rev.CommandKey) {
					keys = append(keys, rev.CommandKey)
					readings = append(readings, Digest(rev.Reading))
					bases = append(bases, rev.BasisHash)
				}
				if j := o.run.store.draft.Terms; j != nil && j.Stage == "PIN" && (rev.ReplacementPin != nil || !j.Due.IsZero() || len(rev.Reasons) != 1 || rev.Reasons[0] != TableAssessBindingStale) {
					t.Fatal("first repetition", j.Due, rev.Reasons)
				}
				o.check()
				return r.State == "VERIFYING" && o.stale == 0 && o.state == "VERIFYING" && len(o.keys) == 2
			})
			last := *o.run.store.rev
			if len(keys) != 2 || readings[0] != readings[1] || bases[0] == bases[1] || o.keys[0] == o.keys[1] {
				t.Fatal("the same choices need new proofs and a new command", len(keys), readings, bases)
			}
			if want := map[bool]int64{true: 1, false: 2}[refuses]; last.Revision != want || last.Attempts != first.Attempts || last.AssessmentRevision <= first.AssessmentRevision {
				t.Fatal(last.Revision, last.Attempts, last.AssessmentRevision)
			}
			// newPracticeOwner examined each column once before the first proposal.
			included := 0
			for _, leaf := range previewObject(last.Basis)["plan"].(csvObject)["leaves"].([]any) {
				if leaf.(csvObject)["action"] == "INCLUDE" {
					included++
				}
			}
			if again := len(o.assessed) - examined; again < included || included < 2 {
				t.Fatal("columns not examined again", again, included)
			}
			if o.run.store.draft.Terms != nil {
				t.Fatal("open journal")
			}
		})
	}
}

// Nothing changes and the proof is always out of date: the checks slow down,
// they never stop and never spin.
func TestCSVStaleProofSlowsDown(t *testing.T) {
	for name, refuses := range map[string]bool{"during the check": false, "at presentation": true} {
		t.Run(name, func(t *testing.T) {
			o := newStaleOwner(t, 5, refuses)
			var waits []time.Duration
			seen := map[string]bool{}
			for range 400 {
				if r := o.run.store.rev; r != nil {
					r.Due = time.Time{}
				}
				if j := o.run.store.draft.Terms; j != nil && !j.Due.IsZero() && !seen[j.Command.CommandKey] {
					seen[j.Command.CommandKey] = true
					waits = append(waits, time.Until(j.Due))
					sent := len(o.assessed)
					if r, err := o.run.step(nil); err != nil || r.Due.IsZero() || !r.Terms.StaleAgain() || len(o.assessed) != sent {
						t.Fatal("the wait is not respected", err, r.State)
					}
					o.run.store.draft.Terms.Due = time.Now().Add(-time.Second)
				}
				r, err := o.run.step(nil)
				if err != nil || r.State == "HELD" {
					t.Fatal(err, r.State, r.Reasons)
				}
				o.check()
				if r.State == "VERIFYING" && o.stale == 0 && o.state == "VERIFYING" {
					break
				}
			}
			if len(o.keys) != 6 || len(waits) != 4 {
				t.Fatal(len(o.keys), waits)
			}
			for n := 1; n < len(waits); n++ {
				if waits[n] <= waits[n-1] {
					t.Fatal("the wait does not grow", waits)
				}
			}
			if o.run.store.rev.StaleProofs != 5 {
				t.Fatal(o.run.store.rev.StaleProofs)
			}
		})
	}
}

// The first dispatch was lost, then the proof is refused. The receipt comes
// first, and only then the columns are examined again.
func TestCSVStaleProofAfterALostDispatch(t *testing.T) {
	o := newPracticeOwner(t)
	o.propose = append(o.propose, o.refuse(503, ""), o.refuse(422, TableAssessBindingStale), o.refuse(422, TableAssessBindingStale))
	r := o.until(t, func(r CSVRevision) bool {
		if r.State == "HELD" {
			t.Fatal(r.Reasons)
		}
		return r.State == "VERIFYING"
	})
	if o.reads == 0 || r.Reading == nil || o.keys[0] != o.keys[2] || o.keys[3] == o.keys[0] {
		t.Fatal(o.reads, o.keys)
	}
}

// A new command, or something that did change, starts the count again.
func TestCSVStaleProofCount(t *testing.T) {
	o := newStaleOwner(t, 1, false)
	o.until(t, func(CSVRevision) bool { o.check(); return o.run.store.draft.Terms != nil })
	d, rev := o.run.store.draft, *o.run.store.rev
	if rev.StaleProofs != 0 || d.Terms.StaleProofs != 1 {
		t.Fatal(rev.StaleProofs, d.Terms.StaleProofs)
	}
	now := time.Now()
	rev.StaleProofs = 3
	if rev.RecheckProofs(d, now); rev.Terms == nil || rev.Terms.StaleProofs != 4 || !rev.Terms.Due.After(now) {
		t.Fatal("not consecutive")
	}
	rev.Receipt = "11111111-1111-4111-8111-111111111111"
	if rev.RecheckProofs(d, now); rev.Terms.StaleProofs != 1 || !rev.Terms.Due.IsZero() {
		t.Fatal("a passed check ends the series")
	}
	j := *rev.Terms
	pin := d.Start.CSV.Pin
	pin.Catalog.Version += "1"
	j.StaleProofs = 4
	if j.pinChanged(d.Start.CSV.Pin, d.Start.CSV.Pin); j.StaleProofs != 4 {
		t.Fatal("same pin")
	}
	if j.pinChanged(d.Start.CSV.Pin, pin); j.StaleProofs != 0 {
		t.Fatal("the catalog moved")
	}
	var person CSVTerms
	person.restoreRevision(rev)
	if person.StaleProofs != 0 {
		t.Fatal("a command of the person is not a repetition")
	}
}

// Only the recheck of this very revision opens the journal without a new pin.
func TestCSVOpensTerms(t *testing.T) {
	o := newStaleOwner(t, 1, false)
	o.until(t, state("VERIFYING"))
	head := *o.run.store.rev
	next := head
	next.State, next.Reasons, next.Serial, next.OwnerVersion = "STALE", []string{TableAssessBindingStale}, head.Serial+1, head.OwnerVersion+1
	next.RecheckProofs(o.run.store.draft, time.Now())
	if next.Terms == nil || !CSVOpensTerms(&head, next) {
		t.Fatal("recheck refused")
	}
	for name, change := range map[string]func(*CSVRevision){
		"no reason":     func(r *CSVRevision) { r.Reasons = nil },
		"other reason":  func(r *CSVRevision) { r.Reasons = []string{"KEY_INCOMPLETE"} },
		"other state":   func(r *CSVRevision) { r.State = "IN_REVIEW" },
		"other command": func(r *CSVRevision) { j := *r.Terms; j.Command.CommandKey = head.CommandKey; r.Terms = &j },
	} {
		r := next
		if change(&r); CSVOpensTerms(&head, r) {
			t.Error(name)
		}
	}
	if CSVOpensTerms(&next, next) || CSVOpensTerms(nil, next) {
		t.Error("only the refusal itself opens the journal")
	}
}
