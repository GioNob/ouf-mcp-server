package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestCSVLiveClassAndSignedWait(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting} {
		t.Setenv(key, "true")
	}
	id := strings.Repeat("c", 64)
	d := analysis.TableDraft{AnalysisID: id, Phase: "CLASS_CHOICE", Revision: 2, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
	for _, name := range []string{"Serra", "Vivaio", "Orto", "Campo"} {
		d.RowClass.Candidates = append(d.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: "urn:" + name, Published: json.RawMessage("null"), Definition: json.RawMessage(`{"text":"Definizione di ` + name + `."}`)})
	}
	signer, _ := NewSigner(make([]byte, 32))
	now := time.Now().UTC()
	end := now.Add(time.Hour)
	binding := []byte("persona")
	batch := uuid.NewString()
	engine := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }, Issue: func(r manifest.Rule, args, obs Object) Object {
		if r.Reason == CSVTermsWait && obs["challengeId"] != batch {
			t.Fatal("wrong challenge")
		}
		return signer.Issue(binding, r, args, obs, OwnerLink("https://example.test/ths", end.Format(time.RFC3339Nano), now), now)
	}}
	choices := engine.CSVDecision(d)["alternatives"].([]Object)
	if len(choices) != 4 || !classSearchReason(Object{"alternatives": choices}) || !strings.Contains(choices[0]["userMessage"].(string), "Definizione di Serra") || !strings.Contains(choices[0]["userMessage"].(string), "approvazione") {
		t.Fatal(choices)
	}
	j := &analysis.CSVTerms{Stage: "REVIEW", BatchID: batch, ChallengeEnd: end, BatchNumber: 1, Remaining: 1, Limit: 100}
	r := analysis.CSVRevision{Terms: j, State: "CSV_TERMS", BasisHash: "sha256:" + analysis.Digest(batch)}
	_, step := engine.CSVNext(id, analysis.CSVPin{}, r, end)
	if step["action"] != "WAIT_FOR_HUMAN" || step["tool"] != "ouf.wait" || !strings.Contains(step["userMessage"].(string), "1 di 2") {
		t.Fatal(step)
	}
	if strings.Count(step["userMessage"].(string), "\nLink: https://example.test/ths") != 1 {
		t.Error("missing or duplicate terms link")
	}
	token := step["arguments"].(Object)["waitRef"].(string)
	ref, err := signer.Open(token, binding)
	if err != nil || ref.Read != "source.analysis.read" || ref.Args["analysisId"] != id || ref.Args["view"] != "ROW_MODEL" || ref.LinkOwner != "onboarding" || ref.Version != r.BasisHash {
		t.Fatal(err, ref)
	}
	if _, err = signer.Open(token, []byte("altro")); err == nil {
		t.Fatal("cross principal")
	}
	// A correction resumes the same draft after each transient read.
	engine.Signer, engine.Binding = signer, binding
	correction := analysis.CSVRevision{Revision: 81, State: "CSV_TERMS", Terms: &analysis.CSVTerms{Stage: "ASSESS", Serial: 2}}
	for range 2 {
		correction.Due = now.Add(90 * time.Second)
		_, poll := engine.CSVNext(id, analysis.CSVPin{}, correction, end)
		if poll["action"] != "POLL" {
			t.Fatal(poll)
		}
		ref, err := signer.Open(poll["arguments"].(Object)["waitRef"].(string), binding)
		if err != nil || ref.Read != "source.analysis.read" || ref.Args["view"] != "ROW_MODEL" || ref.Args["analysisId"] != id {
			t.Fatal(ref, err)
		}
		now = correction.Due
		correction.Due = time.Time{}
		_, next := engine.CSVNext(id, analysis.CSVPin{}, correction, end)
		if next["action"] != "CALL_TOOL" || next["arguments"].(Object)["view"] != "ROW_MODEL" {
			t.Fatal(next)
		}
	}
	// The next human decision belongs to the practice, after verification.
	pin := analysis.CSVPin{PracticeRef: uuid.NewString(), SourceID: "csv"}
	r = analysis.CSVRevision{State: "PASS", OwnerVersion: 9, BasisHash: "sha256:" + analysis.Digest("verified")}
	_, prepare := engine.CSVNext(id, pin, r, end)
	if prepare["tool"] != "source.onboarding.review.prepare" || prepare["arguments"].(Object)["onboardingVersionId"] != pin.PracticeRef {
		t.Fatal(prepare)
	}
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.test")
	r.State, r.ReviewEnd, r.ReviewURL = "IN_REVIEW", end, "https://example.test/ths/practice"
	_, second := engine.CSVNext(id, pin, r, end)
	if second["action"] != "WAIT_FOR_HUMAN" || second["tool"] != "ouf.wait" {
		t.Fatal(second)
	}
	if strings.Count(second["userMessage"].(string), "\nLink: "+r.ReviewURL) != 1 {
		t.Error("missing or duplicate practice link")
	}
	ref, err = signer.Open(second["arguments"].(Object)["waitRef"].(string), binding)
	if err != nil || ref.Reason != CSVReviewWait || ref.Version != r.BasisHash {
		t.Fatal(err, ref)
	}
}

func TestCSVLiveExpiredAlternatives(t *testing.T) {
	for _, flag := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting} {
		t.Setenv(flag, "true")
	}
	key := uuid.NewString()
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_EXPIRED", Command: analysis.CSVCommand{CommandKey: uuid.NewString(), ExpectedRevision: 4, Reading: analysis.CSVReading{Grain: "Riga"}}}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), Terms: j, Revision: 4, Items: []analysis.TableItem{{Name: "misura"}}}
	engine := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(_ string, arg, _, prior Object) string {
		if arg["rowAction"] == "PROPOSE" && prior["commandKey"] != j.Command.CommandKey {
			t.Fatal("unbound renewal")
		}
		return key
	}}
	step := engine.CSVTermAlternatives(d)
	actions := step["alternatives"].([]Object)
	r := actions[0]["arguments"].(Object)
	if r["commandKey"] != key || r["rowAction"] != "PROPOSE" || analysis.Digest(r["csvPlan"]) != analysis.Digest(j.Command.Reading) || !strings.Contains(step["userMessage"].(string), "scaduta") {
		t.Fatal(step)
	}
}

func TestCSVLiveAlternatives(t *testing.T) {
	engine := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }}
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", Missing: []analysis.CSVTermUse{{Ordinal: 0}, {Ordinal: 1, Outcome: "REJECTED"}}}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), Terms: j, Items: []analysis.TableItem{{Ordinal: 1, Name: "codice", RemainingAttempts: 3}}}
	for _, key := range []bool{false, true} {
		if key {
			j.Reason = "NO_FIT_CANDIDATE"
			j.Index = 1
			j.Command.Reading.Key = []string{"codice"}
		}
		step := engine.CSVTermAlternatives(d)
		actions := step["alternatives"].([]Object)
		v := actions[0]["arguments"].(Object)["decisions"].([]Object)[0]
		if !strings.Contains(step["userMessage"].(string), "codice") || key && v["action"] != "REFORMULATE" || !key && (v["action"] != "EXCLUDE" || v["reason"] == "") {
			t.Fatal(step)
		}
	}
}

func classSearchReason(next Object) bool {
	options, _ := next["alternatives"].([]Object)
	for _, o := range options {
		args, _ := o["arguments"].(Object)
		choice, _ := args["rowClassChoice"].(Object)
		msg := o["userMessage"].(string)
		if choice["action"] == "ABSTAIN" && strings.Contains(msg, "meno sbagliata") && strings.Contains(msg, "reason") && !strings.Contains(msg, "semantic.search") && len(options) <= 4 {
			return true
		}
	}
	return false
}

func TestCSVClassSearchOffer(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting} {
		t.Setenv(key, "true")
	}
	engine := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }}
	draft := func(phase string, classes int) analysis.TableDraft {
		d := analysis.TableDraft{AnalysisID: strings.Repeat("c", 64), ReviewID: "review", Phase: phase, Revision: 2, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
		for _, name := range []string{"Serra", "Vivaio", "Orto", "Campo", "Bosco"}[:classes] {
			d.RowClass.Candidates = append(d.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: "urn:" + name, Published: json.RawMessage("null"), Definition: json.RawMessage(`{"text":"Definizione."}`)})
		}
		return d
	}
	chosen := func(items ...analysis.TableItem) analysis.TableDraft {
		d := draft("DRAFT", 1)
		d.RowClass.ClassRef, d.RowClass.State, d.Items = "urn:Serra", "SELECT", items
		return d
	}
	published := analysis.TableItem{Name: "nome", Disposition: analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:p", SemanticVersion: "1", RevisionID: uuid.NewString()}}}
	open := analysis.TableItem{Ordinal: 1, Name: "altro", RemainingAttempts: 3, Disposition: analysis.TableDisposition{Kind: "OPEN"}}
	spent := open
	spent.RemainingAttempts = 0
	for _, on := range []bool{true, false} {
		t.Setenv(manifest.CSVMissingTermsSetting, map[bool]string{true: "true", false: "false"}[on])
		for _, phase := range []string{"CLASS_CHOICE", "DRAFT"} {
			for n := range 6 {
				next := engine.CSVDecision(draft(phase, n))
				if got := classSearchReason(next); got != on {
					t.Errorf("%s with %d classes, enabled %t: offered %t", phase, n, on, got)
				}
				if on && strings.Contains(next["userMessage"].(string), "ne elenca altre") != (n > 3) {
					t.Errorf("%s with %d classes: %s", phase, n, next["userMessage"])
				}
			}
		}
		for name, d := range map[string]analysis.TableDraft{"plan": chosen(published, open), "search": chosen(open), "exhausted": chosen(spent)} {
			for _, state := range []string{"", "CHANGES_REQUESTED", "BLOCKED", "STALE", analysis.CSVRefused} {
				d.CSVState = state
				if got := classSearchReason(engine.CSVDecision(d)); got != on {
					t.Errorf("%s %q, enabled %t: offered %t", name, state, on, got)
				}
			}
			// The server refuses the search while the plan or its terms are under review.
			for _, state := range []string{analysis.CSVPrepared, "VERIFYING", "IN_REVIEW", "APPROVED"} {
				d.CSVState = state
				if d.CSVClassSearch() || classSearchReason(engine.CSVDecision(d)) {
					t.Errorf("%s offered in %s", name, state)
				}
			}
			d.CSVState, d.Terms = "", &analysis.CSVTerms{Stage: "REVIEW"}
			if d.CSVClassSearch() || classSearchReason(engine.CSVDecision(d)) {
				t.Error(name, "offered during term review")
			}
			d.Terms = &analysis.CSVTerms{Stage: "CHANGE"}
			if d.CSVClassSearch() != on {
				t.Error(name, "wrong offer after a refused term")
			}
		}
		for _, key := range []analysis.CSVKeyPropertyError{{}, {OtherClass: "urn:Vivaio"}, {Search: analysis.CSVSearchSummary{HasProperty: true}}} {
			key.ClassSearch = on
			if got := classSearchReason(engine.CSVKeyDecision(analysis.CSVCommand{}, &key, false)); got != on {
				t.Errorf("key decision %+v: offered %t", key, got)
			}
		}
	}
	// The published-only flow has no search to promise, before or after a
	// postponement. It leaves the practice to a person.
	for _, phase := range []string{"CLASS_CHOICE", "DRAFT"} {
		for n := 1; n <= 5; n++ {
			d := draft(phase, 0)
			for i := range n {
				p := analysis.PublishedMatch{SemanticID: "urn:c" + string(rune('a'+i)), SemanticVersion: "1", RevisionID: uuid.NewString()}
				d.RowClass.Candidates = append(d.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: p.SemanticID, Publication: &p})
			}
			next := engine.CSVDecision(d)
			options := next["alternatives"].([]Object)
			last := options[len(options)-1]
			if len(options) != min(n, 3)+1 || last["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(last["userMessage"].(string), "chiusura") || !strings.Contains(next["userMessage"].(string), "senza cercarne altre") || strings.Contains(next["userMessage"].(string), "ne elenca altre") != (n > 3) {
				t.Fatal(phase, n, next)
			}
		}
	}
}

func TestCSVLocalTermRefused(t *testing.T) {
	e := Engine{CommandKey: func(string, Object, Object, Object) string { return "dac047ab-7213-4679-9503-d43d8913dc55" }, Valid: func(string, Object) bool { return true }}
	next := e.CSVColumnRefused(analysis.TableDraft{AnalysisID: "a", ReviewID: "b", Revision: 3}, 2, analysis.ErrCSVLocalTerm.Error())
	raw, _ := json.Marshal(next)
	if msg, _ := next["userMessage"].(string); len([]rune(msg)) > 400 || !strings.Contains(msg, "termine nuovo") || !strings.Contains(string(raw), `"ordinal":2`) || !strings.Contains(string(raw), "EXCLUDE") || strings.Contains(string(raw), `"PROPOSE"`) {
		t.Fatal(string(raw))
	}
}

// A name without an exact class must lead somewhere else than the same search,
// and two classes with one definition must stay distinguishable.
func TestCSVClassHintSaysWhatToDo(t *testing.T) {
	for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting} {
		t.Setenv(key, "true")
	}
	engine := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }}
	long := "urn:" + strings.Repeat("x", 480) + ":"
	for _, classes := range [][]string{nil, {"urn:uno:Farmacia", "urn:due:Farmacia", "urn:Via"}, {long + "a", long + "b", "urn:c", "urn:d"}} {
		for _, hint := range []string{"", "Farmacia", strings.Repeat("è", 80), strings.Repeat("a", manifest.CSVClassReasonBytes)} {
			for _, exact := range []bool{false, true} {
				d := analysis.TableDraft{AnalysisID: strings.Repeat("c", 64), ReviewID: "review", Phase: "CLASS_CHOICE", Revision: 2, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
				d.RowClass.Hint, d.RowClass.HintExact = hint, exact
				for n, ref := range classes {
					text := strings.Repeat("Luogo di vendita. ", 20)
					if n > 1 {
						text = ref
					}
					definition, _ := json.Marshal(Object{"text": text})
					d.RowClass.Candidates = append(d.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: ref, Published: json.RawMessage("null"), Definition: definition})
				}
				for _, next := range []Object{engine.CSVDecision(d), engine.CSVClassRefused(d, analysis.ErrCSVClassRepeated.Error())} {
					msg := next["userMessage"].(string)
					if (next["reasonCode"] == "TABLE_ROW_CLASS_REQUIRED") != (msg != "" && !strings.Contains(msg, "Ho già cercato")) || len([]rune(msg)) > 400 || !classSearchReason(next) {
						t.Fatal(msg)
					}
					told := strings.Contains(msg, "OntoPiA")
					if want := !exact && hint != "" && !strings.Contains(msg, "Ho già cercato"); told != want {
						t.Fatal(hint, exact, msg)
					}
					for _, o := range next["alternatives"].([]Object) {
						if len([]rune(o["userMessage"].(string))) > 400 {
							t.Fatal("label too long")
						}
					}
				}
				if len(classes) > 0 {
					options := engine.CSVDecision(d)["alternatives"].([]Object)
					a, b := options[0]["userMessage"].(string), options[1]["userMessage"].(string)
					if a == b || !strings.Contains(a, classes[0][len(classes[0])-5:]) || strings.Contains(options[2]["userMessage"].(string), "(") {
						t.Fatal("same label", a, b)
					}
				}
			}
		}
	}
}
