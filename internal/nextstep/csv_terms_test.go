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
	if len(choices) != 3 || !strings.Contains(choices[0]["userMessage"].(string), "Definizione di Serra") || !strings.Contains(choices[0]["userMessage"].(string), "approvazione") {
		t.Fatal(choices)
	}
	j := &analysis.CSVTerms{Stage: "REVIEW", BatchID: batch, ChallengeEnd: end, BatchNumber: 1, Remaining: 1, Limit: 100}
	r := analysis.CSVRevision{Terms: j, State: "CSV_TERMS", BasisHash: "sha256:" + analysis.Digest(batch)}
	_, step := engine.CSVNext(id, analysis.CSVPin{}, r, end)
	if step["action"] != "WAIT_FOR_HUMAN" || step["tool"] != "ouf.wait" || !strings.Contains(step["userMessage"].(string), "1 di 2") {
		t.Fatal(step)
	}
	token := step["arguments"].(Object)["waitRef"].(string)
	ref, err := signer.Open(token, binding)
	if err != nil || ref.Read != "source.analysis.read" || ref.Args["analysisId"] != id || ref.Args["view"] != "ROW_MODEL" || ref.LinkOwner != "onboarding" || ref.Version != r.BasisHash {
		t.Fatal(err, ref)
	}
	if _, err = signer.Open(token, []byte("altro")); err == nil {
		t.Fatal("cross principal")
	}
	// The next human decision belongs to the practice, after verification.
	pin := analysis.CSVPin{PracticeRef: uuid.NewString(), SourceID: "csv"}
	r = analysis.CSVRevision{State: "PASS", OwnerVersion: 9, BasisHash: "sha256:" + analysis.Digest("verified")}
	_, prepare := engine.CSVNext(id, pin, r, end)
	if prepare["tool"] != "source.onboarding.review.prepare" || prepare["arguments"].(Object)["onboardingVersionId"] != pin.PracticeRef {
		t.Fatal(prepare)
	}
	r.State, r.ReviewEnd, r.ReviewURL = "IN_REVIEW", end, "https://example.test/ths/practice"
	_, second := engine.CSVNext(id, pin, r, end)
	if second["action"] != "WAIT_FOR_HUMAN" || second["tool"] != "ouf.wait" {
		t.Fatal(second)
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
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), Terms: j, Items: []analysis.TableItem{{Ordinal: 1, Name: "codice"}}}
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
