package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVTurn780(t *testing.T) {
	e := csvTestEngine(t)
	now := time.Now()
	end := now.Add(time.Hour)
	const link = "https://review.invalid/card"
	e.Valid = func(string, Object) bool { return true }
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	signer, _ := NewSigner(make([]byte, 32))
	e.Signer, e.Binding = signer, []byte("persona")
	e.Issue = func(r manifest.Rule, args, obs Object) Object {
		return signer.Issue([]byte("persona"), r, args, obs, OwnerLink(link, end.Format(time.RFC3339Nano), now), now)
	}
	for state := range csvMessages {
		_, n := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, analysis.CSVRevision{State: state, ReviewURL: link, ReviewEnd: end, BasisHash: "sha256:" + analysis.Digest("basis"), Reasons: []string{"ROW_SIZE"}}, time.Now().Add(time.Hour))
		FitMessages(n)
		Guide(n)
		msg, _ := n["userMessage"].(string)
		_, last, _ := strings.Cut(msg, "\nAdesso: ")
		if strings.Count(msg, "Adesso:") != 1 || strings.Contains(last, "\n") || !(last == "aspetta, ti scrivo io qui" || last == "hai finito" || strings.HasPrefix(last, "rispondi qui a ") || strings.HasPrefix(last, "apri il link, fai ") && strings.HasSuffix(last, "poi torna qui e scrivi «fatto»")) {
			t.Errorf("%s: %s", state, msg)
		}
		if state == "RUNNING" && last != "aspetta, ti scrivo io qui" || state == "IN_REVIEW" && !strings.HasPrefix(last, "apri il link, fai ") {
			t.Error(state, msg)
		}
		if state == "BLOCKED" && !strings.Contains(msg, "grande") {
			t.Error("missing cause", msg)
		}
	}
}

func TestCSVProvisional780(t *testing.T) {
	k := &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Entered: 58, Rows: 61}}, Identical: 2, Groups: 1}
	_, n := csvTestEngine(t).CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, analysis.CSVRevision{State: analysis.CSVRefused, KeyAgain: true, KeyReturn: k}, time.Now().Add(time.Hour))
	if !strings.Contains(n["userMessage"].(string), "più una se confermi le copie identiche") {
		t.Error(n["userMessage"])
	}
}

func TestLinkedSearchGuidance(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Reason: "NO_FIT_CANDIDATE", Index: 2}
	j.Command.ExpectedRevision = 1
	j.Command.Reading = analysis.CSVReading{Fields: map[string]analysis.CSVField{"x": {Node: "n"}}, Nodes: []byte(`[{"id":"n","parent":"record","path":[{"classIri":"https://example.org/A"},{"classIri":"https://example.org/B"}]}]`)}
	d := analysis.TableDraft{RowClass: analysis.TableRowClass{ClassRef: "urn:test:root"}, AnalysisID: strings.Repeat("a", 64), ReviewID: "11111111-1111-4111-8111-111111111111", Revision: 1, Terms: j, Items: []analysis.TableItem{{Name: "x", Ordinal: 2, RemainingAttempts: 1, SearchedIntents: []string{"x", "y"}}}}
	step := e.csvMissingProperties(d)
	o := step["alternatives"].([]Object)[0]
	if msg := step["userMessage"].(string); !strings.Contains(msg, "oggetto collegato") || strings.Contains(msg, "example.org") {
		t.Fatal(step)
	}
	dec := o["arguments"].(Object)["decisions"].([]Object)[0]
	if dec["intent"] != nil || dec["ordinal"] != 2 || dec["action"] != "REFORMULATE" {
		t.Fatal(dec)
	}
	d.Revision++
	if d.LinkedSearchClass("x") != "" {
		t.Fatal("obsolete plan")
	}
	d.Revision--
	d.Items[0].RemainingAttempts = 0
	if strings.Contains(e.csvMissingProperties(d)["userMessage"].(string), "https://example.org/B") {
		t.Fatal("exhausted")
	}
}

func TestAutomaticRecoveryMessage(t *testing.T) {
	e := csvTestEngine(t)
	now := time.Now()
	e.Signer, _ = NewSigner(make([]byte, 32))
	e.Binding = []byte("fixture")
	for _, state := range []string{"HELD", "VISIBLE", "STALE", "BLOCKED"} {
		r := analysis.CSVRevision{State: state, Started: now, Due: now.Add(time.Minute)}
		_, s := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, now.Add(time.Hour))
		msg := s["userMessage"].(string)
		if s["action"] != "POLL" || strings.Contains(msg, "problemi") || strings.Contains(msg, "non è più valida") || strings.Contains(msg, "operatore") || strings.Contains(msg, "non riesco") {
			t.Fatal(s)
		}
	}
}

func TestLongPickerMessage(t *testing.T) {
	link := "https://example.org/" + strings.Repeat("q", 330)
	n := (WaitRef{URL: link, Decision: "CHOOSE_FILE"}).Next("signed")
	if !strings.Contains(n["userMessage"].(string), link) || len([]rune(n["userMessage"].(string))) > 400 {
		t.Fatal(n)
	}
}

func TestCSVCopiesReview780(t *testing.T) {
	state := analysis.ReadCSVPracticeState([]byte(`{"workflowState":"IN_REVIEW","rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":61,"held":3,"entered":58,"identicalCopies":0,"notRecords":0,"excluded":0,"questionCount":1,"questions":[{"key":["id"],"code":"IDENTICAL_ROWS","answeredIn":"PAGE","rows":2,"groups":1,"yes":{"effect":"ONE_ROW_PER_GROUP","entered":59},"no":{"effect":"ALL_HELD","entered":58}}]}}`))
	if msg := csvHeldRows(state.ReviewRows); !strings.Contains(msg, "più una se confermi le copie identiche") {
		t.Error(msg)
	}
}
