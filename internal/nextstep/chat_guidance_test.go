package nextstep

import (
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestLinkedSearchGuidance(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Reason: "NO_FIT_CANDIDATE", Index: 2}
	j.Command.ExpectedRevision = 1
	j.Command.Reading = analysis.CSVReading{Fields: map[string]analysis.CSVField{"x": {Node: "n"}}, Nodes: []byte(`[{"id":"n","parent":"record","path":[{"classIri":"https://example.org/A"},{"classIri":"https://example.org/B"}]}]`)}
	d := analysis.TableDraft{RowClass: analysis.TableRowClass{ClassRef: "urn:test:root"}, AnalysisID: strings.Repeat("a", 64), ReviewID: "11111111-1111-4111-8111-111111111111", Revision: 1, Terms: j, Items: []analysis.TableItem{{Name: "x", Ordinal: 2, RemainingAttempts: 1, SearchedIntents: []string{"x", "y"}}}}
	step := e.csvMissingProperties(d)
	o := step["alternatives"].([]Object)[0]
	if !strings.Contains(step["userMessage"].(string), "https://example.org/B") || !strings.Contains(o["userMessage"].(string), "nome") || o["arguments"].(Object)["decisions"].([]Object)[0]["action"] != "REFORMULATE" {
		t.Fatal(step)
	}
	dec := o["arguments"].(Object)["decisions"].([]Object)[0]
	if dec["intent"] != "nome" || dec["ordinal"] != 2 {
		t.Fatal(dec)
	}
	d.Items[0].SearchedIntents = append(d.Items[0].SearchedIntents, "NOME")
	if next := e.csvMissingProperties(d); strings.Contains(next["userMessage"].(string), "«nome»") {
		t.Fatal(next)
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
