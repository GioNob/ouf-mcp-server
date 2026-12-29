package nextstep

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Voce 115: an approved single proposal is published by the person in the
// THS. The chat gives the link and waits; it never says that publishing is
// already under way.
func TestApprovedProposalAsksThePersonToPublish(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	var c manifest.Capability
	for _, candidate := range m.Capabilities {
		if candidate.ToolName == "semantic.proposal.read" {
			c = candidate
		}
	}
	var issued manifest.Rule
	e := Engine{Errors: m.NextErrors, Valid: func(string, Object) bool { return true },
		Issue: func(r manifest.Rule, args, obs Object) Object {
			issued = r
			return (WaitRef{Read: r.Tool, Args: args, Reason: r.Reason, Decision: r.Decision, URL: "https://ths.invalid/review"}).Next("token")
		}}
	next := e.Evaluate(c, m.NextPolicies[c.NextPolicy], Object{"commandKey": "k"}, Object{"state": "APPROVED", "commandKey": "k", "version": "1"}, false)
	message, _ := next["userMessage"].(string)
	human, _ := next["human"].(Object)
	if issued.Reason != manifest.PracticeProposalPublication || next["action"] != "WAIT_FOR_HUMAN" || human["reviewUrl"] == nil ||
		!strings.Contains(message, "Pubblica") || strings.Contains(message, "in corso") {
		t.Fatal("the person must publish an approved proposal in the THS", next)
	}
}

func TestEmptyPublicationPageHasContinuation(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	e := Engine{Valid: func(string, Object) bool { return true }}
	for _, c := range m.Capabilities {
		if c.ToolName != "urban.object.search" && c.ToolName != "semantic.search" {
			continue
		}
		in := Object{"type": "fixture", "publicationRef": "pub", "practiceRef": "practice"}
		obs := Object{"outcome": "NO_OBJECTS", "items": []any{}, "publicationRef": "pub", "nextCursor": "page2"}
		if c.ToolName == "semantic.search" {
			in = Object{"q": "term"}
			obs = Object{"items": []any{}, "nextCursor": "page2"}
		}
		n := e.Evaluate(c, m.NextPolicies[c.NextPolicy], in, obs, false)
		if n["action"] != "CALL_TOOL" && !strings.Contains(strings.ToLower(n["userMessage"].(string)), "incomplet") {
			t.Error(c.ToolName, n)
		}
		if n["action"] == "CALL_TOOL" && (n["tool"] != c.ToolName || n["arguments"].(Object)["cursor"] != "page2") {
			t.Error(c.ToolName, n)
		}
	}
}

func TestPublicationLowerBound(t *testing.T) {
	t.Setenv(manifest.CSVPublicLinksSetting, "true")
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	for _, name := range []string{"urban.object.search", "urban.object.related_search"} {
		obs := Object{"publicationRef": "pub", "state": "VISIBLE", "count": json.Number("18"), "unit": "LINKS", "truncated": true}
		n := (Engine{}).Evaluate(manifest.Capability{ToolName: name}, manifest.Policy{}, Object{"canonicalType": "t", "publicationRef": "pub"}, obs, false)
		if !strings.Contains(n["userMessage"].(string), "almeno 18") {
			t.Error(name, n)
		}
	}
}

func TestStoppedTargetMessages(t *testing.T) {
	for reason, msg := range map[string]string{
		"INCOMPATIBLE":        "Il significato scelto non è compatibile. Scegli un altro significato nella pagina delle colonne.",
		"VERIFICATION_FAILED": "Non ho potuto verificare i significati. Controlla la pratica e i permessi nella pagina delle colonne.",
		"CATALOG_CHANGED":     "Il catalogo è cambiato. Ricontrolla le scelte nella pagina delle colonne."} {
		_, n := (Engine{}).CSVNext("", analysis.CSVPin{}, analysis.CSVRevision{State: "IN_REVIEW", TargetStop: reason}, time.Now().Add(time.Hour))
		if n["userMessage"] != msg || n["actor"] != "HUMAN_THS" {
			t.Error(reason, n)
		}
	}
}

func TestReplacementCardWaitAndLink(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ths.invalid")
	link := "https://ths.invalid/trusted-human/onboarding/?challenge=1587c452-3ad1-49c7-8cb1-111111111111"
	e := serviceWaitEngine(t, time.Now())
	e.Valid = func(string, Object) bool { return true }
	e.Issue = func(r manifest.Rule, args, obs Object) Object {
		return (WaitRef{Read: r.Tool, Args: args, Reason: r.Reason, Decision: r.Decision, URL: obs["reviewUrl"].(string)}).Next("token")
	}
	end := time.Now().Add(time.Hour)
	r := analysis.CSVRevision{State: "IN_REVIEW", TargetStop: "CATALOG_CHANGED", Due: time.Now().Add(time.Minute)}
	if _, n := e.CSVNext("batch", analysis.CSVPin{}, r, end); n["action"] != "POLL" && n["tool"] != "ouf.wait" {
		t.Error("attesa", n)
	}
	r.Due, r.ReviewURL, r.ReviewEnd = time.Time{}, link, end
	_, n := e.CSVNext("batch", analysis.CSVPin{}, r, end)
	human, _ := n["human"].(Object)
	if n["action"] != "WAIT_FOR_HUMAN" || human["reviewUrl"] != link || !strings.Contains(n["userMessage"].(string), "Il catalogo è cambiato. Ricontrolla le scelte nella pagina delle colonne.") {
		t.Error("scheda", n)
	}
}
