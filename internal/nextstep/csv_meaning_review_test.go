package nextstep

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCSVMeaningReviewPinnedDraft(t *testing.T) {
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "false")
	var binding analysis.CSVBinding
	if err := json.Unmarshal([]byte(`{"meaningReview":true}`), &binding); err != nil {
		t.Fatal(err)
	}
	d := analysis.TableDraft{Phase: "DRAFT", Items: []analysis.TableItem{{Disposition: analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired}}}}
	d.Start.CSV = &binding
	d.RowClass.ClassRef = "urn:fixture:Row"
	step := csvTestEngine(t).CSVDecision(d)
	raw, _ := json.Marshal(step)
	if step["reasonCode"] != "CSV_PLAN_REQUIRED" || strings.Contains(string(raw), "ADOPT") || strings.Contains(string(raw), analysis.CSVMeaningRequired) {
		t.Fatalf("expected only row and key clarification, got %v", step["reasonCode"])
	}
}

func TestCSVMeaningReviewChat(t *testing.T) {
	e := csvTestEngine(t)
	e.Signer, _ = NewSigner(make([]byte, 32))
	e.Binding = []byte("fixture")
	const link = "https://review.invalid/card"
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	e.Issue = func(_ manifest.Rule, _ Object, _ Object) Object {
		return Object{"action": "WAIT_FOR_HUMAN", "human": Object{"reviewUrl": link}}
	}
	end := time.Now().Add(time.Hour)
	r := analysis.CSVRevision{MeaningOffers: &analysis.CSVMeaningOffers{}, MeaningReview: &analysis.CSVMeaningProgress{Total: 9}, State: "IN_REVIEW", ReviewURL: link, ReviewEnd: end}
	for _, check := range []struct {
		state, want string
		count       int
	}{{"IN_REVIEW", "scheda è pronta", 0}, {"IN_REVIEW", "Approva il caricamento", 0}, {"IN_REVIEW", "4 colonne su 9", 4}, {"VERIFYING", "verificando", 0}} {
		r.State = check.state
		r.MeaningReview.Confirmed = check.count
		_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, end)
		msg, _ := step["userMessage"].(string)
		if !strings.Contains(msg, check.want) || strings.Contains(msg, strings.Repeat("a", 64)) || check.state == "IN_REVIEW" && !strings.Contains(msg, link) {
			t.Fatal("missing or unsafe message", check.state)
		}
	}
	if err := json.Unmarshal([]byte(`{"Meaning":{"OriginRevision":1}}`), &r); err != nil {
		t.Fatal(err)
	}
	_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, end)
	if step["userMessage"] != "La scheda è cambiata e la sto riverificando. Le tue scelte ancora valide restano." {
		t.Fatal(step["userMessage"])
	}
	r.State = "IN_REVIEW"
	_, step = e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, end)
	if !strings.Contains(step["userMessage"].(string), "scheda è pronta") {
		t.Fatal(step["userMessage"])
	}
}

func TestCSVMeaningUnrecognizedVocabulary(t *testing.T) {
	e := csvTestEngine(t)
	r := analysis.CSVRevision{MeaningOffers: &analysis.CSVMeaningOffers{}, MeaningReview: &analysis.CSVMeaningProgress{Total: 2}, State: analysis.CSVRefused}
	for reason, want := range map[string]bool{"INCOMPATIBLE": true, "STALE": false} {
		s := analysis.CodelistSummary{Contract: codelistv2.ContractV3, Field: "sede", Status: "ABSTAINED"}
		s.ThreeClasses.Status, s.ThreeClasses.Reason = s.Status, reason
		r.CodelistSummaries = []analysis.CodelistSummary{s}
		station, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		msg, _ := step["userMessage"].(string)
		if station != "PROPOSE" || step["action"] == "BLOCKED" || strings.Contains(msg, "non riconosce i valori della colonna sede") != want {
			t.Fatal(reason, station, msg)
		}
	}
}

// One message names every refused column within the limit of the contract.
func TestCSVMeaningEveryUnrecognizedColumn(t *testing.T) {
	message := func(names ...string) string {
		e := csvTestEngine(t)
		var leaves []Object
		var columns []int
		for n, name := range names {
			leaves, columns = append(leaves, Object{"field": name}), append(columns, n)
		}
		basis, _ := json.Marshal(Object{"plan": Object{"leaves": leaves}})
		r := analysis.CSVRevision{MeaningOffers: &analysis.CSVMeaningOffers{}, MeaningReview: &analysis.CSVMeaningProgress{Total: 2}, State: analysis.CSVRefused, Basis: basis, UnrecognizedColumns: columns}
		station, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		msg, _ := step["userMessage"].(string)
		if station != "PROPOSE" || step["action"] == "BLOCKED" || utf8.RuneCountInString(msg) > 400 || !strings.HasSuffix(msg, "Preparo la scheda con le altre proposte.") {
			t.Fatal(station, utf8.RuneCountInString(msg), msg)
		}
		return msg
	}
	if msg := message("sede", "stato", "categoria"); !strings.Contains(msg, "delle colonne «sede», «stato», «categoria».") {
		t.Fatal(msg)
	}
	var names []string
	for n := range 60 {
		names = append(names, fmt.Sprintf("%02d denominazione molto lunga della colonna", n))
	}
	msg := message(names...)
	if named := strings.Count(msg, "«"); named < 5 || !strings.Contains(msg, fmt.Sprintf(" e altre %d.", len(names)-named)) {
		t.Fatal(msg)
	}
	message(strings.Repeat("è", 900))
	message(strings.Repeat("è", 900), strings.Repeat("ò", 900))
}

func TestCSVRefreshRefusal(t *testing.T) {
	r := analysis.CSVRevision{State: analysis.CSVRefused, Delivery: analysis.DeliveryRefused, RefreshedBy: "request", Reasons: []string{analysis.CSVTermUnverifiable}, MeaningOffers: &analysis.CSVMeaningOffers{}, MeaningReview: &analysis.CSVMeaningProgress{Total: 2}}
	station, step := csvTestEngine(t).CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	msg, _ := step["userMessage"].(string)
	if station != "PROPOSE" || step["action"] == "POLL" || step["action"] == "BLOCKED" || !strings.Contains(msg, "catalogo") {
		t.Fatal(station, step)
	}
}
