package kernel

import (
	"bytes"
	"encoding/json"
	"log"
	"log/slog"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestMeaningTargetCellPrivacy(t *testing.T) {
	const cell = "CELLA_SENTINELLA_PRIVATA"
	var logs bytes.Buffer
	before := log.Writer()
	prior := slog.Default()
	log.SetOutput(&logs)
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer func() { slog.SetDefault(prior); log.SetOutput(before) }()
	values := []any{map[string]any{"notation": cell, "label": cell, "frequency": 8731}}
	body := map[string]any{"meaningTargets": map[string]any{"columns": values}, "meaningOffers": values, "meaningRefresh": values, "reviewFeedback": values, "meaningChange": values}
	raw, _ := json.Marshal(body)
	projected := projectCSVOnboarding(raw)
	page := map[string]any{"nested": body}
	projectChatPage(page, false)
	cached, _ := json.Marshal(page)
	d := analysis.TableDraft{Start: analysis.BatchStart{CSV: &analysis.CSVBinding{MeaningReview: true}}}
	sample, _ := json.Marshal(cell)
	d.Items = []analysis.TableItem{{Examples: []json.RawMessage{sample}}}
	draft, _ := json.Marshal(projectTableDraft(d))
	for _, result := range [][]byte{draft, projected, cached, logs.Bytes()} {
		if bytes.Contains(result, []byte(cell)) || bytes.Contains(result, []byte("8731")) || bytes.Contains(result, []byte("meaningTargets")) {
			t.Fatal("exposed cell data")
		}
	}
}

func TestCSVMeaningReviewProjection(t *testing.T) {
	raw := []byte(`{"reviewRenewal":{"requestId":"hidden"},"meaningReview":{"total":9,"confirmed":4,"settled":false,"columns":[{"optionId":"hidden"}]},"meaningChange":{"basis":"hidden"},"meaningOffers":"hidden","meaningRefresh":{"basis":"hidden"},"reviewFeedback":[{"comment":"hidden"}]}`)
	got := string(projectCSVOnboarding(raw))
	if got != `{"meaningReview":{"total":9,"confirmed":4,"settled":false}}` {
		t.Fatal("private review leaked or counts lost")
	}
	refused := string(projectCSVOnboarding([]byte(`{"state":"BLOCKED","vocabularyRefusal":{"revision":2,"basisHash":"hidden","columns":[1,4]},"reviewFeedback":[{"comment":"kept"}]}`)))
	if refused != `{"reviewFeedback":[{"comment":"kept"}],"state":"BLOCKED"}` {
		t.Fatal("private refusal leaked or feedback lost", refused)
	}
	var cached map[string]any
	if json.Unmarshal(raw, &cached) != nil {
		t.Fatal("fixture")
	}
	page := map[string]any{"nested": cached}
	projectChatPage(page, false)
	out, _ := json.Marshal(page)
	if strings.Contains(string(out), "hidden") || !strings.Contains(string(out), got) {
		t.Fatal("cached review")
	}
	d := analysis.TableDraft{Start: analysis.BatchStart{CSV: &analysis.CSVBinding{MeaningReview: true}}}
	item := analysis.TableItem{Examples: []json.RawMessage{json.RawMessage(`"hidden"`)}, Disposition: analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired, Reason: "hidden"}}
	d.Items = []analysis.TableItem{item}
	b, _ := json.Marshal(projectTableDraft(d))
	if strings.Contains(string(b), "hidden") || strings.Contains(string(b), analysis.CSVMeaningRequired) {
		t.Fatal("draft exposure")
	}
}
