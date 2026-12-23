package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestCSVMeaningReviewProjection(t *testing.T) {
	raw := []byte(`{"meaningReview":{"total":9,"confirmed":4,"settled":false,"columns":[{"optionId":"hidden"}]},"meaningChange":{"basis":"hidden"},"meaningOffers":"hidden","meaningRefresh":{"basis":"hidden"},"reviewFeedback":[{"comment":"hidden"}]}`)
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
