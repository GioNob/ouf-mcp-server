package kernel

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestPrivateObservation336(t *testing.T) {
	for _, key := range []any{nil, internalWaitReadKey{}, machineWaitReadKey{}} {
		ctx := context.Background()
		if key != nil {
			ctx = context.WithValue(ctx, key, true)
		}
		body := nextstep.Object{"basisHash": "PRIVATE"}
		projectVocabularyBasis(ctx, body)
		if (body["basisHash"] != nil) != (key != nil) {
			t.Fatal("lost wait binding or public digest")
		}
	}
}

func TestCodelistV2Chat336(t *testing.T) {
	enableCodelist255(t)
	t.Setenv(manifest.CodelistV2Setting, "true")
	d := vocabularyDraft(t)
	d.Start.CreatedAt = time.Date(2026, 3, 7, 0, 0, 0, 0, time.UTC)
	d.Start.CSV.Pin.Extensions = []string{"ouf.codelist.v2"}
	d.RowClass.Pipeline = &analysis.CSVPipeline{Stage: 8}
	list := d.Items[0].Disposition.Preferred.Codelist
	list.Automatic, list.Proposal = true, nil
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	for n, dates := range []string{`{}`, `{"inizio":{"type":"date"}}`, `{"inizio":{"type":"date"},"fine":{"type":"date"}}`} {
		d.Start.CSV.Source = json.RawMessage(`{"projection":{"header":["inizio","fine"],"columns":` + dates + `}}`)
		step := e.CSVDecision(d)
		msg, _ := step["userMessage"].(string)
		if strings.Count(msg, "?") != []int{1, 0, 1}[n] || !strings.Contains(msg, "Finiture") || !strings.Contains(msg, []string{"2026-03-07", "unica data", "fine"}[n]) {
			t.Error(msg)
		}
		raw, _ := json.Marshal([]any{tableBody(d), step})
		for _, bad := range []string{"SECRET", "schemeIri", "NOTATION", "urn:s", "quale elenco", "proposal.v1"} {
			if strings.Contains(string(raw), bad) {
				t.Error("exposed", bad)
			}
		}
	}
	d.Items[0].Disposition.ReasonCode = analysis.CSVMeaningRequired
	wire, _ := json.Marshal([]any{tableBody(d), e.CSVDecision(d)})
	if !strings.Contains(string(wire), "scelta-1") || strings.Contains(string(wire), "urn:a") || !strings.Contains(string(wire), "Finiture") {
		t.Fatal("meaning disclosure")
	}
	obj := nextstep.Object{"contract": "ouf.codelist.summary.v2", "meaning": "PRIVATE", "extra": "SECRET"}
	chatProjection(obj)
	if len(obj) > 0 || !nextstep.PrivateArguments(nextstep.Object{"placeholders": []any{"PRIVATE"}}) {
		t.Fatal("history")
	}
}
