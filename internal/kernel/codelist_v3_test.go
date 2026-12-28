package kernel

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"strings"
	"testing"
)

func TestCodelistV3Chat357(t *testing.T) {
	enableCodelist255(t)
	t.Setenv(manifest.CodelistV3Setting, "true")
	d := vocabularyDraft(t)
	d.RowClass.Pipeline = &analysis.CSVPipeline{Stage: 8}
	list := d.Items[0].Disposition.Preferred.Codelist
	list.Automatic, list.Proposal = true, nil
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	message := func(profile string) string {
		d.Start.CSV.Pin.Extensions = []string{profile}
		msg, _ := e.CSVDecision(d)["userMessage"].(string)
		return msg
	}
	if msg := message("ouf.codelist.v3"); strings.Count(msg, "?") != 1 || msg != message("ouf.codelist.v2") {
		t.Fatal(msg)
	}
	counts := codelistv2.CountsV3{Total: 2, Positive: 1, Doubt: 1}
	summary := analysis.CodelistSummary{Contract: codelistv2.ContractV3, Status: "VERIFIED_PARTIAL", ThreeClasses: codelistv2.SummaryV3{Rows: counts, Distinct: counts, Meaning: "PRIVATE"}}
	raw, _ := json.Marshal(chatSummary(summary))
	if strings.Contains(string(raw), "PRIVATE") || strings.Count(string(raw), "\"doubt\":1") != 2 || !strings.Contains(string(raw), "non bloccano") {
		t.Fatal(string(raw))
	}
}
