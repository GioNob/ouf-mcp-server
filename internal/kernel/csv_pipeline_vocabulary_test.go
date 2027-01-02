package kernel

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

func TestD181CollectiveVocabularyChat(t *testing.T) {
	enableCodelist255(t)
	d := vocabularyDraft(t)
	d.RowClass.Pipeline = &analysis.CSVPipeline{Stage: 8}
	item := &d.Items[0]
	c := item.Disposition.Preferred
	c.Codelist.Schemes = c.Codelist.Schemes[:1]
	c.BindingHash = "SECRET"
	c.AssessmentBinding.ProfileDigest = "SECRET"
	c.Path = []string{"urn:link", c.TermRef}
	c.Terms = []analysis.CSVTerm{{BindingHash: "SECRET"}}
	item.EvidenceRefs = []string{"SECRET"}
	item.Disposition.ReasonCode = analysis.CSVMeaningRequired
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	step := e.CSVDecision(d)
	if step["reasonCode"] != analysis.CSVMeaningRequired {
		t.Fatal(step)
	}
	check := func() {
		t.Helper()
		raw, _ := json.Marshal([]any{tableBody(d), projectTableItem(d, *item), step})
		for _, bad := range []string{"SECRET", "NOTATION", "rangeIri", "schemeIri", "csvPlan.fields", "bindingHash", "profileDigest", "quale elenco"} {
			if strings.Contains(string(raw), bad) {
				t.Errorf("exposed %s", bad)
			}
		}
		if !strings.Contains(string(raw), "da verificare") {
			t.Error("missing provisional status")
		}
		var page []any
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatal(err)
		}
		chatProjection(page)
		again, _ := json.Marshal(page[0])
		if strings.Contains(string(again), "SECRET") || !strings.Contains(string(again), "da verificare") {
			t.Error("unsafe or missing status on projected page")
		}
	}
	check()
	item.Disposition.ReasonCode = analysis.CSVMeaningChosen
	step = e.CSVDecision(d)
	if step["reasonCode"] != "CSV_PLAN_REQUIRED" {
		t.Fatal(step)
	}
	check()
	if c.Codelist == nil || c.BindingHash != "SECRET" {
		t.Error("mutated checkpoint")
	}
	item.Disposition = analysis.TableDisposition{Kind: "EXCLUDE", ReasonCode: analysis.ErrCSVVocabulary.Error(), Reason: "SECRET"}
	excluded := chatTableItem(projectTableItem(d, *item))
	if excluded.Disposition.Reason != "Vocabolario non disponibile." {
		t.Fatal("missing exclusion reason")
	}
}
