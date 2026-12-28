package postgres

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

func TestCSVPostgresD181VocabularyRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	ctx, store, scope, sum, id, _, _, _ := csvDraftFixture(t, false, true)
	d, items, _, err := store.CSVSnapshot(ctx, scope, id, sum)
	if err != nil || len(items) != 3 {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(`{"Stage":8,"Columns":{"1":{"Stage":8,"Reached":5},"2":{"Stage":8,"Reached":7}},"Journal":{"CatalogChecks":19,"CatalogReads":31}}`), &d.RowClass.Pipeline); err != nil {
		t.Fatal(err)
	}
	const link = "urn:test:locatedAt"
	const prop = "urn:test:area"
	const class = "urn:test:Place"
	cmd := analysis.TableCommand{Key: uuid.NewString(), Revision: d.Revision + 1, Action: "decide"}
	for n, term := range []string{"urn:test:title", "urn:test:street", prop} {
		c := &analysis.TableCandidate{TermRef: term, Path: []string{term}, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), BindingHash: analysis.Digest(term)}}
		if n > 0 {
			c.Path = []string{link, term}
			c.Terms = []analysis.CSVTerm{{Role: "ROW_CLASS"}, {Role: "LINK", SemanticID: link}, {Role: "RANGE_CLASS", SemanticID: class}, {Role: "COLUMN", SemanticID: term, AssessRef: c.AssessRef, BindingHash: c.BindingHash}}
		}
		if n == 2 {
			scheme := analysis.CodelistScheme{RangeIri: "urn:test:Area", SchemeIri: "urn:test:areas", Label: "Zone"}
			proposal, _ := json.Marshal(map[string]any{"contract": "ouf.codelist.proposal.v1", "field": items[n].Name, "node": "place", "propertyIri": term, "rangeIri": scheme.RangeIri, "schemeIri": scheme.SchemeIri, "match": map[string]string{"criterion": "NOTATION"}, "normalization": map[string]string{"spaces": "PRESERVE", "case": "PRESERVE", "leadingZeros": "PRESERVE"}, "validity": map[string]string{"clock": "OBSERVED_AT"}, "dependsOn": []string{}})
			c.Codelist = &analysis.TableCodelist{Proposal: proposal, Schemes: []analysis.CodelistScheme{scheme}}
			raw, _ := json.Marshal(map[string]any{"code": "CODELIST_RESOLUTION_REQUIRED", "ordinal": n, "details": map[string]any{"propertyIri": term, "schemes": c.Codelist.Schemes, "truncated": false}})
			c.Evidence = []json.RawMessage{raw}
		}
		opt := analysis.CSVMeaningOption{TermRef: term, AssessRef: c.AssessRef, CSVMeaningText: analysis.CSVMeaningText{Label: items[n].Name}}
		v := analysis.TableDisposition{Kind: "CANDIDATE", Preferred: c, ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{opt}}
		if _, err = store.pool.Exec(ctx, `update ouf_mcp.analysis_table_item set disposition=$3 where analysis_id=$1 and ordinal=$2`, id, n, v); err != nil {
			t.Fatal(err)
		}
		cmd.Changes = append(cmd.Changes, analysis.TableChange{Ordinal: new(n), Action: "ADOPT", AssessRef: c.AssessRef, Reason: "Confermo il significato."})
	}
	if err = store.SaveCSVMeanings(ctx, scope, sum, d, nil); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		receipt, e := store.ApplyTableCommand(ctx, scope, id, "", sum, cmd, time.Now())
		if e != nil || len(receipt.Outcomes) != 3 {
			t.Fatal(e)
		}
		for _, o := range receipt.Outcomes {
			if o.Status != "RECORDED" {
				t.Fatal(o)
			}
		}
	}
	if e := store.SaveCSVMeanings(ctx, scope, sum, d, nil); !errors.Is(e, analysis.ErrConflict) {
		t.Fatal("stale worker", e)
	}
	head, after, _, e := store.CSVSnapshot(ctx, scope, id, sum)
	if e != nil || head.RowClass.Pipeline == nil || head.RowClass.Pipeline.Journal.CatalogChecks != 19 || head.RowClass.Pipeline.Journal.CatalogReads != 31 {
		t.Fatal("journal", e)
	}
	v := after[2].Disposition
	c := v.Preferred
	if v.ReasonCode != analysis.CSVMeaningChosen || c == nil || !slices.Equal(c.Path, []string{link, prop}) || len(c.Terms) != 4 || c.Terms[2].SemanticID != class || c.Terms[3].AssessRef != cmd.Changes[2].AssessRef || len(c.Evidence) != 1 || c.Codelist == nil || !c.Codelist.Hypothesis() {
		t.Fatal("lost conditional receipt after replay")
	}
}
