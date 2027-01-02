package kernel

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func enableCodelist255(t *testing.T) {
	t.Helper()
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_ENABLED", "true")
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_V2_ENABLED", "true")
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "true")
}
func TestCodelistV34V35(t *testing.T) {
	enableCodelist255(t)
	const private = "ZZ_PRIVATE_173"
	sample := json.RawMessage(`"ZZ_PRIVATE_173"`)
	item := analysis.TableItem{Name: "f1", Examples: []json.RawMessage{sample}, EvidenceRefs: []string{private},
		Disposition: analysis.TableDisposition{Reason: private, Proposal: sample, Preferred: &analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Evidence: []json.RawMessage{sample}, Gaps: []json.RawMessage{sample}}}}}
	draft := analysis.TableDraft{Items: []analysis.TableItem{item}}
	obs := nextstep.Object{"columns": []any{nextstep.Object{"name": "f1", "distinctCount": 2, "enum": []any{private}, "distinctValuesCursor": private, "description": private}}, "observation": nextstep.Object{"status": "unresolved", "original": private, "value": private}, "counterexample": private}
	obs["history"] = nextstep.Object{"valueMaps": []any{private}, "readerProofs": private, "localMap": private, "model": nextstep.Object{"data": private}, "evidenceRefs": []any{private}, "disposition": nextstep.Object{"reason": private, "proposal": private, "preferred": nextstep.Object{"evidence": []any{private}}}}
	snapshot := &mcp.CallToolResult{StructuredContent: obs, Content: []mcp.Content{&mcp.TextContent{Text: private}}}
	projectCachedChat(snapshot)
	chatProjection(obs)
	wire, err := json.Marshal([]any{tableBody(draft), chatTableItem(item), obs, snapshot})
	if err != nil || strings.Contains(string(wire), private) || strings.Contains(string(wire), "distinctCount") {
		t.Fatal(string(wire), err)
	}
	if len(draft.Items[0].Disposition.Preferred.Evidence) != 1 {
		t.Fatal("checkpoint mutated")
	}
}

func TestCodelistCachedFragments(t *testing.T) {
	enableCodelist255(t)
	for _, key := range []string{"detail", "tableDetail"} {
		page := nextstep.Object{key: nextstep.Object{"field": "examples", "text": "PRIVATE_FRAGMENT"}, "nextCursor": "OLD_CURSOR"}
		result := &mcp.CallToolResult{StructuredContent: nextstep.Object{"observation": page}}
		projectCachedChat(result)
		wire, err := json.Marshal(result)
		if err != nil || strings.Contains(string(wire), "PRIVATE_FRAGMENT") || strings.Contains(string(wire), "OLD_CURSOR") {
			t.Errorf("%s: %s %v", key, wire, err)
		}
	}
}

func TestVocabularyChatProjection(t *testing.T) {
	enableCodelist255(t)
	d := vocabularyDraft(t)
	const definition = "Descrizione pubblica del termine"
	opt := &d.Items[0].Disposition.MeaningOptions[0]
	opt.Definition, opt.FromCatalog = definition, true
	d.Items[0].Disposition.Preferred.ReasonCodes = []string{"EXACT_LABEL", "SECRET"}
	page := tableBody(d)
	page["detail"] = "SECRET" // force a new structured copy
	result := localBatchResult(page, nil)
	projectCachedChat(result)
	projectCachedChat(result)
	body := ownerObject(result)
	projectChatPage(body, false)
	raw, err := json.Marshal(body)
	if err != nil || !strings.Contains(string(raw), definition) || !strings.Contains(string(raw), "EXACT_LABEL") ||
		strings.Contains(string(raw), "SECRET") || strings.Contains(string(raw), "fromCatalog") {
		t.Fatal("catalog definition or match reason lost, or private evidence leaked")
	}
	forged := nextstep.Object{"disposition": nextstep.Object{"meaningOptions": []any{
		nextstep.Object{"definition": "SECRET", "fromCatalog": true},
	}}}
	chatProjection(forged)
	if wire, err := json.Marshal(forged); err != nil || strings.Contains(string(wire), "SECRET") {
		t.Fatal("decoded input asserted catalog provenance")
	}

	// Published metadata survives both the structured and text projections.
	long := strings.Repeat("Fonte <è> & ", 250)
	term := nextstep.Object{"description": long, "definition": nextstep.Object{"text": long},
		"reason": long, "sources": []any{nextstep.Object{"source": long}}}
	want, _ := json.Marshal(term)
	term["detail"], term["sampleValues"] = "SECRET", []any{"SECRET"}
	input, _ := json.Marshal(term)
	text := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(input)}}}
	projectChatText(text)
	chatProjection(term)
	got, _ := json.Marshal(term)
	if string(got) != string(want) || text.Content[0].(*mcp.TextContent).Text != string(want) {
		t.Fatal("changed public vocabulary metadata or exposed private data")
	}
}

func TestCodelistCachedPlainText(t *testing.T) {
	enableCodelist255(t)
	result := &mcp.CallToolResult{StructuredContent: nextstep.Object{"count": 3}, Content: []mcp.Content{&mcp.TextContent{Text: "PRIVATE_TEXT"}}}
	projectCachedChat(result)
	if len(result.Content) != 1 || result.Content[0].(*mcp.TextContent).Text != `{"count":3}` {
		t.Fatal("cached text was not rebuilt")
	}
}

func TestChat255i(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	if len(s.tools) == 0 {
		t.Fatal("empty registry")
	}
	for _, raw := range []string{
		`{"Status":422,"Code":"INVALID_VALUE","Detail":"SECRET","mEsSaGe":"SECRET","Title":"SECRET","extra":"SECRET"}`,
		`{"status":422,"code":"SECRET","reasonCode":"SECRET","detail":"SECRET","future":"SECRET"}`,
		`{"items":[{"diagnostics":[{"actual":{"eRrOr":"SECRET","TITLE":"SECRET"}}],"nested":[{"MESSAGE":"SECRET","detail":"SECRET","code":"SECRET"}]}]}`,
	} {
		for name, tool := range s.tools {
			r := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: raw}}}
			wait := &mcp.CallToolResult{StructuredContent: nextstep.Object{"observation": ownerObject(r)}}
			projectCachedChat(wait)
			out := s.decorate(t.Context(), tool, nextstep.Object{}, r)
			for _, v := range []any{out.Content, out.StructuredContent, wait.Content, wait.StructuredContent} {
				b, err := json.Marshal(v)
				if err != nil || strings.Contains(string(b), "SECRET") {
					t.Errorf("%s leaked", name)
					break
				}
			}
		}
	}
}

func vocabularyDraft(t *testing.T) analysis.TableDraft {
	t.Helper()
	var item analysis.TableItem
	if err := json.Unmarshal([]byte(`{"name":"finitura","examples":["SECRET"],"disposition":{"kind":"CANDIDATE","reasonCode":"CSV_MEANING_CHOSEN","reason":"Confermo","preferred":{"termRef":"urn:p","assessRef":"urn:a","verdict":"FIT","evidence":[{"value":"SECRET"}],"codelist":{"schemes":[{"rangeIri":"urn:r","schemeIri":"urn:s","label":"Finiture"},{"rangeIri":"urn:r","schemeIri":"urn:t","label":"Materiali"}],"proposal":{"contract":"ouf.codelist.proposal.v1","field":"finitura","node":"record","propertyIri":"urn:p","rangeIri":"urn:r","schemeIri":"urn:s","match":{"criterion":"NOTATION"},"normalization":{"spaces":"PRESERVE","case":"PRESERVE","leadingZeros":"PRESERVE"},"validity":{"clock":"OBSERVED_AT"},"dependsOn":[]}}}}}`), &item); err != nil {
		t.Fatal(err)
	}
	item.Disposition.ReasonCode = analysis.CSVMeaningChosen
	item.Disposition.MeaningOptions = []analysis.CSVMeaningOption{{TermRef: "urn:p", AssessRef: "urn:a", CSVMeaningText: analysis.CSVMeaningText{Label: "Finitura"}}}
	return analysis.TableDraft{Phase: "DRAFT", RowClass: analysis.TableRowClass{ClassRef: "urn:root"}, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}, Items: []analysis.TableItem{item}}
}

func TestVocabularyChat(t *testing.T) {
	enableCodelist255(t)
	d := vocabularyDraft(t)
	item := d.Items[0]
	e := nextstep.Engine{CommandKey: func(string, nextstep.Object, nextstep.Object, nextstep.Object) string { return "key" }}
	step := e.CSVDecision(d)
	msg, _ := step["userMessage"].(string)
	if !strings.Contains(msg, "csvPlan.fields[finitura].codelist") || !strings.Contains(msg, "Materiali") || strings.Contains(msg, "SECRET") {
		t.Error(msg)
	}
	again := d
	again.CSVPlan = &analysis.CSVReading{Grain: "riga", Fields: map[string]analysis.CSVField{"finitura": {Codelist: item.Disposition.Preferred.Codelist.Proposal}}}
	if m, _ := e.CSVDecision(again)["userMessage"].(string); strings.Contains(m, "Copia") {
		t.Error("complete plan asked again", m)
	}
	pending := d
	pending.Items = []analysis.TableItem{item}
	pending.Items[0].Disposition.ReasonCode = analysis.CSVMeaningRequired
	packed, err := (&workflowServer{}).packTablePage(pending, 1, func(int) string { return "" }, func(analysis.TableDraft) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	later := d
	later.Items = nil
	later.CSVPrevious.Observe(d.Start.CSV, 0, item.Name, item.Disposition, 0)
	if e.CSVDecision(later)["userMessage"] != msg {
		t.Error("earlier page lost")
	}
	for _, v := range []any{tableBody(packed), tableBody(d), projectTableItem(d, item), nextstep.Object{"columns": []any{item}}, nextstep.Object{"observation": tableBody(d)}} {
		raw, _ := json.Marshal(v)
		var obj nextstep.Object
		json.Unmarshal(raw, &obj)
		if obj["columns"] != nil || obj["observation"] != nil {
			chatProjection(obj)
			raw, _ = json.Marshal(obj)
		}
		if strings.Contains(string(raw), "SECRET") || !strings.Contains(string(raw), "Materiali") || !strings.Contains(string(raw), "NOTATION") {
			t.Error(string(raw))
		}
	}
}

func TestVocabularyResponseBudget(t *testing.T) {
	enableCodelist255(t)
	s := newRailTestServer(t)
	id := strings.Repeat("a", 64)
	for _, width := range []int{0, 450} {
		d := vocabularyDraft(t)
		c := d.Items[0].Disposition.Preferred
		list := c.Codelist
		list.Schemes = nil
		for i := range 20 {
			list.Schemes = append(list.Schemes, analysis.CodelistScheme{RangeIri: "urn:r" + strings.Repeat("r", width), SchemeIri: "urn:s" + string(rune('a'+i)), Label: strings.Repeat("è", 256)})
		}
		list.Schemes[0].RangeIri, list.Schemes[0].SchemeIri = "urn:r", "urn:s"
		c.Evidence = nil
		next := s.engine(t.Context()).BatchPageNext(tableReadArgs(id), false)
		body := nextstep.Object{"analysisId": id, "assessment": *c, "next": next}
		out := s.finalizeBatch("semantic.discovery.assess", &mcp.CallToolResult{StructuredContent: body})
		wire, _ := json.Marshal(out)
		if out.IsError || len(wire) > analysis.BatchMaxResultBytes || !strings.Contains(string(wire), "source.analysis.read") {
			t.Errorf("width %d: %s", width, wire)
			continue
		}
		pack := func() analysis.TableDisposition {
			t.Helper()
			packed, err := s.packTablePage(d, 1, func(int) string { return "" }, func(p analysis.TableDraft) bool { return batchFits(tableBody(p), next) })
			if err != nil {
				t.Fatal(err)
			}
			return packed.Items[0].Disposition
		}
		preferred := pack().Preferred
		d.Items[0].Disposition.Preferred = nil
		d.Items[0].Disposition.Alternatives = []analysis.TableCandidate{*c}
		alternatives := pack().Alternatives
		if len(alternatives) != 1 {
			t.Fatal("lost alternative")
		}
		for _, v := range []any{body["assessment"], preferred, alternatives[0]} {
			raw, _ := json.Marshal(v)
			var shown analysis.TableCandidate
			if json.Unmarshal(raw, &shown) != nil || shown.Codelist == nil {
				t.Fatal("missing offer")
			}
			l := shown.Codelist
			n := len(l.Schemes)
			if n == 0 || width == 0 && n != 20 || width > 0 && (n == 20 || !l.Truncated || l.OmittedSchemes != 20-n || !strings.Contains(l.Notice, strconv.Itoa(20-n))) {
				t.Fatal("wrong offer", width, n)
			}
			for i, s := range l.Schemes {
				if s.SchemeIri != list.Schemes[i].SchemeIri || s.Label == "" || !strings.HasPrefix(list.Schemes[i].Label, s.Label) {
					t.Fatal("changed IRI or broken UTF-8")
				}
			}
		}
		if len(list.Schemes) != 20 || list.Schemes[0].Label != strings.Repeat("\u00e8", 256) {
			t.Fatal("mutated checkpoint")
		}
	}
}

func TestPipelineOutcomeWithVocabularyProjection(t *testing.T) {
	enableCodelist255(t)
	var draft analysis.TableDraft
	if err := json.Unmarshal([]byte(`{"columns":{"0":{"reached":7,"cause":"Proposte rifiutate"}}}`), &draft.RowClass.Pipeline); err != nil {
		t.Fatal(err)
	}
	item := analysis.TableItem{AccessLabel: "OPEN", Examples: []json.RawMessage{json.RawMessage(`"PRIVATE_CELL"`)},
		Disposition: analysis.TableDisposition{Kind: "OPEN", Reason: "PRIVATE_CELL"}}
	for _, enabled := range []string{"true", "false"} {
		t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", enabled)
		got := projectTableItem(draft, item)
		if got.Examples == nil || len(got.Examples) != 0 || got.Disposition.Reason != "Punto 7 · Proposte rifiutate" {
			t.Errorf("unexpected pipeline projection with codelist=%s", enabled)
		}
	}
}

func TestVocabularyDisabledDetail(t *testing.T) {
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "false")
	d := vocabularyDraft(t)
	item := d.Items[0]
	p := item.Disposition.Preferred
	p.Evidence = []json.RawMessage{json.RawMessage(`{"code":"CODELIST_RESOLUTION_REQUIRED"}`), json.RawMessage(`{"code":"OTHER"}`)}
	item.Disposition.Alternatives = []analysis.TableCandidate{*p}
	raw, _ := json.Marshal(projectTableItem(d, item))
	if strings.Contains(string(raw), "CODELIST_RESOLUTION_REQUIRED") || strings.Contains(string(raw), "schemes") || strings.Count(string(raw), "OTHER") != 0 || len(p.Evidence) != 2 {
		t.Fatal(string(raw))
	}
}
