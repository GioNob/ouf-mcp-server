package kernel

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// scripts/compare-248.ps1 runs this same probe in an archive of task 248.
func TestDisabledBytes248(t *testing.T) {
	file := os.Getenv("OUF_COMPARE_248")
	if file == "" {
		t.Skip("run scripts/compare-248.ps1")
	}
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "false")
	t.Setenv(analysis.FileUnitBatchSetting, "false")
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_ENABLED", "true")
	t.Setenv("OUF_ANALYSIS_ROW_MODEL_V2_ENABLED", "true")
	h, err := NewGovernedHTTPHandlerWithFilePicker(nil, &orchestration.Service{}, "https://fixture.invalid/trusted-human/managed-files/")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Set("X-OUF-Gateway-Verified", "true")
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := mcp.NewClient(&mcp.Implementation{Name: "workflow", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	list, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]json.RawMessage{}
	record := func(name string, v any) {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		got[name] = b
	}
	record("manifest", list)
	for _, tool := range list.Tools {
		record(tool.Name, tool.InputSchema)
		res, e := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool.Name, Arguments: map[string]any{"unexpected": "fixture"}})
		if e != nil {
			t.Fatal(e)
		}
		record("reply/"+tool.Name, res)
	}
	page, err := projectUnitPreview([]byte(`{"view":"UNIT","unitRef":"sheet:0","profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","offset":0,"limit":1}`), []byte(`{"schema":"ouf.source-unit-profile.v1","sourceKind":"FILE","view":"UNIT","origin":{"assetId":"00000000-0000-4000-8000-000000000021"},"profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","profileVersion":1,"unitRef":"sheet:0","schemaHash":"sha256:d2661e842880c0189eba486270263f5c3c6e30a76c9c22a40fb315ee10d30439","status":"READY","recordModel":"ONE_ROW_ONE_SOURCE_OBJECT","offset":0,"columnCount":1,"columns":[{"ordinal":0,"name":"sigla","dataType":"STRING","distinctValues":["A"],"distinctValuesComplete":true}],"hasMore":false}`))
	if err != nil {
		t.Fatal(err)
	}
	record("unit", json.RawMessage(page))
	api, err := projectSchemaPreview([]byte(`{"view":"UNIT","unitRef":"collection:0","profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","offset":0,"limit":1}`), []byte(`{"schema":"ouf.source-unit-profile.v1","sourceKind":"API","view":"UNIT","origin":{"bindingRef":"gateway://sources/fixture","collection":"data"},"profileId":"618219ff-8a6f-5e44-bb7b-495d40297959","profileVersion":1,"unitRef":"collection:0","unitKind":"COLLECTION","schemaHash":"sha256:d2661e842880c0189eba486270263f5c3c6e30a76c9c22a40fb315ee10d30439","status":"READY","recordModel":"ONE_ROW_ONE_SOURCE_OBJECT","offset":0,"columnCount":1,"columns":[{"ordinal":0,"name":"sigla","dataType":"STRING","nullable":true,"role":"KEY"}],"hasMore":false}`), true)
	if err != nil {
		t.Fatal(err)
	}
	record("unit-api", json.RawMessage(api))
	s, ctx, _, store := csvSearchFixture(t)
	rev := analysis.CSVRevision{State: "CHANGES_REQUESTED", Revision: 2, Feedback: []analysis.CSVFeedback{{Section: "FIELD", Target: "sigla", Comment: "Confermare la sigla THS"}}}
	ths := s.csvPage(ctx, store.draft.Start, rev, nil)
	record("ths", ths.StructuredContent)
	record("ths-text", ths.Content)
	record("wait-error", waitError(errorResult("FIXTURE", false), map[string]any{"action": "DONE"}))
	record("table", tableBody(analysis.TableDraft{AnalysisID: "fixture", Phase: "DRAFT", RowClass: analysis.TableRowClass{Candidates: []analysis.TableClassCandidate{{ClassRef: "urn:class"}}}}))
	offer := analysis.BatchOffer{ID: "11111111-1111-4111-8111-111111111111", AnalysisID: store.draft.AnalysisID, Items: []analysis.BatchOfferItem{{Item: analysis.BatchItem{Name: "sigla", TruncatedFields: []string{"examples"}, BatchColumnMetadata: analysis.BatchColumnMetadata{DataType: "string", Examples: []json.RawMessage{json.RawMessage("\"IT\"")}}}}}}
	offerBody, _ := s.batchOfferBody(s.engine(ctx), analysis.Scope{}, offer, 1900000000)
	record("offer", offerBody)
	var model analysis.RowModel
	if err := json.Unmarshal([]byte(`{"contract":"ouf.row-model.v2","fields":{"sigla":{"description":"campo","type":"string"}},"leafByField":{"sigla":{"valueMapRef":"map","codelist":{"code":"a"},"evidenceRefs":["file"]}},"evidenceByID":{"file":{"kind":"OBSERVED","id":"file"}},"plan":{"change":{"question":"Domanda","answer":"Risposta"},"leaves":[{"field":"sigla","reason":"Motivo","accessReason":"Accesso","target":{"node":"record"},"alternatives":[{"target":{"node":"record"},"reason":"Altro"}]}]},"result":{"rules":[{"status":"DEFERRED","obligation":"verifica"},{"status":"FAIL","counterexample":"caso"}]}}`), &model); err != nil {
		t.Fatal(err)
	}
	for _, view := range []string{"ROW_MODEL", "COMPARE", "SEARCH", "STATUS"} {
		row := s.projectRow(ctx, store.draft.Start, analysis.RowAction{View: view}, false, analysis.RowResult{Model: &model, Progress: analysis.RowProgress{Reason: "Nota"}})
		if row.IsError {
			t.Fatal(view)
		}
		record(view, row.StructuredContent)
	}
	record("value-map", analysis.CSVReading{Grain: "row", ValueMaps: []json.RawMessage{json.RawMessage(`{"entries":["A"]}`)}}.Offer())
	record("groups", analysis.CSVReading{Groups: []analysis.CSVGroup{{When: []analysis.CSVCondition{{Field: "sigla", In: []string{"IT"}}}}}}.Offer())
	record("wait", waitResult(true, map[string]any{"status": "READY", "columns": []any{map[string]any{"name": "sigla", "distinctValues": []string{"IT"}}}}, map[string]any{"action": "DONE"}))
	record("batch", markBatchResult(&mcp.CallToolResult{StructuredContent: map[string]any{"state": "READY"}}))

	record("open-item", projectTableItem(analysis.TableDraft{}, analysis.TableItem{Name: "sigla", AccessLabel: "OPEN", Examples: []json.RawMessage{json.RawMessage(`"sample"`)}}))
	record("item", projectTableItem(analysis.TableDraft{}, analysis.TableItem{Name: "sigla", Disposition: analysis.TableDisposition{Reason: "Motivazione della scelta"}}))
	if os.Getenv("OUF_RECORD_248") == "1" {
		b, _ := json.Marshal(got)
		if err = os.WriteFile(file, b, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	b, err := os.ReadFile(file)
	var want map[string]json.RawMessage
	if err != nil || json.Unmarshal(b, &want) != nil || len(want) != len(got) {
		t.Fatal("baseline", err)
	}
	for k, v := range want {
		if !bytes.Equal(v, got[k]) {
			t.Errorf("%s differs (%d vs %d)", k, len(v), len(got[k]))
		}
	}
	t.Log(len(want), "byte comparisons")
}
