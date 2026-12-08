package kernel

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestFileBatchPostgresSchoolsPreviewToSummary(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_BATCH_PAGE_BYTES", "8192")
	t.Setenv("OUF_ANALYSIS_BATCH_PROVIDER_DISPATCHES", "128")
	t.Setenv(analysis.BatchDescriptionSetting, "true")
	f := openMandatePostgresFixture(t, false)
	pin := analysis.Profile{AssetID: uuid.NewString(), ProfileID: uuid.NewString(), UnitRef: "table:0",
		Version: 1, SchemaHash: "sha256:" + strings.Repeat("a", 64), ColumnCount: 32}
	headers := strings.Fields("codice_meccanografico denominazione ordine_scuola gestione indirizzo cap comune codice_istat_comune provincia regione paese latitudine longitudine sistema_coordinate codice_istituto_riferimento istituto_riferimento email pec sito_web caratteristica categoria_sede sede_direttivo sede_scolastica anno_scolastico data_riferimento_anagrafica fonte_anagrafica_url fonte_coordinate fonte_coordinate_url riferimento_coordinate metodo_coordinate codice_riferimento note")
	columns := make([]nextstep.Object, len(headers))
	for ordinal, header := range headers {
		if ordinal != 11 && ordinal != 12 {
			header = "residual_" + header
		}
		values := make([]string, 72)
		for i := range values {
			values[i] = fmt.Sprintf("esempio_%d", i)
		}
		columns[ordinal] = nextstep.Object{"ordinal": ordinal, "name": header, "dataType": "string", "distinctValues": values}
	}
	columns[16]["dataAccessLabel"] = "RESTRICTED"
	profile := worksheetBatchGateway(func(in orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var args struct {
			View, ProfileID, UnitRef string
			Offset, Limit            int
		}
		if in.CapabilityID != "ouf.managed-source.preview" || json.Unmarshal(in.Arguments, &args) != nil ||
			args.View != "UNIT" || args.ProfileID != pin.ProfileID || args.UnitRef != pin.UnitRef {
			return orchestration.GatewayResponse{}, fmt.Errorf("unexpected profile request")
		}
		if args.Limit == 0 {
			args.Limit = 128
		}
		end := min(args.Offset+args.Limit, len(columns))
		body := nextstep.Object{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "view": "UNIT", "status": "READY",
			"origin": nextstep.Object{"assetId": pin.AssetID}, "profileId": pin.ProfileID, "profileVersion": pin.Version,
			"unitRef": pin.UnitRef, "unitKind": "TABLE", "schemaHash": pin.SchemaHash, "columnsHash": "sha256:" + strings.Repeat("b", 64),
			"columnCount": len(columns), "offset": args.Offset, "hasMore": end < len(columns), "nextOffset": end, "columns": columns[args.Offset:end]}
		raw, err := json.Marshal(body)
		return orchestration.GatewayResponse{Status: http.StatusOK, Body: raw}, err
	})
	f.gateway.owner.candidatesPerRequest = 10
	f.gateway.owner.discoveryContext = make(map[string]analysis.BatchDiscoveryInput)
	f.gateway.owner.throttle = true
	service := &orchestration.Service{RequireDelegation: true, Auth: mandateTestAuth{&batchProfileAuth{}},
		Admission: f.store, Gateway: profile, FingerprintKey: make([]byte, 32)}
	session := revisionSessionForScope(t, service, f.scope, batchWorkerScopes, mandateTestIngress(t, f.client, f.scope, batchWorkerScopes))
	contract := nextContract(t)
	calls, maxBytes := 0, 0
	call := func(t *testing.T, session *mcp.ClientSession, tool string, args nextstep.Object) nextstep.Object {
		t.Helper()
		calls++
		result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil || result == nil || result.IsError {
			t.Fatalf("%s: %v %v", tool, result, err)
		}
		wire, err := json.Marshal(result)
		if err != nil || len(wire) > 12*1024 || strings.Contains(string(wire), "distinctValues") || strings.Contains(string(wire), "\"tasks\"") {
			t.Fatalf("%s sent an oversized or unprojected response: %d bytes (%v)", tool, len(wire), err)
		}
		maxBytes = max(maxBytes, len(wire))
		body := ownerObject(result)
		body["next"] = checkNext(t, contract, result)
		return body
	}
	preview := call(t, session, "source.file.preview", nextstep.Object{"view": "UNIT", "profileId": pin.ProfileID, "unitRef": pin.UnitRef})
	if len(preview["columns"].([]any)) > 8 || preview["nextOffset"] == nil {
		t.Fatal("preview was not paged", preview)
	}
	start := preview["next"].(nextstep.Object)
	args := start["arguments"].(nextstep.Object)
	if start["tool"] != "source.analysis.plan" || args["mode"] != analysis.BatchMode || args["work"] != nil {
		t.Fatal("preview did not offer the governed file batch", start)
	}
	const description = "Identificatore dell’edificio scolastico nel catalogo."
	args["descriptions"] = nextstep.Object{"0": description}
	args["rowClass"] = "urn:fixture:site"
	plan := call(t, session, "source.analysis.plan", args)
	f.id = plan["analysisId"].(string)
	if f.id != analysis.BatchAnalysisID(f.scope, pin, mandateTestEpoch) {
		t.Fatal("plan did not retain the owner's unit schema hash", plan)
	}
	wait := plan["next"].(nextstep.Object)
	if wait["tool"] != "ouf.wait" {
		t.Fatal("expected a signed batch wait", wait)
	}
	f.dbAdvance(t, time.Second)
	f.drain(t)
	requests, _, _ := f.calls("semantic.discovery.request")
	if requests != 1 {
		t.Fatalf("shared route did not pause after HTTP 429: %d requests", requests)
	}
	f.dbAdvance(t, 89*time.Second)
	f.drain(t)
	if advanced, _, _ := f.calls("semantic.discovery.request"); advanced != requests {
		t.Fatal("worker ignored Retry-After")
	}
	f.dbAdvance(t, 2*time.Second)
	f.drain(t)
	providerCalls := 0
	for _, tool := range []string{analysis.BatchTool, "semantic.discovery.request", "semantic.discovery.status", "semantic.discovery.candidates"} {
		n, _, _ := f.calls(tool)
		providerCalls += n
	}
	ctx := f.gateway.owner.discoveryContext[analysis.ColumnIntent("residual_codice_meccanografico")]
	if ctx.Description != description || ctx.RowClass != "urn:fixture:site" ||
		!reflect.DeepEqual(ctx.SampleValues, []string{"esempio_0", "esempio_1", "esempio_2", "esempio_3", "esempio_4"}) {
		t.Fatal("verified header and discovery context were not received together", ctx)
	}
	if got := f.gateway.owner.discoveryContext[analysis.ColumnIntent("residual_email")]; len(got.SampleValues) != 0 {
		t.Fatal("restricted examples were forwarded", got)
	}
	var next nextstep.Object
	at := time.Now()
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(at))
		client := revisionSessionInProcess(t, service, f.scope, batchWorkerScopes)
		res := call(t, client, "ouf.wait", wait["arguments"].(nextstep.Object))
		if res["changed"] != true {
			t.Fatal("batch wait did not observe the completed collection", res)
		}
		next = res["next"].(nextstep.Object)
	})
	seen := 0
	for {
		if next["tool"] != "source.analysis.read" {
			t.Fatal("summary continuation missing", next)
		}
		args = next["arguments"].(nextstep.Object)
		body := call(t, session, "source.analysis.read", args)
		items := body["items"].([]any)
		if len(items) == 0 || len(items) > 8 {
			t.Fatal("invalid number of summary columns", len(items))
		}
		for _, raw := range items {
			item := raw.(nextstep.Object)
			if fmt.Sprint(item["ordinal"]) != fmt.Sprint(seen) || item["name"] != columns[seen]["name"] {
				t.Fatal("missing or reordered column", item)
			}
			if candidates, _ := item["candidates"].([]any); seen != 11 && seen != 12 {
				if len(candidates) != 3 || candidates[0].(nextstep.Object)["reason"] != "Corrispondenza lessicale" {
					t.Fatal("candidates were not compacted with their reasons", item)
				}
			}
			seen++
		}
		next = body["next"].(nextstep.Object)
		if body["nextCursor"] != nil {
			continue
		}
		full := nextstep.Object{"analysisId": f.id, "cursor": args["cursor"]}
		reread := call(t, session, "source.analysis.read", full)
		if next["reasonCode"] != "MAPPING_DECISION_REQUIRED" || !reflect.DeepEqual(next, reread["next"]) {
			t.Fatal("summary and full read disagree about the mapping decision", next, reread["next"])
		}
		last := items[len(items)-1].(nextstep.Object)
		pair := fmt.Sprint(last["requestId"]) + "/" + fmt.Sprint(last["candidates"].([]any)[0].(nextstep.Object)["candidateId"])
		if !strings.Contains(fmt.Sprint(next["alternatives"]), pair) {
			t.Fatal("the last page did not identify its candidate pairs", next)
		}
		budget := reread["budget"].(nextstep.Object)
		if fmt.Sprint(budget["chatbotCalls"]) != fmt.Sprint(calls) ||
			fmt.Sprint(budget["providerDispatches"]) != fmt.Sprint(providerCalls) || fmt.Sprint(budget["providerDispatchLimit"]) != "128" {
			t.Fatal("chatbot calls and provider dispatches do not match the two budgets", budget, calls, providerCalls)
		}
		break
	}
	if seen != len(columns) || calls > 18 {
		t.Fatalf("read %d columns in %d calls", seen, calls)
	}
	t.Logf("%d chatbot calls, %d semantic dispatches, %d bytes maximum", calls, providerCalls, maxBytes)
}
