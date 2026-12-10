package kernel

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestFileBatchCSVHonorsGatewayStartContract(t *testing.T) {
	t.Setenv(analysis.FileUnitBatchSetting, "")
	ref := fixtureUnit("table:0")
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "fixture", Tenant: "fixture"}
	store := &completedUnitAnalysis{}
	service := &orchestration.Service{Auth: mandateTestAuth{analysisSDKAuth{}}, Admission: store,
		RequireDelegation: true, FingerprintKey: make([]byte, 32),
		Gateway: worksheetBatchGateway(func(_ orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			return batchDecisionOwnerReply(nextstep.Object{"schema": "ouf.source-unit-profile.v1", "view": "UNIT", "sourceKind": "FILE",
				"status": "READY", "unitKind": "TABLE", "unitRef": ref.UnitRef, "profileId": ref.ProfileID, "profileVersion": ref.Version,
				"schemaHash": ref.SchemaHash, "columnsHash": ref.SchemaHash, "origin": nextstep.Object{"assetId": unitAsset},
				"columnCount": 1, "offset": 0, "hasMore": false, "columns": []nextstep.Object{{"ordinal": 0, "name": "code"}}})
		}),
	}
	previewArgs := nextstep.Object{"view": "UNIT", "profileId": ref.ProfileID, "unitRef": ref.UnitRef}
	call := func(s *mcp.ClientSession, tool string, args nextstep.Object) (*mcp.CallToolResult, error) {
		t.Helper()
		return s.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	}
	issuer := &mandateTestIssuer{}
	withFileMandate := revisionSessionForScope(t, service, scope, batchWorkerScopes, mandateTestIngress(t, issuer, scope, batchWorkerScopes, true))
	preview, err := call(withFileMandate, "source.file.preview", previewArgs)
	if err != nil || preview == nil || preview.IsError {
		t.Fatal(preview, err)
	}
	legacy := checkNext(t, nextContract(t), preview)
	if legacy["tool"] != "source.analysis.plan" || legacy["arguments"].(nextstep.Object)["work"] == nil {
		t.Fatal("disabled batch preview lost the legacy unit plan", legacy)
	}
	fileStart := nextstep.Object{"mode": analysis.BatchMode, "assetId": unitAsset, "profileId": ref.ProfileID,
		"schemaHash": strings.TrimPrefix(ref.SchemaHash, "sha256:"), "commandKey": uuid.NewString(), "unitProfileRef": ref}
	blocked, err := call(withFileMandate, "source.analysis.plan", fileStart)
	if err != nil || blocked == nil || !blocked.IsError || ownerObject(blocked)["code"] != nextstep.BatchUnavailable || len(store.previewColumns) != 0 {
		t.Fatal("disabled MCP accepted a signed file unit start", blocked, err)
	}
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	currentGateway := revisionSessionForScope(t, service, scope, batchWorkerScopes, mandateTestIngress(t, issuer, scope, batchWorkerScopes))
	preview, err = call(currentGateway, "source.file.preview", previewArgs)
	if err != nil || preview == nil || preview.IsError {
		t.Fatal(preview, err)
	}
	next := checkNext(t, nextContract(t), preview)
	if next["tool"] != "source.analysis.plan" || next["arguments"].(nextstep.Object)["mode"] != analysis.BatchMode {
		t.Fatal("enabled preview lost the batch start", next)
	}
	blocked, err = call(currentGateway, "source.analysis.plan", next["arguments"].(nextstep.Object))
	if err == nil || blocked != nil && !blocked.IsError || len(store.previewColumns) != 0 {
		t.Fatal("current Gateway must refuse the file unit start before issuing a mandate", blocked, err)
	}
}

func TestFileBatchPostgresResumesExistingWorksheetOffer(t *testing.T) {
	t.Setenv(analysis.FileUnitBatchSetting, "")
	db, _ := summaryTestStore(t, isolatedSummaryTestDSN(t))
	scope := analysis.Scope{Service: "ouf-chatgpt", Principal: "fixture", Tenant: "fixture"}
	profile := analysis.Profile{AssetID: uuid.NewString(), ProfileID: uuid.NewString(), Version: 1,
		SchemaHash: "sha256:" + strings.Repeat("a", 64), UnitRef: "sheet:1", ColumnCount: 2}
	start := analysis.BatchStart{Profile: profile, ID: analysis.BatchAnalysisID(scope, profile, mandateTestEpoch), Epoch: mandateTestEpoch}
	const beforeFileBatch = "a921e8f8d33eefa0dc9a370f3282729fce2e8b98383c240fb9b108fca2aee895"
	columns := []analysis.BatchPreviewColumn{
		{Name: "first", Intent: "first", BatchColumnMetadata: analysis.BatchColumnMetadata{DataType: "string", Examples: []json.RawMessage{}}},
		{Name: "second", Intent: "second", BatchColumnMetadata: analysis.BatchColumnMetadata{DataType: "string", Examples: []json.RawMessage{}}},
	}
	ctx := t.Context()
	// Canonical payload from e916e52917192b1bfb3c96d29cef9444ebdf7998.
	f, err := os.Open("testdata/worksheet-predecessor-manifest.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	payload, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	var predecessor manifest.Snapshot
	if err := json.Unmarshal(payload, &predecessor); err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureManifest(ctx, beforeFileBatch, predecessor.Version, "mcp-manifest-v1", payload); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveBatchPreviewPage(ctx, scope, start.ID, beforeFileBatch, start.Epoch, profile, 0, columns); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SaveBatchStart(ctx, scope, beforeFileBatch, uuid.NewString(), analysis.Digest(start), start); err != nil {
		t.Fatal(err)
	}
	seedBatchDecisionEvidence(t, db, start.ID, 2)
	old, err := db.ReadBatch(ctx, scope, start.ID, beforeFileBatch, func(offer analysis.BatchOffer) ([]analysis.BatchOfferItem, error) {
		return offer.Items[:1], nil
	})
	if err != nil || old.Offer.ID == "" {
		t.Fatalf("seed predecessor offer: %+v (%v)", old.Offer, err)
	}
	if _, err := db.Pool().Exec(ctx, `with reset as (
		update ouf_mcp.analysis_batch_column set state='PENDING',due_at=clock_timestamp(),work_stage='PUBLISHED'
		where analysis_id=$1 and ordinal=1 returning ordinal
	) update ouf_mcp.analysis_counts set ready=1,pending=1 where analysis_id=$1 and exists(select from reset)`, start.ID); err != nil {
		t.Fatal(err)
	}
	service := &orchestration.Service{RequireDelegation: true, Auth: mandateTestAuth{&batchProfileAuth{}},
		Admission: db, FingerprintKey: make([]byte, 32), Gateway: worksheetBatchGateway(func(_ orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			return orchestration.GatewayResponse{}, fmt.Errorf("reading the decision offer must use persisted evidence")
		})}
	session := revisionSessionForScope(t, service, scope, batchWorkerScopes)
	readOffer := func(args nextstep.Object) {
		t.Helper()
		body := callBatchDecisionFixture(t, session, "source.analysis.read", args, false)
		next := body["next"].(nextstep.Object)
		if body["view"] != "BATCH" || body["batchId"] != old.Offer.ID || fmt.Sprint(body["expectedRevision"]) != fmt.Sprint(old.Offer.Revision) ||
			next["reasonCode"] != analysis.DiscoveryDecisionRequired || !strings.Contains(fmt.Sprint(next["alternatives"]), "source.analysis.decide") {
			t.Fatal("worksheet did not resume the predecessor offer", body)
		}
	}
	readOffer(nextstep.Object{"analysisId": start.ID})
	// The compact workflow also preserves an already active decision offer.
	if _, err := db.Pool().Exec(ctx, `update ouf_mcp.profile_analysis
		set profile=profile||'{"compactSummary":true}'::jsonb where analysis_id=$1`, start.ID); err != nil {
		t.Fatal(err)
	}
	readOffer(nextstep.Object{"analysisId": start.ID, "view": "BATCH"})
}

func TestFileBatchPostgresSchoolsPreviewToSummary(t *testing.T) {
	t.Run("unlabeled-owner-profile", func(t *testing.T) { testFileBatchSchools(t, false) })
	t.Run("explicitly-approved-samples", func(t *testing.T) { testFileBatchSchools(t, true) })
}

func testFileBatchSchools(t *testing.T, labeled bool) {
	t.Helper()
	t.Setenv(analysis.FileUnitBatchSetting, "true")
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
	if labeled {
		columns[0]["dataAccessLabel"] = "OPEN"
		columns[1]["accessLabel"] = "ANONYMOUS"
		columns[16]["dataAccessLabel"] = "RESTRICTED"
	}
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
	// This fixture covers MCP against the proposed file unit mandate contract.
	session := revisionSessionForScope(t, service, f.scope, batchWorkerScopes, mandateTestIngress(t, f.client, f.scope, batchWorkerScopes, true))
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
	// Seeding uses the database clock. Anchor the worker after the plan commits,
	// independently of the time the TLS and SDK fixtures took to start.
	var planCommitted time.Time
	if err := f.store.Pool().QueryRow(t.Context(), "select clock_timestamp()").Scan(&planCommitted); err != nil {
		t.Fatal(err)
	}
	f.dbAdvance(t, planCommitted.Sub(f.now)+time.Second)
	f.drain(t)
	requests, _, _ := f.calls("semantic.discovery.request")
	if requests != 1 {
		t.Fatalf("shared route did not pause after HTTP 429: %d requests", requests)
	}
	firstIntent := analysis.ColumnIntent(columns[0]["name"].(string))
	first, found := f.gateway.owner.discoveryContext[firstIntent]
	if !found || first.Description != description || first.RowClass != "urn:fixture:site" {
		t.Fatal("first discovery did not pair the verified header with the supplied context", first)
	}
	var resumeAt time.Time
	if err := f.store.Pool().QueryRow(t.Context(), `select due_at from ouf_mcp.analysis_batch_route_pause where work_stage='REQUEST'`).Scan(&resumeAt); err != nil ||
		resumeAt.Before(f.now.Add(90*time.Second)) {
		t.Fatalf("shared Retry-After checkpoint: %v (%v)", resumeAt, err)
	}
	f.restart(t)
	service = &orchestration.Service{RequireDelegation: true, Auth: mandateTestAuth{&batchProfileAuth{}},
		Admission: f.store, Gateway: profile, FingerprintKey: make([]byte, 32)}
	session = revisionSessionForScope(t, service, f.scope, batchWorkerScopes)
	f.dbAdvance(t, resumeAt.Sub(f.now)-time.Second)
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
	for ordinal, column := range columns {
		if ordinal == 11 || ordinal == 12 {
			continue
		}
		intent := analysis.ColumnIntent(column["name"].(string))
		got, found := f.gateway.owner.discoveryContext[intent]
		if !found {
			t.Fatalf("verified header missing for column %d", ordinal)
		}
		var want []string
		if labeled && ordinal < 2 {
			want = []string{"esempio_0", "esempio_1", "esempio_2", "esempio_3", "esempio_4"}
		}
		if !reflect.DeepEqual(got.SampleValues, want) {
			t.Fatalf("unexpected samples for column %d: %v", ordinal, got.SampleValues)
		}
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
		budget := reread["budget"].(nextstep.Object)
		if fmt.Sprint(budget["chatbotCalls"]) != fmt.Sprint(calls) ||
			fmt.Sprint(budget["providerDispatches"]) != fmt.Sprint(providerCalls) || fmt.Sprint(budget["providerDispatchLimit"]) != "128" {
			t.Fatal("chatbot calls and provider dispatches do not match the two budgets", budget, calls, providerCalls)
		}
		var alternative nextstep.Object
		for _, raw := range next["alternatives"].([]any) {
			entry := raw.(nextstep.Object)
			if strings.Contains(fmt.Sprint(entry["userMessage"]), pair) {
				alternative = entry
				break
			}
		}
		if alternative == nil {
			t.Fatal("the last page did not identify its candidate pairs", next)
		}
		offer := call(t, session, alternative["tool"].(string), alternative["arguments"].(nextstep.Object))
		if offer["view"] != "BATCH" || offer["batchId"] == nil {
			t.Fatal("continuation did not open a decision offer", offer)
		}
		reached := false
		for _, row := range offer["items"].([]any) {
			item := row.(nextstep.Object)
			if item["ordinal"] == last["ordinal"] {
				reached = fmt.Sprint(item["requestId"])+"/"+fmt.Sprint(item["candidates"].([]any)[0].(nextstep.Object)["candidateId"]) == pair
			}
		}
		if !reached {
			t.Fatal("continuation did not return the indicated column and candidate", offer)
		}
		break
	}
	if seen != len(columns) || calls > 18 {
		t.Fatalf("read %d columns in %d calls", seen, calls)
	}
	t.Logf("%d chatbot calls, %d semantic dispatches, %d bytes maximum", calls, providerCalls, maxBytes)
}
