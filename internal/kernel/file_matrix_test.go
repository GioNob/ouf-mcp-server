package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Mutate one field at a time, keeping sibling fields and the dispatch valid.
// Also try a new property at each depth, including objects inside lists.
func markEachField(value any, path, marker string, check func(string)) {
	switch node := value.(type) {
	case map[string]any:
		node["unexpected"] = marker
		check(path + ".unexpected")
		delete(node, "unexpected")
		for k, v := range node {
			node[k] = marker
			check(path + "." + k)
			node[k] = v
			markEachField(v, path+"."+k, marker, check)
		}
	case []any:
		for i, v := range node {
			field := fmt.Sprintf("%s[%d]", path, i)
			node[i] = marker
			check(field)
			node[i] = v
			markEachField(v, field, marker, check)
		}
	}
}

func TestFileFieldMatrix935(t *testing.T) {
	// A confirmed column name is public free text. Use a marker outside
	// that grammar for the full matrix. Also test a plain, valid identifier
	// everywhere except public names, including all unconfirmed names.
	t.Run("all", func(t *testing.T) { fileFieldMatrix(t, sentinel+"\x00", true) })
	t.Run("plain", func(t *testing.T) { fileFieldMatrix(t, sentinel, false) })
}

func fileFieldMatrix(t *testing.T, marker string, publicNames bool) {
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	sum, _ := snapshot.Checksum()
	key := uuid.NewString()
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: orchestration.Identity{ServicePrincipalID: "mcp", PrincipalID: "reader", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}, IdempotencyKey: key})
	var log bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(old)
	type obj = map[string]any
	const when = "2026-01-01T10:00:00Z"
	const until = "2026-01-01T11:00:00Z"
	ref := obj{"assetId": unitAsset, "profileId": unitProfile}
	origin := obj{"assetId": unitAsset, "mediaType": "text/csv"}
	picker := obj{"handoffId": key, "pickerUrl": "https://picker.invalid/trusted-human/managed-files/?handoff=" + key, "issuedAt": when, "waitUntil": until, "state": "PENDING", "observationVersion": "1"}
	job := obj{"jobId": key, "resultRef": unitProfile, "status": "SUCCEEDED"}
	asset := obj{"assetId": unitAsset, "profileId": unitProfile, "uploadedAt": when, "createdAt": when, "mediaType": "text/csv", "sizeBytes": 5, "status": "PROFILED", "profileJob": job, "fileExpiry": obj{"phase": "ACTIVE", "expiresAt": until}}
	column := obj{"name": "unverified", "ordinal": 1, "dataType": "LONG", "baseType": "integer", "nativeType": "LONG", "type": "LONG", "inferredType": "LONG", "inferredDataType": "LONG", "role": "ATTRIBUTE", "accessLabel": "OPEN", "dataAccessLabel": "OPEN", "dateReader": "DATE_DMY_V1", "redacted": false, "nullable": true}
	schema := obj{"name": "data", "ordinal": 0, "dataType": "DATE", "baseType": "string", "nativeType": "LONG", "type": "LONG", "inferredType": "LONG", "inferredDataType": "LONG", "role": "ATTRIBUTE", "accessLabel": "OPEN", "dataAccessLabel": "OPEN", "dateReader": "DATE_DMY_V1", "redacted": false, "nullable": true}
	if !publicNames {
		delete(schema, "name")
	}
	profile := obj{"format": "CSV", "assetId": unitAsset, "profileId": unitProfile, "profileVersion": 1, "jobId": key, "state": "READY", "status": "SUCCEEDED", "workflowState": "PROFILE_AVAILABLE", "schemaHash": "sha256:" + strings.Repeat("a", 64), "recordCount": 1, "rowCount": 1, "columnsHash": "private", "headerConfirmed": false, "columns": []any{column}, "metadata": obj{"layers": []any{obj{"columns": []any{column}}}}}
	unit := obj{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "origin": origin, "profileId": unitProfile, "profileVersion": 1, "view": "UNIT", "status": "READY", "unitRef": "table:0", "unitKind": "TABLE", "recordModel": "ONE_ROW_ONE_SOURCE_OBJECT", "columnCount": 2, "offset": 1, "hasMore": false, "columns": []any{column}}
	inventory := obj{"schema": "ouf.source-unit-inventory.v1", "sourceKind": "FILE", "origin": origin, "profileId": unitProfile, "profileVersion": 1, "inventoryComplete": true, "hasMore": false, "headerConfirmed": true, "unitSummary": obj{"unitCount": 1, "readyUnits": 1, "singleReadyUnitRef": "table:0"}, "units": []any{obj{"unitRef": "table:0", "unitKind": "TABLE", "hidden": false, "hasGeometry": false, "columnCount": 2, "status": "READY", "rejection": obj{"code": "XLSX_HEADER_INVALID"}}}}
	rev := obj{"sourceId": "demo", "parentVersionId": unitProfile, "commandKey": key, "newColumns": []any{obj{"column": "confirmed", "decision": "EXCLUDE"}}}
	diag := []any{obj{"code": "COLUMN_NOT_NEW", "column": "confirmed", "expected": "STRING", "actual": "LONG", "ordinal": 1}}
	receipt := obj{"state": "IN_REVIEW", "sourceId": "demo", "parentVersionId": unitProfile, "commandKey": key, "assetRef": ref, "newColumns": []any{obj{"column": "confirmed", "decision": "EXCLUDE"}}, "compositions": []any{}, "challengeId": key, "onboardingVersionId": unitAsset, "humanApprovalRequired": true, "reviewUrl": "https://ths.invalid/review/" + key, "diagnostics": diag, "replay": true}
	problem := obj{"code": "ONB_REVISION_CSV_INCOMPATIBLE", "detail": "private", "title": "private", "diagnostics": diag, "retryable": false, "pollAfterSeconds": 5, "retryAfterSeconds": 12, "notBefore": when, "startedAt": when, "deadline": until, "budgetDeadline": until, "nextAttemptAt": when}
	const preview = "ouf.managed-source.preview"
	const prepare = "ouf.onboarding.revision.prepare"
	const read = "ouf.onboarding.revision.read"
	count := 0
	for _, tc := range []struct {
		name, id   string
		args, body obj
		failed     bool
	}{
		{"issue", orchestration.HandoffIssueCapability, obj{"commandKey": key}, picker, false},
		{"status", "ouf.managed-source.file.upload", obj{"handoffId": key}, obj{"assetId": unitAsset, "state": "STAGED", "status": "STAGED", "issuedAt": when, "waitUntil": until, "observationVersion": "2"}, false},
		{"profile", "ouf.managed-source.file.profile", obj{"assetId": unitAsset}, profile, false},
		{"confirmed", preview, obj{"assetId": unitAsset, "jobId": key}, obj{"jobId": key, "format": "CSV", "headerConfirmed": true, "columns": []any{schema}}, false},
		{"layer", preview, obj{"assetId": unitAsset, "jobId": key}, obj{"jobId": key, "format": "GEOPACKAGE", "metadata": obj{"layers": []any{obj{"unitRef": "layer:0", "columns": []any{schema}}}}, "geometry": obj{"sourceCrs": "EPSG:4326", "geometryType": "POINT", "srsId": 4326, "dimensions": "XY"}}, false},
		{"job", preview, obj{"assetId": unitAsset, "jobId": key}, job, false},
		{"assets", preview, obj{"view": "ASSETS"}, obj{"items": []any{asset}, "hasMore": true, "nextAfterAssetId": unitAsset}, false},
		{"inventory", preview, obj{"view": "UNITS", "profileId": unitProfile}, inventory, false},
		{"unit", preview, obj{"view": "UNIT", "unitRef": "table:0", "profileId": unitProfile, "offset": 1}, unit, false},
		{"page", preview, obj{"view": "COLUMNS", "assetId": unitAsset, "profileId": unitProfile, "offset": 1}, obj{"format": "CSV", "view": "COLUMNS", "columnCount": 3, "offset": 1, "limit": 1, "nextOffset": 2, "hasMore": true, "columns": []any{column}}, false},
		{"prepare", prepare, rev, receipt, false},
		{"read", read, obj{"sourceId": "demo", "parentVersionId": unitProfile, "commandKey": key}, receipt, false},
		{"fileError", "ouf.managed-source.file.profile", obj{"assetId": unitAsset}, obj{"code": "ONB_FILE_LIMIT_EXCEEDED", "errorCode": "ONB_FILE_PROFILE_FAILED", "message": "private", "status": 422}, true},
		{"error", prepare, rev, problem, true},
		{"readError", read, rev, problem, true},
	} {
		var c manifest.Capability
		for _, cap := range snapshot.Capabilities {
			if cap.CapabilityID == tc.id {
				c = cap
				break
			}
		}
		args, _ := json.Marshal(tc.args)
		markEachField(tc.body, tc.name, marker, func(path string) {
			count++
			raw, _ := json.Marshal(tc.body)
			store := &privacyRecorder{}
			gateway := worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				response := orchestration.GatewayResponse{Body: raw, Status: 200, BackendRequestID: sentinel}
				if tc.failed {
					code, _ := tc.body["code"].(string)
					response.Status = 422
					response.Problem = &orchestration.Problem{Status: 422, Code: code, Type: sentinel, Title: sentinel, Detail: sentinel, ConflictReason: sentinel}
				}
				return response, nil
			})
			svc := &orchestration.Service{PickerURL: "https://picker.invalid/trusted-human/managed-files/", Auth: analysisSDKAuth{}, Admission: store, Audit: store, Gateway: gateway, FingerprintKey: make([]byte, 32)}
			result, extra, e := invoke(ctx, c, sum, args, svc, 1, 65536)
			if store.audit.EventType == "" || store.outcome.Code == "" || result == nil {
				t.Fatalf("%s missed dispatch: %v", path, e)
			}
			wire, err := json.Marshal([]any{result, extra})
			if err != nil || bytes.Contains(wire, []byte(sentinel)) || strings.Contains(fmt.Sprint(e, store.outcome, store.outcome.Observation(), store.audit, log.String()), sentinel) {
				t.Fatalf("%s escaped projection: %s", path, wire)
			}
			var page obj
			json.Unmarshal(raw, &page)
			cached := &mcp.CallToolResult{StructuredContent: obj{"changed": true, "observation": page}}
			for range 2 {
				projectCachedChat(cached)
				data, _ := json.Marshal(cached)
				if bytes.Contains(data, []byte(sentinel)) {
					t.Errorf("%s in cache", path)
					break
				}
			}
		})
	}

	checkDestinations := func(op orchestration.RowOperation, path string, raw []byte, failed bool) {
		count++
		store := &privacyRecorder{}
		gateway := worksheetBatchGateway(func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			if failed {
				return orchestration.GatewayResponse{Body: raw, Status: 422, Problem: &orchestration.Problem{Status: 422, Code: sentinel, Detail: sentinel}}, nil
			}
			return orchestration.GatewayResponse{Body: raw, Status: 200, BackendRequestID: sentinel}, nil
		})
		service := &orchestration.Service{Auth: analysisSDKAuth{}, Admission: store, Audit: store, Gateway: gateway, FingerprintKey: make([]byte, 32)}
		args := []byte("{}")
		if op == orchestration.RowDestinationSelection {
			args, _ = json.Marshal(obj{"selectionRef": key})
		}
		r, e := service.Call(ctx, orchestration.Invocation{CapabilityID: "ouf.managed-source.onboarding.read", Owner: "onboarding", OperationClass: "READ", RowOperation: op, Identity: ctx.Value(identityKey{}).(requestIdentity).Identity, ManifestChecksum: sum, Arguments: args, GatewayBindingRef: "test", IdempotencyKey: key, Window: orchestration.AdmissionWindow, RetryThreshold: orchestration.AdmissionRetryThreshold, Timeout: time.Second, Maximum: orchestration.Cost{ToolCalls: 1, DistinctObjects: 1, ResultBytes: 65536}})
		expectBody := !failed && op == orchestration.RowDestinations
		if e != nil || store.audit.EventType == "" || (len(r.Body) > 0) != expectBody || strings.Contains(fmt.Sprint(string(r.Body), r.Problem, r.Observation, store.outcome, store.audit, log.String()), sentinel) {
			t.Fatalf("%s: %v %s", path, e, r.Body)
		}
	}
	destinations := []any{obj{"name": "old", "visibleRows": 1, "visibleSince": when, "destination": obj{"mode": "REPLACE", "sourceId": "csv-" + key, "basePracticeRef": unitAsset, "basePublicationRef": "urn:ouf:publication:1"}}, obj{"reasonCode": "CSV_BEFORE_VERSIONS", "name": "legacy"}}
	markEachField(destinations, "destinations", marker, func(path string) {
		raw, _ := json.Marshal(destinations)
		checkDestinations(orchestration.RowDestinations, path, raw, false)
	})
	markEachField(problem, "destinationError", marker, func(path string) {
		raw, _ := json.Marshal(problem)
		checkDestinations(orchestration.RowDestinations, path, raw, true)
		checkDestinations(orchestration.RowDestinationSelection, path, raw, true)
	})
	// A THS option or name accidentally included in a receipt invalidates
	// that receipt before admission, audit, logs or the chat can use it.
	for _, private := range []obj{{"name": marker}, {"mode": "NEW", "name": marker}, {"mode": "REPLACE", "optionId": marker}} {
		raw, _ := json.Marshal(obj{"state": "SELECTED", "selectionRef": key, "expiresAt": until, "destination": private})
		checkDestinations(orchestration.RowDestinationSelection, "selection", raw, false)
	}
	t.Logf("%d individual field substitutions", count)
}
