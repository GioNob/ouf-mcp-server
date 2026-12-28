package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func recordBatchUnitPreview(ctx context.Context, admission orchestration.AdmissionPort, args, raw []byte) error {
	store, ok := admission.(analysis.BatchUsageStore)
	if !ok || !analysis.FileUnitBatchEnabled() {
		return nil
	}
	var selector struct{ View, UnitRef string }
	if json.Unmarshal(args, &selector) != nil || selector.View != "UNIT" || !analysis.FileBatchUnit(selector.UnitRef) {
		return nil
	}
	var result struct {
		analysis.Profile
		View, Status string
		Origin       struct{ AssetID string }
	}
	if json.Unmarshal(raw, &result) != nil || result.View != "UNIT" || result.Status != "READY" || result.UnitRef != selector.UnitRef {
		return nil
	}
	result.AssetID = result.Origin.AssetID
	identity, _ := ctx.Value(identityKey{}).(requestIdentity)
	return store.RecordBatchPreviewCall(ctx, analysis.IdentityScope(identity.Identity), result.Profile)
}

func unitProblem(p *orchestration.Problem, body []byte) *mcp.CallToolResult {
	if p == nil || analysis.OwnerUnitError(p.Code) == nil {
		return nil
	}
	if p.Code == "ONB_UNIT_REJECTED" {
		var problem struct{ Rejection struct{ Code string } }
		if json.Unmarshal(body, &problem) == nil && nextstep.UnitRejectionMessage(problem.Rejection.Code) != "" {
			return workflowError(nextstep.Object{"code": p.Code, "retryable": false, "rejection": nextstep.Object{"code": problem.Rejection.Code}})
		}
	}
	return errorResult(p.Code, false)
}

// The same scalar schema applies to legacy jobs (including jobs without
// format), unit pages, cached observations and compact previews. Never pass
// an owner object through a scalar slot.
const columnFields = "ordinal name nativeType dataType inferredType inferredDataType type baseType nullable role dataAccessLabel accessLabel redacted dateReader"

func schemaColumn(value any) nextstep.Object {
	col := scalarFields(value, columnFields)
	switch col["dateReader"] {
	case "DATE_ISO_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1":
	default:
		delete(col, "dateReader")
	}
	return col
}

const inventoryFields = "unitRef unitKind hidden status recordCount columnCount hasGeometry"
const unitSummaryFields = "unitCount readyUnits singleReadyUnitRef"
const fileFields = "schema sourceKind assetId profileId profileVersion jobId resultRef format view workflowState status state schemaHash columnsHash recordCount rowCount sizeBytes columnCount offset limit hasMore nextOffset nextAfterAssetId unitRef unitKind recordModel " +
	"handoffId pickerUrl expiresAt waitUntil deadline createdAt startedAt notBefore nextAttemptAt budgetDeadline retryAfterSeconds pollAfterSeconds retryable observationVersion mediaType issuedAt legacy metadataTruncated inventoryComplete"

func scalarFields(value any, fields string) nextstep.Object {
	out := unitFields(value, fields)
	for key, v := range out {
		switch v.(type) {
		case nil, bool, string, json.Number, float64, int, int64:
		default:
			delete(out, key)
		}
	}
	return out
}

func copySchemaColumns(out, obj nextstep.Object) {
	if analysis.HeaderPending(obj) {
		out["headerConfirmationRequired"] = true
		return
	}
	if rows, ok := obj["columns"].([]any); ok {
		columns := make([]any, 0, len(rows))
		for _, raw := range rows {
			if column := schemaColumn(raw); column != nil {
				columns = append(columns, column)
			}
		}
		out["columns"] = columns
	}
}

func fileProfile(obj nextstep.Object) nextstep.Object {
	out := scalarFields(obj, fileFields)
	for _, key := range []string{"code", "errorCode"} {
		if obj[key] != nil {
			out[key] = chatProblemCode(obj[key])
		}
	}
	if fileLimitReason(obj) {
		out["message"] = obj["message"]
	}
	if summary := scalarFields(obj["unitSummary"], unitSummaryFields); summary != nil {
		out["unitSummary"] = summary
	}
	if origin := scalarFields(obj["origin"], "assetId mediaType"); origin != nil {
		out["origin"] = origin
	}
	copySchemaColumns(out, obj)
	if analysis.HeaderPending(obj) {
		delete(out, "unitSummary")
	} else if meta, ok := obj["metadata"].(nextstep.Object); ok {
		if layers, ok := meta["layers"].([]any); ok {
			safe := make([]any, 0, len(layers))
			for _, row := range layers {
				if layer, ok := row.(nextstep.Object); ok {
					part := scalarFields(layer, "unitRef status")
					copySchemaColumns(part, layer)
					if len(part) > 0 {
						safe = append(safe, part)
					}
				}
			}
			if len(safe) > 0 {
				out["metadata"] = nextstep.Object{"layers": safe}
			}
		}
	}
	for _, key := range []string{"items", "assets"} {
		if rows, ok := obj[key].([]any); ok {
			items := make([]any, 0, len(rows))
			for _, row := range rows {
				if asset := scalarFields(row, "assetId profileId profileVersion format status workflowState createdAt sizeBytes mediaType uploadedAt sourceId"); asset != nil {
					raw := row.(nextstep.Object)
					if job := scalarFields(raw["profileJob"], "jobId status resultRef"); job != nil {
						asset["profileJob"] = job
					}
					if expiry := scalarFields(raw["fileExpiry"], "phase expiresAt"); expiry != nil {
						asset["fileExpiry"] = expiry
					}
					items = append(items, asset)
				}
			}
			out[key] = items
		}
	}
	return out
}

func projectFileProfile(body []byte) ([]byte, error) {
	var obj nextstep.Object
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if !analysis.ValidEvidenceJSON(body) || d.Decode(&obj) != nil || obj == nil {
		return nil, analysis.ErrProfile
	}
	return json.Marshal(fileProfile(obj))
}

func projectUnitPreview(args, body []byte) ([]byte, error) {
	return projectSchemaPreview(args, body, false)
}

func projectSchemaPreview(args, body []byte, api bool) ([]byte, error) {
	var q struct {
		View, ProfileID, AssetID, UnitRef, DistinctValuesCursor, PracticeRef string
		Limit, Offset                                                        int
	}
	if json.Unmarshal(args, &q) != nil {
		return nil, analysis.ErrInvalid
	}
	if q.DistinctValuesCursor != "" {
		return nil, analysis.ErrCursor
	}
	if q.View == "GEOMETRY" {
		return nil, analysis.ErrInvalid
	}
	if q.View != "UNIT" && q.View != "UNITS" {
		if !api {
			return projectFileProfile(body)
		}
		return body, nil
	}
	var meta struct {
		ProfileVersion int
		HasMore        *bool
		NextOffset     *int
		ColumnCount    int
		Offset         *int
	}
	var obj map[string]any
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if !analysis.ValidEvidenceJSON(body) || json.Unmarshal(body, &meta) != nil || meta.ProfileVersion < 1 || meta.HasMore == nil || d.Decode(&obj) != nil {
		return nil, analysis.ErrProfile
	}
	if !api && analysis.HeaderPending(obj) && q.View == "UNIT" {
		return json.Marshal(nextstep.Object{"headerConfirmationRequired": true})
	}
	if !api && obj["sourceKind"] == nil && obj["schema"] == nil {
		obj["sourceKind"] = "FILE"
		switch q.View {
		case "UNIT":
			obj["schema"] = "ouf.source-unit-profile.v1"
		case "UNITS":
			obj["schema"] = "ouf.source-unit-inventory.v1"
		}
	}
	origin := scalarFields(obj["origin"], "assetId mediaType")
	asset, _ := origin["assetId"].(string)
	if obj["profileId"] != q.ProfileID {
		return nil, analysis.ErrProfile
	}
	if api {
		origin = unitFields(obj["origin"], "bindingRef collection")
		binding, _ := origin["bindingRef"].(string)
		collection, _ := origin["collection"].(string)
		if !analysis.ValidCollectionOrigin(binding, collection) || asset != "" || obj["unitKind"] != "COLLECTION" || q.UnitRef != "collection:0" || obj["sourceKind"] != "API" {
			return nil, analysis.ErrProfile
		}
	} else if !analysis.CanonicalUUID(asset) || q.AssetID != "" && asset != q.AssetID || obj["sourceKind"] != "FILE" {
		return nil, analysis.ErrProfile
	}
	out := scalarFields(obj, "schema sourceKind profileId profileVersion nextOffset hasMore readerVersion inventoryComplete")
	out["origin"] = origin
	var field string
	switch q.View {
	case "UNITS":
		if obj["schema"] != "ouf.source-unit-inventory.v1" {
			return nil, analysis.ErrProfile
		}
		out["unitSummary"] = scalarFields(obj["unitSummary"], unitSummaryFields)
		field = "units"
		if q.Limit == 0 {
			q.Limit = 64
		}
	case "UNIT":
		if obj["schema"] != "ouf.source-unit-profile.v1" || obj["view"] != "UNIT" || obj["unitRef"] != q.UnitRef || (obj["status"] != "READY" && !(api && obj["status"] == "REJECTED")) {
			return nil, analysis.ErrProfile
		}
		for k, v := range scalarFields(obj, "view unitRef unitKind status recordModel schemaHash columnsHash recordCount columnCount offset") {
			out[k] = v
		}
		field = "columns"
		if g := scalarFields(obj["geometry"], "column geometryType dimensions srsId sourceCrs"); g != nil {
			out["geometry"] = g
		}
		if api {
			source, _ := obj["readParameters"].(map[string]any)
			out["readParameters"] = map[string]any{"api": scalarFields(source["api"], "collection schemaVersion fieldsSha256 deltaMode pageSize")}
			out["recordCount"] = nil
		}
		if q.Limit == 0 {
			q.Limit = 128
		}
	}
	rows, ok := obj[field].([]any)
	if !ok || len(rows) > q.Limit {
		return nil, analysis.ErrProfile
	}
	end := q.Offset + len(rows)
	if *meta.HasMore && (len(rows) == 0 || meta.NextOffset == nil || *meta.NextOffset != end) {
		return nil, analysis.ErrProfile
	}

	if field == "columns" {
		if meta.Offset == nil || *meta.Offset != q.Offset || len(rows) == 0 || end > meta.ColumnCount || meta.ColumnCount > 1024 || *meta.HasMore != (end < meta.ColumnCount) {
			return nil, analysis.ErrProfile
		}
	}
	compact := !api && q.View == "UNIT" && analysis.FileBatchUnit(q.UnitRef) && analysis.FileUnitBatchEnabled()
	if api && manifest.RowModelEnabled() && q.PracticeRef != "" && q.View == "UNIT" {
		compact = true
		rows = rows[:min(len(rows), analysis.BatchMaxItems)]
	} else if compact {
		rows = rows[:min(len(rows), analysis.BatchMaxItems)]
	}
	for i, item := range rows {
		var row nextstep.Object
		if field == "columns" {
			row = schemaColumn(item)
		} else {
			row = scalarFields(item, inventoryFields)
		}
		if row == nil {
			return nil, analysis.ErrProfile
		}
		if field == "units" && row["status"] != "READY" && row["status"] != "REJECTED" {
			return nil, analysis.ErrProfile
		}
		if field == "units" && row["status"] == "REJECTED" {
			rejection := scalarFields(item.(map[string]any)["rejection"], "code")
			code, _ := rejection["code"].(string)
			if message := nextstep.UnitRejectionMessage(code); message != "" {
				row["rejection"] = nextstep.Object{"code": code, "message": message}
			}
		}
		if api {
			row["distinctCount"] = nil
		}
		if compact {
			// A maliciously long display field must still leave space for
			// the profile reference, continuation and envelope.
			for _, key := range []string{"name", "nativeType", "dataType", "baseType", "role"} {
				if value, ok := row[key].(string); ok {
					row[key] = batchTextPrefix(value, 160)
				}
			}
		}
		rows[i] = row
	}
	if compact {
		limit, err := setting("OUF_ANALYSIS_BATCH_PAGE_BYTES", analysis.BatchMaxResultBytes, 4096, analysis.BatchMaxResultBytes)
		if err != nil {
			return nil, err
		}
		for len(rows) > 0 {
			end := q.Offset + len(rows)
			out[field], out["hasMore"] = rows, end < meta.ColumnCount
			delete(out, "nextOffset")
			if end < meta.ColumnCount {
				out["nextOffset"] = end
			}
			raw, err := json.Marshal(out)
			escaped, _ := json.Marshal(string(raw))
			if err != nil || len(raw)+len(escaped)+1536 <= limit {
				return raw, err
			}
			rows = rows[:len(rows)-1]
		}
		return nil, analysis.ErrCapacity
	}
	out[field] = rows
	return json.Marshal(out)
}

func unitFields(value any, fields string) map[string]any {
	obj, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	out := map[string]any{}
	for _, key := range strings.Fields(fields) {
		if v, exists := obj[key]; exists {
			out[key] = v
		}
	}
	return out
}
