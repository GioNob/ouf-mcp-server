package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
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

const csvPreviewColumns = "ordinal name nativeType dataType baseType nullable distinctCount role nullCount invalidCount"

func projectLegacyCSV(body []byte) ([]byte, error) {
	var obj map[string]any
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if d.Decode(&obj) != nil || obj["format"] != "CSV" {
		return body, nil
	}
	if !analysis.ValidEvidenceJSON(body) {
		return nil, analysis.ErrProfile
	}
	out := unitFields(obj, "schema assetId profileId profileVersion format view workflowState status schemaHash columnsHash recordCount rowCount sizeBytes columnCount offset limit hasMore nextOffset")
	if rows, ok := obj["columns"].([]any); ok {
		for n, col := range rows {
			rows[n] = unitFields(col, csvPreviewColumns)
		}
		out["columns"] = rows
	}
	return json.Marshal(out)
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
	if manifest.CodelistEnabled() && q.DistinctValuesCursor != "" {
		return nil, analysis.ErrCursor
	}
	if q.View == "GEOMETRY" {
		return projectGeometryPreview(body, q.ProfileID, q.UnitRef, q.Limit)
	}
	if q.View != "UNIT" && q.View != "UNITS" {
		if !api {
			return projectLegacyCSV(body)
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
	if !api && manifest.CodelistEnabled() && obj["sourceKind"] == nil && obj["schema"] == nil {
		obj["sourceKind"] = "FILE"
		switch q.View {
		case "UNIT":
			obj["schema"] = "ouf.source-unit-profile.v1"
		case "UNITS":
			obj["schema"] = "ouf.source-unit-inventory.v1"
		}
	}
	origin := unitFields(obj["origin"], "assetId mediaType")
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
	out := unitFields(obj, "schema sourceKind profileId profileVersion nextOffset hasMore")
	out["origin"] = origin
	csv := !api && q.View == "UNIT" && (q.UnitRef == "table:0" || obj["format"] == "CSV")
	var field, keys string
	switch q.View {
	case "UNITS":
		if obj["schema"] != "ouf.source-unit-inventory.v1" {
			return nil, analysis.ErrProfile
		}
		out["readerVersion"], out["inventoryComplete"] = obj["readerVersion"], obj["inventoryComplete"]
		out["unitSummary"] = unitFields(obj["unitSummary"], "unitCount readyUnits singleReadyUnitRef")
		field, keys = "units", "unitRef unitKind name hidden status recordCount columnCount hasGeometry"
		if q.Limit == 0 {
			q.Limit = 64
		}
	case "UNIT":
		if obj["schema"] != "ouf.source-unit-profile.v1" || obj["view"] != "UNIT" || obj["unitRef"] != q.UnitRef || (obj["status"] != "READY" && !(api && obj["status"] == "REJECTED")) {
			return nil, analysis.ErrProfile
		}
		for k, v := range unitFields(obj, "view unitRef unitKind unitName status recordModel schemaHash columnsHash limitsProfile recordCount columnCount offset") {
			out[k] = v
		}
		out["keys"] = unitFields(obj["keys"], "declared candidates")
		out["geometry"] = nil
		if obj["geometry"] != nil {
			g := unitFields(obj["geometry"], "column geometryType dimensions srsId sourceCrs")
			if geometry, ok := obj["geometry"].(map[string]any); ok && geometry["extent"] != nil {
				if extent := projectExtent(geometry["extent"]); extent != nil {
					g["extent"] = extent
				}
			}
			out["geometry"] = g
		}
		params := map[string]any{}
		source, _ := obj["readParameters"].(map[string]any)
		for format, fields := range map[string]string{"csv": "delimiter encoding headerRow", "xlsx": "sheet sheetIndex headerRow dateSystem timeZone cellText", "geopackage": "layer geometryColumn sourceCrs"} {
			if source[format] != nil {
				params[format] = unitFields(source[format], fields)
			}
		}
		if api {
			params = map[string]any{"api": unitFields(source["api"], "collection schemaVersion fieldsSha256 deltaMode pageSize")}
		}
		out["readParameters"] = params
		field, keys = "columns", "ordinal name nativeType dataType baseType nullable distinctCount role"
		if !manifest.CodelistEnabled() {
			field, keys = "columns", "ordinal name nativeType dataType baseType nullable distinctCount distinctValues distinctValuesComplete distinctValuesCursor role"
		}
		if csv || params["csv"] != nil {
			csv = true
			keys = csvPreviewColumns
		}
		if api {
			keys = "ordinal name nativeType dataType baseType nullable role"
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

	if field == "columns" && q.DistinctValuesCursor == "" {
		if meta.Offset == nil || *meta.Offset != q.Offset || len(rows) == 0 || end > meta.ColumnCount || meta.ColumnCount > 1024 || *meta.HasMore != (end < meta.ColumnCount) {
			return nil, analysis.ErrProfile
		}
	}
	compact := !api && q.View == "UNIT" && analysis.FileBatchUnit(q.UnitRef) && analysis.FileUnitBatchEnabled() && q.DistinctValuesCursor == ""
	if api && manifest.RowModelEnabled() && q.PracticeRef != "" && q.View == "UNIT" {
		compact = true
		rows = rows[:min(len(rows), analysis.BatchMaxItems)]
	} else if compact {
		keys = "ordinal name nativeType dataType baseType nullable distinctCount role"
		rows = rows[:min(len(rows), analysis.BatchMaxItems)]
	}
	for i, item := range rows {
		row := unitFields(item, keys)
		if row == nil {
			return nil, analysis.ErrProfile
		}
		if field == "units" && row["status"] != "READY" && row["status"] != "REJECTED" {
			return nil, analysis.ErrProfile
		}
		if field == "units" && row["status"] == "REJECTED" {
			rejection := unitFields(item.(map[string]any)["rejection"], "code at")
			if row["unitKind"] == "LAYER" {
				delete(rejection, "at")
				code, _ := rejection["code"].(string)
				if message := nextstep.UnitRejectionMessage(code); message != "" {
					rejection["message"] = message
				}
			}
			row["rejection"] = rejection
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
			if !api && !csv {
				if examples := analysis.PreviewExamples(obj, item.(map[string]any), 5); len(examples) != 0 {
					row["examples"] = examples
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
		if name, ok := out["unitName"].(string); ok {
			out["unitName"] = batchTextPrefix(name, 160)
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
			if len(rows) == 1 {
				row := rows[0].(map[string]any)
				_, examples := row["examples"]
				_, keyDetails := out["keys"]
				if examples || keyDetails {
					delete(row, "examples")
					delete(out, "keys")
					continue
				}
			}
			rows = rows[:len(rows)-1]
		}
		return nil, analysis.ErrCapacity
	}
	out[field] = rows
	return json.Marshal(out)
}

func projectExtent(value any) map[string]any {
	extent := unitFields(value, "minX minY maxX maxY")
	for _, key := range []string{"minX", "minY", "maxX", "maxY"} {
		n, ok := extent[key].(json.Number)
		if !ok {
			return nil
		}
		if _, err := strconv.ParseFloat(n.String(), 64); err != nil {
			return nil
		}
	}
	return extent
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
