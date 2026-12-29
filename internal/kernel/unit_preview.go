package kernel

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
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
		View, Status               string
		HeaderConfirmationRequired bool
		Origin                     struct{ AssetID string }
	}
	if json.Unmarshal(raw, &result) != nil || result.HeaderConfirmationRequired || result.View != "UNIT" || result.Status != "READY" || result.UnitRef != selector.UnitRef {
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
			safe := fileprivacy.Problem(fileprivacy.Decode(body), nil, p.Code)
			safe["retryable"] = false
			return workflowError(safe)
		}
	}
	return errorResult(p.Code, false)
}

const columnFields = fileprivacy.ColumnFields
const inventoryFields = fileprivacy.InventoryFields
const unitSummaryFields = fileprivacy.SummaryFields

func schemaColumn(value any) nextstep.Object { return fileprivacy.Column(value) }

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

func fileProfile(obj nextstep.Object) nextstep.Object { return fileprivacy.Profile(obj) }

func projectUnitPreview(args, body []byte) ([]byte, error) {
	return projectSchemaPreview(args, body, false)
}

func projectSchemaPreview(args, body []byte, api bool) ([]byte, error) {
	if !api {
		obj := fileprivacy.Decode(body)
		if obj == nil {
			return nil, analysis.ErrProfile
		}
		safe := fileProfile(obj)
		if safe == nil {
			return nil, analysis.ErrProfile
		}
		body, _ = json.Marshal(safe)
	}
	return formatSchemaPreview(args, body, api)
}

// File responses have already passed the owner boundary. This step checks
// the selector, continuity and presentation budget for the requested page.
func formatSchemaPreview(args, body []byte, api bool) ([]byte, error) {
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
		return body, nil
	}
	// The owner replaces a CSV page with a receipt until the header is confirmed.
	// Only the checked receipt from the file boundary may omit page metadata.
	if !api {
		var receipt struct {
			HeaderConfirmationRequired bool
			ReviewURL, ProfileID       string
		}
		if json.Unmarshal(body, &receipt) == nil && receipt.HeaderConfirmationRequired && receipt.ReviewURL != "" && receipt.ProfileID == q.ProfileID {
			return body, nil
		}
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
	if !api && analysis.HeaderPending(obj) {
		return body, nil
	}
	out := scalarFields(obj, "schema sourceKind profileId profileVersion nextOffset hasMore readerVersion inventoryComplete headerConfirmed")
	if !api {
		for _, key := range []string{"reasonCode", "workflowState", "allowedActions"} {
			if v, ok := obj[key]; ok {
				out[key] = v
			}
		}
	}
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
		for k, v := range scalarFields(obj, "view unitRef unitKind status recordModel schemaHash columnCount offset headerConfirmed") {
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
			if api {
				row = scalarFields(item, columnFields+" nullable")
			} else {
				row = schemaColumn(item)
			}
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
		if compact && (api || obj["reasonCode"] != "COLUMN_PAGE") {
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
			if value, present := obj["nextOffset"]; present && value == nil {
				out["nextOffset"] = nil
			} else {
				delete(out, "nextOffset")
			}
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
