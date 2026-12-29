// Package fileprivacy defines the public subset of file owner observations.
// Neither transport success nor a previously stored observation proves that
// the payload is safe for chat, discovery or the attempt ledger.
package fileprivacy

import (
	"bytes"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/rowjson"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
	"github.com/google/uuid"
)

type Object = map[string]any

func Decode(raw []byte) Object {
	var o Object
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !strictjson.Valid(raw) || d.Decode(&o) != nil {
		return nil
	}
	return o
}

// A replay may also carry a local observation code. These labels concern
// storage only and cannot be asserted by a service in a fresh response.
func SavedCode(code string) string {
	if code == "" || one(code, "SUCCEEDED OWNER_OUTCOME_UNCERTAIN OWNER_NETWORK_INTERRUPTED OWNER_RESULT_INVALID") {
		return code
	}
	return Code(code)
}

func Code(value any) string {
	code, _ := value.(string)
	switch code {
	case "ONB_UNIT_SCHEMA_CHANGED", "ONB_UNIT_PROFILE_CHANGED", "ONB_PROFILE_UNIT_NOT_FOUND", "ONB_UNIT_REJECTED",
		"ONB_UNIT_SELECTION_CHANGED", "ONB_UNIT_ALREADY_BOUND", "ONB_UNIT_ASSET_ALREADY_BOUND", "ONB_UNIT_PROFILE_OUTDATED",
		"ONB_UNIT_FORMAT_UNSUPPORTED", "ONB_FILE_MEDIA_TYPE_MISMATCH", "ONB_FILE_MEDIA_TYPE_UNSUPPORTED", "ONB_FILE_LIMIT_EXCEEDED",
		"ONB_READ_OPTIONS_UNSUPPORTED", "ONB_FILE_PROFILE_NOT_FOUND", "ONB_FILE_PROFILE_FAILED", "ONB_PROFILE_LEASE_EXHAUSTED",
		"ONB_HEADER_NOT_CONFIRMED", "ONB_HANDOFF_UNKNOWN", "ONB_BAD_REQUEST", "ONB_REVISION_CSV_INCOMPATIBLE",
		"ONB_REVISION_PRECONDITION", "ONB_REVISION_PARENT_DRIFT", "ONB_REVISION_ASSET_SOURCE_CONFLICT", "ONB_SCHEMA_ISSUE_NOT_OPEN",
		"OWNER_MAPPING_INVALID", "SOURCE_REVIEW_READ_REQUIRED", "SOURCE_UNAVAILABLE", "ANALYSIS_AUTHORITY_UNAVAILABLE", "IDEMPOTENCY_KEY_REUSE",
		"DELEGATION_REQUIRED", "TENANT_MISMATCH", "CAPABILITY_NOT_DECLARED", "ACTOR_NOT_ALLOWED", "SCOPE_MISSING",
		"DATA_LABEL_REQUIRED", "HUMAN_REQUIRED", "EXPLICIT_DENY", "NO_APPLICABLE_GRANT", "STALE_POLICY_BUNDLE", "NO_POLICY_BUNDLE",
		"NOT_AUTHORIZED", "FILE_FORMAT_REFUSED", "FILE_SIZE_REFUSED", "FILE_SELECTION_PENDING",
		"GPKG_METADATA_MISSING", "GPKG_MULTIPLE_GEOMETRY_COLUMNS", "GPKG_GEOMETRY_3D", "GPKG_PRIMARY_KEY_INVALID", "GPKG_CRS_UNDECLARED",
		"XLSX_HEADER_INVALID", "XLSX_MERGED_CELLS", "XLSX_FORMULA_WITHOUT_CACHED_VALUE", "XLSX_CELL_ERROR", "XLSX_DATA_OUTSIDE_HEADER",
		"XLSX_DATE_OUT_OF_RANGE", "XLSX_TIME_ZONE_UNDECLARED", "XLSX_ROW_LIMIT", "XLSX_COLUMN_LIMIT", "XLSX_EMPTY_SHEET":
		return code
	}
	return "OWNER_REQUEST_FAILED"
}

var (
	unit    = regexp.MustCompile(`^(table|sheet|layer):(0|[1-9][0-9]{0,3})$`)
	hash    = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	version = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)
	crs     = regexp.MustCompile(`^EPSG:[1-9][0-9]{0,8}$`)
)

func id(s string) bool {
	v, err := uuid.Parse(s)
	return err == nil && v != uuid.Nil && v.String() == s
}

func one(s, values string) bool {
	return s != "" && !strings.Contains(s, " ") && strings.Contains(" "+values+" ", " "+s+" ")
}

const types = "STRING TEXT LONG INTEGER INT DOUBLE FLOAT DECIMAL NUMBER BOOLEAN DATE DATETIME TIMESTAMP TIME GEOMETRY BINARY UNKNOWN"
const timing = "expiresAt waitUntil deadline createdAt startedAt notBefore nextAttemptAt budgetDeadline retryAfterSeconds pollAfterSeconds retryable"
const states = "AWAITING_FILE_SELECTION PENDING STAGED PROFILED QUARANTINED REJECTED CANCELLED EXPIRED FAILED READY QUEUED RUNNING RETRY_WAIT SUCCEEDED BLOCKED PROFILE_AVAILABLE PROFILE_COLUMNS ASSETS"
const ColumnFields = "ordinal name nativeType dataType inferredType inferredDataType type baseType role dataAccessLabel accessLabel redacted dateReader"
const InventoryFields = "unitRef unitKind hidden status columnCount hasGeometry"
const SummaryFields = "unitCount readyUnits singleReadyUnitRef"

func valid(k string, v any) bool {
	s, _ := v.(string)
	switch k {
	case "reasonCode":
		return one(s, "PROFILE_READY COLUMN_PAGE PROFILE_PENDING PROFILE_FAILED ASSET_LIST UPLOAD_PENDING UPLOAD_STAGED OWNER_ERROR")
	case "diagnosticCategory":
		return one(s, "PROFILE_LIMIT_EXCEEDED PROFILE_FAILED")
	case "scope":
		return s == "VERIFIED_TENANT_OWNER"
	case "historicalCoverage":
		return s == "UPLOAD_OR_REVIEW_RECEIPTS"
	case "delimiter":
		return s == "," || s == ";" || s == "|" || s == "\t"
	case "encoding":
		return one(s, "UTF-8 ISO-8859-1 windows-1252")
	case "assetId", "profileId", "handoffId", "jobId", "resultRef", "nextAfterAssetId", "challengeId", "onboardingVersionId", "parentVersionId":
		return id(s)
	case "schemaHash":
		return hash.MatchString(s)
	case "unitRef", "singleReadyUnitRef":
		return unit.MatchString(s)
	case "schema":
		return one(s, "ouf.source-unit-profile.v1 ouf.source-unit-inventory.v1")
	case "sourceKind":
		return s == "FILE"
	case "view":
		return one(s, "UNIT UNITS COLUMNS ASSETS")
	case "unitKind":
		return one(s, "SHEET TABLE LAYER")
	case "recordModel":
		return one(s, "ONE_ROW_ONE_SOURCE_OBJECT ONE_FEATURE_ONE_SOURCE_OBJECT")
	case "format":
		return one(s, "CSV XLS XLSX ACCESS GPKG GEOPACKAGE SHAPEFILE SHP")
	case "mediaType":
		return one(s, "text/csv application/vnd.ms-excel application/vnd.openxmlformats-officedocument.spreadsheetml.sheet application/geopackage+sqlite3 application/zip application/x-msaccess application/msaccess")
	case "state", "status", "workflowState":
		return one(s, states)
	case "phase":
		return one(s, "ACTIVE EXPIRING EXPIRED DELETED")
	case "observationVersion":
		return version.MatchString(s)
	case "issuedAt", "uploadedAt", "visibleSince", "expiresAt", "waitUntil", "deadline", "createdAt", "startedAt", "notBefore", "nextAttemptAt", "budgetDeadline":
		at, err := time.Parse(time.RFC3339Nano, s)
		return err == nil && !at.IsZero()
	case "profileVersion", "columnCount", "ordinal", "unitCount", "readyUnits", "offset", "limit", "nextOffset", "retryAfterSeconds", "pollAfterSeconds", "revision", "version", "lockVersion", "srsId":
		n, ok := v.(json.Number)
		if !ok {
			return false
		}
		i, err := n.Int64()
		return err == nil && i >= 0 && i < 1<<53 && (k != "profileVersion" || i > 0)
	case "hasGeometry", "hidden", "hasMore", "redacted", "retryable", "legacy", "metadataTruncated", "inventoryComplete", "humanApprovalRequired", "replay":
		_, ok := v.(bool)
		return ok
	case "name":
		return strings.TrimSpace(s) != "" && !strings.ContainsRune(s, 0) && len([]rune(s)) <= 2000
	case "nativeType", "dataType", "inferredType", "inferredDataType", "type", "baseType":
		return one(strings.ToUpper(s), types)
	case "role":
		return one(s, "ATTRIBUTE GEOMETRY KEY IDENTIFIER PRIMARY_KEY")
	case "accessLabel", "dataAccessLabel":
		return one(s, "OPEN PUBLIC INTERNAL RESTRICTED SENSITIVE CONFIDENTIAL")
	case "dateReader":
		return one(s, "DATE_ISO_V1 DATE_DMY_V1 DATE_DMY_DASH_V1")
	case "sourceCrs":
		return crs.MatchString(s)
	case "geometryType":
		return one(s, "POINT LINESTRING POLYGON MULTIPOINT MULTILINESTRING MULTIPOLYGON GEOMETRY GEOMETRYCOLLECTION")
	case "dimensions":
		return one(s, "XY XYZ XYM XYZM")
	}
	return false
}

func fields(value any, keys string) Object {
	obj, ok := value.(Object)
	if !ok {
		return nil
	}
	out := Object{}
	for _, k := range strings.Fields(keys) {
		if v, ok := obj[k]; ok && valid(k, v) {
			out[k] = v
		}
	}
	return out
}

func Column(v any) Object { return fields(v, ColumnFields) }

func publicColumn(v any) Object {
	return fields(v, "ordinal name dataType baseType role dateReader dataAccessLabel")
}

func Handoff(o Object, base string) Object {
	out := fields(o, "handoffId issuedAt waitUntil observationVersion state")
	link, _ := o["pickerUrl"].(string)
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawPath != "" || out["state"] != "PENDING" || len(out) != 5 {
		return nil
	}
	if u.Path != "/trusted-human/managed-files/" || link != base+"?handoff="+out["handoffId"].(string) {
		return nil
	}
	issued, _ := time.Parse(time.RFC3339Nano, out["issuedAt"].(string))
	until, _ := time.Parse(time.RFC3339Nano, out["waitUntil"].(string))
	if !until.After(issued) {
		return nil
	}
	out["pickerUrl"] = link
	return out
}

// Explicit negatives, malformed flags and contradictory flags always win.
// Only formats with an intrinsic schema can supply names without confirmation.
func negativeHeader(o Object) bool {
	for key, want := range map[string]bool{"headerConfirmed": true, "headerConfirmationRequired": false, "headerUncertain": false} {
		if value, ok := o[key]; ok && value != want {
			return true
		}
	}
	return false
}

// An inventory never supplies headings. A page attests only its own names;
// the consumer must also bind identity, offsets and hash across pages.
func profileDigest(o Object) bool {
	if o["reasonCode"] != "PROFILE_READY" || o["headerConfirmationRequired"] == true {
		return true
	}
	cols, ok := o["columns"].([]any)
	if !ok {
		return false
	}
	public := make([]any, 0, len(cols))
	for _, c := range cols {
		public = append(public, publicColumn(c))
	}
	layers := []any{}
	meta, _ := o["metadata"].(Object)
	if rows, ok := meta["layers"].([]any); ok {
		for _, v := range rows {
			layer, ok := v.(Object)
			if !ok {
				return false
			}
			part := fields(layer, "unitRef status")
			columns(part, layer)
			layers = append(layers, part)
		}
	}
	h, err := rowjson.Hash([]any{public, layers})
	return err == nil && h == o["schemaHash"]
}

func positiveSchema(o Object) bool {
	if !valid("schemaHash", o["schemaHash"]) || !valid("profileId", o["profileId"]) || !valid("profileVersion", o["profileVersion"]) {
		return false
	}
	if o["reasonCode"] != "COLUMN_PAGE" && o["reasonCode"] != "PROFILE_READY" {
		return false
	}
	rows, ok := o["columns"].([]any)
	if !ok || len(rows) == 0 {
		return false
	}
	for _, v := range rows {
		col := Column(v)
		if col["name"] == nil || col["dataType"] == nil {
			return false
		}
	}
	return true
}
func HeaderPending(o Object) bool {
	if negativeHeader(o) || o["format"] == "CSV" && (o["reasonCode"] == "HUMAN_DECISION_PENDING" || o["reasonCode"] == "WAIT_DEADLINE_EXPIRED") || !profileDigest(o) {
		return true
	}
	meta, _ := o["metadata"].(Object)
	for _, list := range []any{o["units"], meta["layers"]} {
		rows, _ := list.([]any)
		for _, v := range rows {
			row, _ := v.(Object)
			if negativeHeader(row) {
				return true
			}
		}
	}
	if rows, ok := o["columns"].([]any); (o["reasonCode"] == "COLUMN_PAGE" || o["reasonCode"] == "PROFILE_READY") && ok && (len(rows) > 0 || meta["layers"] == nil) {
		return !positiveSchema(o)
	}
	if o["headerConfirmed"] == true {
		return false
	}
	if o["schema"] == "ouf.source-unit-inventory.v1" && o["units"] != nil && o["columns"] == nil && o["metadata"] == nil {
		return false
	}
	if o["columns"] == nil && o["units"] == nil && o["metadata"] == nil && o["unitSummary"] == nil {
		return false
	}
	ref, _ := o["unitRef"].(string)
	format, _ := o["format"].(string)
	origin, _ := o["origin"].(Object)
	media, _ := origin["mediaType"].(string)
	if media == "" {
		media, _ = o["mediaType"].(string)
	}
	if one(format, "CSV XLS XLSX") || strings.HasPrefix(ref, "sheet:") || ref == "table:0" || o["unitKind"] == "SHEET" || one(media, "text/csv application/vnd.ms-excel application/vnd.openxmlformats-officedocument.spreadsheetml.sheet") {
		return true
	}
	return !(strings.HasPrefix(ref, "layer:") && unit.MatchString(ref) || one(format, "GEOPACKAGE GPKG SHAPEFILE SHP ACCESS") || media == "application/geopackage+sqlite3")
}

// The whole sentence is fixed: only its numbers and the thing counted change.
var fileLimitText = regexp.MustCompile(`\AIl file CSV ha [0-9.]{1,15} (?:righe|celle, contate come righe per colonne), ma questa installazione ne accetta al massimo [0-9.]{1,10}\. ` +
	`Dividilo in file più piccoli e caricali uno alla volta, oppure chiedi all'amministratore di aumentare il limite\.\z`)

func LimitReason(obj Object) bool {
	text, ok := obj["message"].(string)
	return ok && obj["errorCode"] == "ONB_FILE_LIMIT_EXCEEDED" && fileLimitText.MatchString(text)
}

func columns(out, src Object) {
	if rows, ok := src["columns"].([]any); ok {
		safe := make([]any, 0, len(rows))
		for _, v := range rows {
			if src["reasonCode"] == "COLUMN_PAGE" || src["reasonCode"] == "PROFILE_READY" {
				safe = append(safe, publicColumn(v))
			} else {
				safe = append(safe, Column(v))
			}
		}
		out["columns"] = safe
	}
}

func rejection(out, src Object) {
	if r, ok := src["rejection"].(Object); ok {
		out["rejection"] = Object{"code": Code(r["code"])}
	}
}

// Cached wait envelopes predate the current profile schema. Asset listings
// can have neither a view discriminator nor a continuation on their last page.
func Cached(o Object) (Object, bool) {
	code, _ := o["code"].(string)
	// An execution draft also binds the asset and onboarding version.
	// Keep it on the onboarding projection so deferred checks remain visible.
	_, checks := o["deferredReaderChecks"].([]any)
	executionDraft := checks && o["reasonCode"] == "EXECUTION_PROPOSAL_REQUIRED" &&
		(o["workflowState"] == "DRAFT" || o["state"] == "DRAFT") && o["allowedActions"] != nil
	switch {
	case o["newColumns"] != nil || o["compositions"] != nil || o["parentVersionId"] != nil || o["assetRef"] != nil && o["onboardingVersionId"] != nil && !executionDraft:
		return Revision(o, nil), true
	case code == "ONB_UNIT_REJECTED":
		return Problem(o, nil, code), true
	case strings.HasPrefix(code, "ONB_REVISION_") || strings.HasPrefix(code, "ONB_FILE_") || code == "OWNER_REQUEST_FAILED" && o["diagnostics"] != nil:
		return Problem(o, nil, code), true
	case o["issuedAt"] != nil && o["observationVersion"] != nil || isProfile(o):
		return Profile(o), true
	}
	return nil, false
}

func isProfile(o Object) bool {
	if o["jobId"] != nil || o["handoffId"] != nil || o["format"] != nil || o["units"] != nil || o["assets"] != nil || o["nextAfterAssetId"] != nil || o["view"] == "ASSETS" || o["view"] == "UNIT" || o["view"] == "COLUMNS" {
		return true
	}
	if items, ok := o["items"].([]any); ok {
		for _, v := range items {
			row, _ := v.(Object)
			if row["assetId"] != nil || row["profileJob"] != nil || row["fileExpiry"] != nil {
				return true
			}
		}
	}
	return o["columns"] != nil && o["analysisId"] == nil
}

// ProfileRead accepts only the configured THS page for this exact pair.
// The owner's next.arguments is a selector, never a public wait credential.
func ProfileRead(o, request Object, base string) Object {
	out := Profile(o)
	if o["format"] != "CSV" || o["headerConfirmationRequired"] != true || o["actor"] != "HUMAN_THS" ||
		out["waitUntil"] == nil || out["profileVersion"] == nil {
		return out
	}
	switch out["workflowState"] {
	case "PROFILE_AVAILABLE", "PROFILE_COLUMNS", "SUCCEEDED":
	default:
		return out
	}
	if o["reasonCode"] != "HUMAN_DECISION_PENDING" && o["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
		return out
	}
	asset, _ := out["assetId"].(string)
	profile, _ := out["profileId"].(string)
	if asset == "" || profile == "" || request["assetId"] != nil && request["assetId"] != asset ||
		request["profileId"] != nil && request["profileId"] != profile ||
		o["resultRef"] != nil && o["resultRef"] != profile || request["jobId"] != nil && out["jobId"] != request["jobId"] {
		return nil
	}
	link, _ := o["reviewUrl"].(string)
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawPath != "" ||
		u.Path != "/trusted-human/managed-files/" || link != base+"?assetId="+asset+"&profileId="+profile {
		return out
	}
	out["reviewUrl"], out["actor"], out["reasonCode"] = link, o["actor"], o["reasonCode"]
	if actions, ok := o["allowedActions"].([]any); ok && len(actions) == 2 && actions[0] == "WAIT_HUMAN_REVIEW" && actions[1] == "READ_AGAIN" {
		out["allowedActions"] = actions
	}
	return out
}

func Profile(o Object) Object {
	out := fields(o, "reasonCode diagnosticCategory scope historicalCoverage schema sourceKind assetId profileId profileVersion jobId resultRef format view workflowState status state schemaHash columnCount offset limit hasMore nextOffset nextAfterAssetId unitRef unitKind recordModel handoffId observationVersion mediaType issuedAt legacy metadataTruncated inventoryComplete "+timing)
	for _, key := range []string{"code", "errorCode"} {
		if v, exists := o[key]; exists {
			out[key] = Code(v)
		}
	}
	for _, k := range []string{"resultRef", "nextOffset"} {
		if v, ok := o[k]; ok && v == nil {
			out[k] = nil
		}
	}
	if actions, ok := o["allowedActions"].([]any); ok && len(actions) == 1 && (actions[0] == "READ_AGAIN" || actions[0] == "NONE") {
		out["allowedActions"] = actions
	}
	if out["code"] == "ONB_UNIT_REJECTED" && o["status"] == json.Number("422") {
		out["status"] = o["status"]
		out["workflowState"] = "ERROR"
		rejection(out, o)
	}
	if summary := fields(o["unitSummary"], SummaryFields); summary != nil {
		out["unitSummary"] = summary
	}
	if meta := fields(o["metadata"], "encoding delimiter"); meta != nil {
		out["metadata"] = meta
	}
	if LimitReason(o) {
		out["message"] = o["message"]
	}
	if origin := fields(o["origin"], "assetId mediaType"); origin != nil {
		out["origin"] = origin
	}
	if HeaderPending(o) {
		out["headerConfirmationRequired"] = true
		if o["headerConfirmationRequired"] == true && (o["reasonCode"] == "COLUMN_PAGE" || o["reasonCode"] == "PROFILE_READY") {
			columns(out, o)
			rows, _ := out["columns"].([]any)
			for _, v := range rows {
				delete(v.(Object), "name")
			}
		}
	} else {
		if o["headerConfirmed"] == true {
			out["headerConfirmed"] = true
		}
		columns(out, o)
		if summary := fields(o["unitSummary"], SummaryFields); summary != nil {
			out["unitSummary"] = summary
		}
		if geo := fields(o["geometry"], "geometryType dimensions srsId sourceCrs"); geo != nil {
			out["geometry"] = geo
		}
		meta, _ := o["metadata"].(Object)
		if layers, ok := meta["layers"].([]any); ok {
			safe := []any{}
			for _, row := range layers {
				if layer, ok := row.(Object); ok {
					part := fields(layer, "unitRef status")
					columns(part, layer)
					safe = append(safe, part)
				}
			}
			out["metadata"] = Object{"layers": safe}
		}
	}
	for _, key := range []string{"items", "assets", "units"} {
		rows, ok := o[key].([]any)
		if !ok {
			continue
		}
		safe := make([]any, 0, len(rows))
		for _, v := range rows {
			row, ok := v.(Object)
			if !ok {
				return nil
			}
			if key == "units" {
				item := fields(row, InventoryFields)
				rejection(item, row)
				safe = append(safe, item)
				continue
			}
			item := fields(row, "assetId profileId profileVersion format status workflowState createdAt mediaType uploadedAt")
			if job := fields(row["profileJob"], "jobId status resultRef"); job != nil {
				item["profileJob"] = job
			}
			if expiry := fields(row["fileExpiry"], "phase expiresAt"); expiry != nil {
				item["fileExpiry"] = expiry
			}
			safe = append(safe, item)
		}
		out[key] = safe
	}
	return out
}
