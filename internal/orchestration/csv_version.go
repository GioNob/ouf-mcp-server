package orchestration

import (
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// This exchange has its own closed refusals. In particular a 422 is not a
// vocabulary abstention, and neither owner prose nor instructions are public.
func CSVVersionRequest(op RowOperation, id string, args []byte) bool {
	if !manifest.CSVVersionEnabled() {
		return false
	}
	if op == RowDestinations {
		return id == "ouf.managed-source.onboarding.read"
	}
	if id != "ouf.managed-source.onboarding.create" {
		return false
	}
	var q struct {
		Contract    string
		Destination json.RawMessage
	}
	return json.Unmarshal(args, &q) == nil && q.Contract == "ouf.row-model.v2" && q.Destination != nil
}

func CSVVersionCode(code string) bool {
	switch code {
	case "ROW_ARGUMENTS", "IDEMPOTENCY_KEY_REUSE", "CSV_AUTHORITY", "CSV_DRIFT", "CSV_HASH", "CSV_REF", "CSV_COUNTS", "CSV_ROLE", "CSV_VISIBILITY", "CSV_WITHDRAWN", "CSV_COMPARISON", "CSV_GROUP_CONFLICT", "CSV_BASE_CHANGED", "CSV_EXPIRED", "CSV_INCOMPLETE", "CSV_UNCERTAIN", "CSV_CANCELLED", "UDP_LOT_TOO_LARGE", "CSV_BLOCKED", "CSV_ALL_ROWS_QUARANTINED", "PUBLISHED_DATA_CHANGED", "UDP_OBJECT_NOT_VISIBLE", "CSV_REPLACEMENT_CONFIRMATION", "CSV_KEY_CHANGE", "CSV_RENAME", "ROW_EXECUTION_PINS", "CSV_LOCAL_KEY_USAGE", "CSV_LOCAL_KEY_INVALID", "CSV_LOCAL_KEY_MATERIALIZED", "CSV_RECORD_PROPERTY_REQUIRED", "CSV_PROFILE":
		return true
	}
	return false
}

func CSVVersionResponse(r GatewayResponse) GatewayResponse {
	if r.CredentialWait {
		return r
	}
	if ExchangeTransient(r.Status, nil) {
		return exchangeResponse(r)
	}
	if r.Status >= 400 && r.Status < 500 {
		var refusal struct{ Status, Code string }
		code := "CSV_BLOCKED"
		if r.Status == 401 || r.Status == 403 {
			code = "CSV_AUTHORITY"
		} else if strictjson.Valid(r.Body) && json.Unmarshal(r.Body, &refusal) == nil && refusal.Status == "REJECTED" && CSVVersionCode(refusal.Code) {
			code = refusal.Code
		} else if r.Problem != nil && CSVVersionCode(r.Problem.Code) {
			code = r.Problem.Code
		}
		r.Body, r.RetryAfter, r.Problem = nil, "", &Problem{Status: r.Status, Code: code}
	}
	return r
}
