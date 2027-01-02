package orchestration

import (
	"encoding/json"
	"regexp"

	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// This exchange has its own closed refusals. In particular a 422 is not a
// vocabulary abstention, and neither owner prose nor instructions are public.
func CSVVersionRequest(op RowOperation, id string, args []byte) bool {
	if !manifest.CSVVersionEnabled() {
		return false
	}
	if op.DestinationRead() {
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

var selectionAnalysis = regexp.MustCompile(`^[0-9a-f]{64}$`)

func DestinationArguments(op RowOperation, raw []byte) bool {
	if op == RowDestinations {
		return string(raw) == "{}"
	}
	if op != RowDestinationSelection {
		return false
	}
	o := fileprivacy.Decode(raw)
	if len(o) == 1 {
		ref, _ := o["selectionRef"].(string)
		return validPractice(ref)
	}
	id, _ := o["analysisId"].(string)
	key, _ := o["commandKey"].(string)
	n, _ := o["selectionRevision"].(json.Number)
	rev, err := n.Int64()
	return len(o) == 3 && selectionAnalysis.MatchString(id) && validPractice(key) && err == nil && rev > 0 && rev < 1<<53
}

func CSVVersionCode(code string) bool {
	switch code {
	case "ROW_SIZE":
		return true
	case CSVVersionInvalid, "ROW_ARGUMENTS", "IDEMPOTENCY_KEY_REUSE", "CSV_AUTHORITY", "CSV_DRIFT", "CSV_HASH", "CSV_REF", "CSV_COUNTS", "CSV_ROLE", "CSV_VISIBILITY", "CSV_WITHDRAWN", "CSV_COMPARISON", "CSV_GROUP_CONFLICT", "CSV_BASE_CHANGED", "CSV_EXPIRED", "CSV_INCOMPLETE", "CSV_UNCERTAIN", "CSV_CANCELLED", "UDP_LOT_TOO_LARGE", "CSV_BLOCKED", "CSV_ALL_ROWS_QUARANTINED", "PUBLISHED_DATA_CHANGED", "UDP_OBJECT_NOT_VISIBLE", "CSV_REPLACEMENT_CONFIRMATION", "CSV_KEY_CHANGE", "CSV_RENAME", "ROW_EXECUTION_PINS", "CSV_LOCAL_KEY_USAGE", "CSV_LOCAL_KEY_INVALID", "CSV_LOCAL_KEY_MATERIALIZED", "CSV_RECORD_PROPERTY_REQUIRED", "CSV_PROFILE":
		return true
	}
	return false
}

// CSVCurrentReceipt tells that this very publication is still the current one.
func CSVCurrentReceipt(body []byte, sourceID, practiceRef, publicationRef string) bool {
	var fields map[string]json.RawMessage
	var v struct {
		State, SourceID, PracticeRef, PublicationRef string
		SequenceNo                                   int64
	}
	if !strictjson.Valid(body) || json.Unmarshal(body, &fields) != nil || len(fields) != 5 || json.Unmarshal(body, &v) != nil {
		return false
	}
	for _, k := range []string{"state", "sourceId", "practiceRef", "publicationRef", "sequenceNo"} {
		if fields[k] == nil {
			return false
		}
	}
	return v.State == "CURRENT" && v.SourceID == sourceID && v.PracticeRef == practiceRef && v.PublicationRef == publicationRef && v.SequenceNo > 0 && v.SequenceNo < 1<<53
}

// csvOpeningReceipt keeps the ledger truthful. It stores only the practice, so
// a success without one must mean that the chosen list is already current.
// Any other success is an unread answer: the same command asks again.
func csvOpeningReceipt(in Invocation, r GatewayResponse) GatewayResponse {
	if in.RowOperation != 0 || r.Status < 200 || r.Status >= 300 || r.Problem != nil || replayResultID(in, r.Body) != nil {
		return r
	}
	var q struct {
		Destination struct{ Mode, SourceID, BasePracticeRef, BasePublicationRef string }
	}
	if d := &q.Destination; json.Unmarshal(in.Arguments, &q) == nil && d.Mode == "REPLACE" && CSVCurrentReceipt(r.Body, d.SourceID, d.BasePracticeRef, d.BasePublicationRef) {
		return r
	}
	return exchangeResponse(GatewayResponse{Status: 502, BackendRequestID: r.BackendRequestID})
}

func CSVVersionResponse(r GatewayResponse) GatewayResponse {
	if r.CredentialWait {
		return r
	}
	// A versioned opening can pass here twice (HTTP and admission).
	if r.Status == 403 && (r.Problem == nil || r.Problem.Code == "") {
		var problem struct{ Code string }
		if !strictjson.Valid(r.Body) || json.Unmarshal(r.Body, &problem) != nil || problem.Code == "" {
			r.Status = 503
		}
	}
	if invalidDocument(r, CSVVersionInvalid) {
		r.Status = 422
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
