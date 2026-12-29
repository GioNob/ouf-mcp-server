package kernel

import (
	"encoding/json"
	"log/slog"
	"regexp"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

var csvVisibleHash = regexp.MustCompile("^sha256:[0-9a-f]{64}$")

func optionalTruncation(fields map[string]json.RawMessage) int {
	v, ok := fields["truncated"]
	if !ok {
		return 0
	}
	if string(v) == "true" || string(v) == "false" {
		return 1
	}
	return -1
}

func validCSVLinks(raw []byte) bool {
	var fields map[string]json.RawMessage
	var unit string
	var count *int64
	return len(raw) <= 4096 && analysis.ValidEvidenceJSON(raw) && json.Unmarshal(raw, &fields) == nil && optionalTruncation(fields) >= 0 && len(fields) == 2+optionalTruncation(fields) &&
		json.Unmarshal(fields["unit"], &unit) == nil && unit == "LINKS" &&
		json.Unmarshal(fields["count"], &count) == nil && count != nil && *count >= 0
}

// The versioned receipt is closed. Only legacy reads may omit heldRows
// or ignore extra fields after validating the six publication fields.
func csvReceipt(raw []byte, publication string) ([]byte, bool) {
	var fields map[string]json.RawMessage
	var receipt struct {
		PublicationRef, LotID, VisibleHash, State string
		SequenceNo, Count                         int64
	}
	if len(raw) > 4096 || !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil {
		return nil, false
	}
	out := map[string]json.RawMessage{}
	for _, key := range []string{"publicationRef", "lotId", "sequenceNo", "visibleHash", "count", "state"} {
		if fields[key] == nil {
			return nil, false
		}
		out[key] = fields[key]
	}
	proof, err := json.Marshal(out)
	if err != nil || json.Unmarshal(proof, &receipt) != nil {
		return nil, false
	}
	if publication == "" || receipt.PublicationRef != publication || !analysis.CanonicalUUID(receipt.LotID) || receipt.LotID == "00000000-0000-0000-0000-000000000000" || receipt.SequenceNo <= 0 || !csvVisibleHash.MatchString(receipt.VisibleHash) || receipt.Count <= 0 || receipt.Count > contracts.MaxFileRows || receipt.State != "VISIBLE" {
		return nil, false
	}
	extra := optionalTruncation(fields)
	if extra < 0 {
		return nil, false
	}
	if extra == 1 {
		out["truncated"] = fields["truncated"]
	}
	var held *int64
	validHeld := json.Unmarshal(fields["heldRows"], &held) == nil && held != nil && *held >= 0 && *held <= contracts.MaxFileRows
	if manifest.CSVVersionEnabled() && (len(fields) != 7+extra || receipt.SequenceNo >= 1<<53 || !analysis.CSVPublicationRef(publication) || receipt.Count > 1000000 || !validHeld || *held > 1000000) {
		return nil, false
	}
	if validHeld {
		out["heldRows"] = fields["heldRows"]
	} else {
		slog.Warn("CSV_RECEIPT_FIELD_IGNORED", "field", "heldRows")
	}
	if len(fields) > 7+extra || len(fields) == 7+extra && fields["heldRows"] == nil {
		slog.Warn("CSV_RECEIPT_FIELD_IGNORED", "field", "unknown")
	}
	body, err := json.Marshal(out)
	return body, err == nil
}
