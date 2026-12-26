package kernel

import (
	"encoding/json"
	"log/slog"
	"regexp"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

var csvVisibleHash = regexp.MustCompile("^sha256:[0-9a-f]{64}$")

func validCSVLinks(raw []byte) bool {
	var fields map[string]json.RawMessage
	var unit string
	var count *int64
	return len(raw) <= 4096 && analysis.ValidEvidenceJSON(raw) && json.Unmarshal(raw, &fields) == nil && len(fields) == 2 &&
		json.Unmarshal(fields["unit"], &unit) == nil && unit == "LINKS" &&
		json.Unmarshal(fields["count"], &count) == nil && count != nil && *count >= 0
}

// csvReceipt separates what proves the publication from what informs the
// person. The first six fields say which data this person can read: one that
// is missing or wrong refuses the receipt. The rows in quarantine and any
// field that we do not know decide nothing. They are left out with one line
// of log without values, and the person still reads the data.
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
	var held *int64
	if json.Unmarshal(fields["heldRows"], &held) == nil && held != nil && *held >= 0 && *held <= contracts.MaxFileRows {
		out["heldRows"] = fields["heldRows"]
	} else {
		slog.Warn("CSV_RECEIPT_FIELD_IGNORED", "field", "heldRows")
	}
	if len(fields) > 7 || len(fields) == 7 && fields["heldRows"] == nil {
		slog.Warn("CSV_RECEIPT_FIELD_IGNORED", "field", "unknown")
	}
	body, err := json.Marshal(out)
	return body, err == nil
}
