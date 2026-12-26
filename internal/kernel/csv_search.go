package kernel

import (
	"encoding/json"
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

func validCSVReceipt(raw []byte, publication string) bool {
	var fields map[string]json.RawMessage
	var receipt struct {
		PublicationRef, LotID, VisibleHash, State string
		SequenceNo, Count                         int64
		HeldRows                                  *int64
	}
	if len(raw) > 4096 || !analysis.ValidEvidenceJSON(raw) || json.Unmarshal(raw, &fields) != nil || len(fields) != 7 || json.Unmarshal(raw, &receipt) != nil {
		return false
	}
	for _, key := range []string{"publicationRef", "lotId", "sequenceNo", "visibleHash", "count", "heldRows", "state"} {
		if fields[key] == nil {
			return false
		}
	}
	return receipt.HeldRows != nil && *receipt.HeldRows >= 0 && publication != "" && receipt.PublicationRef == publication && analysis.CanonicalUUID(receipt.LotID) && receipt.LotID != "00000000-0000-0000-0000-000000000000" && receipt.SequenceNo > 0 && csvVisibleHash.MatchString(receipt.VisibleHash) && receipt.Count > 0 && receipt.Count <= contracts.MaxFileRows && receipt.State == "VISIBLE"
}
