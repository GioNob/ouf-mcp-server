package analysis

import (
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// A practice may omit the asset entirely. Never derive object counts from
// distinct values, held rows or the number visible to the current reader.
type CSVVersionCounts struct {
	Destination                                       CSVDestination
	New, Recognized, Returned, Ceased, Kept, HeldRows int64
}

func versionCounts(raw []byte, p CSVPin) *CSVVersionCounts {
	if !manifest.CSVVersionEnabled() {
		return nil
	}
	var reply struct {
		Asset struct {
			UnitProfileRef UnitProfileRef
			Version        struct {
				CSVDestination
				ConfirmedCounts json.RawMessage
			}
		}
	}
	if json.Unmarshal(raw, &reply) != nil || reply.Asset.UnitProfileRef != p.Unit {
		return nil
	}
	v := reply.Asset.Version
	d := v.CSVDestination
	if !d.valid() || d.Mode == "REPLACE" && (d.SourceID != p.SourceID || p.PracticeRef == d.BasePracticeRef) {
		return nil
	}
	fields, ok := closedFields(v.ConfirmedCounts, "new", "recognized", "returned", "ceased", "kept", "heldRows")
	if !ok {
		return nil
	}
	for _, f := range fields {
		var n int64
		if json.Unmarshal(f, &n) != nil || n < 0 || n > 1000000 {
			return nil
		}
	}
	c := CSVVersionCounts{Destination: d}
	if json.Unmarshal(v.ConfirmedCounts, &c) != nil {
		return nil
	}
	return &c
}

func (c *CSVVersionCounts) For(d *CSVDestination) bool {
	return manifest.CSVVersionEnabled() && c != nil && d != nil && *d == c.Destination
}
