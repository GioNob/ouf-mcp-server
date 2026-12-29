package fileprivacy

import (
	"encoding/json"
	"regexp"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// A publication is an opaque reference (legacy slug, UUID or OUF URN).
// Never synthesize one from a label or use one as display text.
var publication = regexp.MustCompile(`^(?:urn:ouf:publication:[A-Za-z0-9._:-]+|[a-z0-9][a-z0-9.-]*)$`)

// Keep an invalid entry as null so the caller can flag a partial list without
// losing valid siblings or silently treating an unreadable list as empty.
func Destinations(raw []byte) []byte {
	var rows []any
	if len(raw) > 65536 || !strictjson.Valid(raw) || json.Unmarshal(raw, &rows) != nil || rows == nil {
		return nil
	}
	for i, v := range rows {
		row, _ := v.(Object)
		rows[i] = nil
		if code, present := row["reasonCode"]; present {
			if _, selector := row["destination"]; !selector && code == "CSV_BEFORE_VERSIONS" {
				rows[i] = Object{"reasonCode": code}
			}
			continue
		}
		d, _ := row["destination"].(Object)
		source, _ := d["sourceId"].(string)
		practice, _ := d["basePracticeRef"].(string)
		ref, _ := d["basePublicationRef"].(string)
		if d["mode"] != "REPLACE" || len(source) != 40 || source[:4] != "csv-" || !id(source[4:]) || !id(practice) || len(ref) > 512 || !publication.MatchString(ref) || !valid("visibleSince", row["visibleSince"]) {
			continue
		}
		rows[i] = Object{"visibleSince": row["visibleSince"], "destination": Object{"mode": "REPLACE", "sourceId": source, "basePracticeRef": practice, "basePublicationRef": ref}}
	}
	out, _ := json.Marshal(rows)
	return out
}
