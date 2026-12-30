package fileprivacy

import (
	"encoding/json"
	"regexp"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// A publication is an opaque reference (legacy slug, UUID or OUF URN).
// Never synthesize one from a label or use one as display text.
const PublicationPattern = `^(?:[A-Za-z0-9][A-Za-z0-9_.:-]*:[A-Za-z0-9][A-Za-z0-9_.-]*:sha256:[0-9a-f]{64}|urn:ouf:publication:[A-Za-z0-9._:-]+|[a-z0-9][a-z0-9.-]*)$`

var publication = regexp.MustCompile(PublicationPattern)

func PublicationRef(ref string) bool { return len(ref) <= 512 && publication.MatchString(ref) }

func ValidReplacement(source, practice, ref string) bool {
	return len(source) == 40 && source[:4] == "csv-" && id(source[4:]) && id(practice) && PublicationRef(ref)
}

func destination(d Object) bool {
	if d["mode"] == "NEW" {
		return len(d) == 1
	}
	source, _ := d["sourceId"].(string)
	practice, _ := d["basePracticeRef"].(string)
	ref, _ := d["basePublicationRef"].(string)
	return len(d) == 4 && d["mode"] == "REPLACE" && ValidReplacement(source, practice, ref)
}

const DestinationLimit = 65536

// Keep an invalid entry as null so the caller can flag a partial list without
// losing valid siblings or silently treating an unreadable list as empty.
func Destinations(raw []byte) []byte {
	var rows []any
	if len(raw) > DestinationLimit || !strictjson.Valid(raw) || json.Unmarshal(raw, &rows) != nil || rows == nil {
		return nil
	}
	for i, v := range rows {
		row, _ := v.(Object)
		rows[i] = nil
		if code, present := row["reasonCode"]; present {
			if len(row) == 1 && code == "CSV_BEFORE_VERSIONS" {
				rows[i] = Object{"reasonCode": code}
			}
			continue
		}
		d, _ := row["destination"].(Object)
		since, _ := row["visibleSince"].(string)
		at, err := time.Parse(time.RFC3339, since)
		if len(row) != 2 || d["mode"] != "REPLACE" || !destination(d) || err != nil || at.UTC().Format("2006-01-02T15:04:05Z") != since {
			continue
		}
		rows[i] = row
	}
	out, _ := json.Marshal(rows)
	return out
}

var instant = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$`)

// Only the closed selection receipt may reach the opening. The THS page
// (including its options and names) is never an MCP response.
func DestinationSelection(raw []byte) []byte {
	if len(raw) > DestinationLimit {
		return nil
	}
	o := Decode(raw)
	ref, _ := o["selectionRef"].(string)
	end, _ := o["expiresAt"].(string)
	d, present := o["destination"]
	if len(o) != 4 || !present || !id(ref) || !instant.MatchString(end) || !valid("expiresAt", end) {
		return nil
	}
	switch o["state"] {
	case "SELECTED":
		dest, _ := d.(Object)
		if !destination(dest) {
			return nil
		}
	case "PENDING", "STALE", "EXPIRED":
		if d != nil {
			return nil
		}
	default:
		return nil
	}
	out, _ := json.Marshal(o)
	return out
}
