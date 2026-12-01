package kernel

import (
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

const sourceNoticesTool = "source.onboarding.notices.read"

// Leave one of next's four ordinary alternatives for the next page.
const sourceNoticePageLimit = 3

var deltaSourceID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,159}$`)
var schemaNoticeCursor = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,512}$`)
var schemaIncidentKey = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,427}$`)

func sourceNoticePageSize(args nextstep.Object) int {
	if n, ok := args["limit"].(float64); ok && n >= 1 && n < sourceNoticePageLimit {
		return int(n)
	}
	return sourceNoticePageLimit
}

func safeSchemaText(value any, limit int) bool {
	s, ok := value.(string)
	return ok && strings.TrimSpace(s) != "" && len(s) <= limit && !credentialText(s) &&
		!strings.Contains(s, "://") && !strings.ContainsAny(s, "<>@\\") && strings.IndexFunc(s, unicode.IsControl) < 0
}

func safeCheckpointRef(value any) bool {
	return sourceAPIIdentifier(value, checkpointReference) && !strings.Contains(value.(string), "://")
}

func projectSourceNotices(raw, args nextstep.Object, now time.Time) nextstep.Object {
	rows, ok := raw["notices"].([]any)
	more, paged := raw["hasMore"].(bool)
	if !ok || !paged || len(rows) > sourceNoticePageSize(args) || more && len(rows) == 0 {
		return nil
	}
	out := nextstep.Object{"hasMore": more}
	if more {
		cursor := raw["next"]
		if !sourceAPIIdentifier(cursor, schemaNoticeCursor) || cursor == args["after"] {
			return nil
		}
		out["nextCursor"] = cursor
	} else if raw["next"] != nil {
		return nil
	}
	notices := make([]any, 0, len(rows))
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		notice := projectSourceNotice(row, now)
		if notice == nil {
			return nil
		}
		id := notice["noticeId"].(string)
		if seen[id] {
			return nil
		}
		seen[id] = true
		notices = append(notices, notice)
	}
	out["notices"] = notices
	return out
}

func projectSourceNotice(raw any, now time.Time) nextstep.Object {
	row, _ := raw.(nextstep.Object)
	frozen := row["frozenCheckpointRef"]
	if frozen == nil {
		frozen = row["previousCheckpointRef"]
	}
	if !sourceAPIIdentifier(row["noticeId"], sourceAPIRef) || !sourceAPIIdentifier(row["sourceId"], deltaSourceID) ||
		!sourceAPIIdentifier(row["collection"], sourceAPICollection) || !safeCheckpointRef(frozen) {
		return nil
	}
	out := unitFields(row, "noticeId sourceId sourceName collection incidentKey observedSchemaRef since lastObservedAt positionExpiresAt observationPolls blockedSeconds noticeStatus")
	out["frozenCheckpointRef"] = frozen
	if key := out["incidentKey"]; key != nil && !sourceAPIIdentifier(key, schemaIncidentKey) {
		return nil
	}
	if ref := out["observedSchemaRef"]; ref != nil && !sourceAPIIdentifier(ref, sourceAPIRef) {
		return nil
	}
	if name := out["sourceName"]; name != nil && !safeSchemaText(name, 256) {
		delete(out, "sourceName")
	}
	if state := out["noticeStatus"]; state != nil && state != "OPEN" && state != "POSITION_LOST" {
		return nil
	}
	for _, field := range []string{"since", "lastObservedAt", "positionExpiresAt"} {
		if out[field] == nil {
			continue
		}
		stamp, err := time.Parse(time.RFC3339Nano, stringField(out, field))
		if err != nil {
			return nil
		}
		if field == "since" && out["blockedSeconds"] == nil {
			out["blockedSeconds"] = max(0, int64(now.Sub(stamp)/time.Second))
		}
	}
	for _, field := range []string{"observationPolls", "blockedSeconds"} {
		if value := row[field]; value != nil && !safeOwnerInteger(value) {
			return nil
		}
	}
	differences, ok := projectSchemaDifferences(row["differences"])
	if !ok {
		return nil
	}
	if differences != nil {
		out["differences"] = differences
	}
	out["nextAction"] = "REVISE_ONBOARDING"
	if out["noticeStatus"] == "POSITION_LOST" {
		out["nextAction"] = "RECOVER_POSITION"
	}
	return out
}

func projectSchemaDifferences(raw any) ([]any, bool) {
	if raw == nil {
		return nil, true
	}
	rows, ok := raw.([]any)
	if !ok || len(rows) > 1024 {
		return nil, false
	}
	out := make([]any, 0, len(rows))
	for _, row := range rows {
		diff := unitFields(row, "field change")
		if !safeSchemaText(diff["field"], 256) {
			return nil, false
		}
		switch diff["change"] {
		case "ADDED", "REMOVED", "CHANGED", "TYPE_CHANGED", "NULLABILITY_CHANGED", "KEY_CHANGED", "GEOMETRY_CHANGED":
			out = append(out, diff)
		default:
			return nil, false
		}
	}
	return out, true
}
