package fileprivacy

import (
	"encoding/json"
	"net/url"
	"reflect"
)

const Incompatible = "ONB_REVISION_CSV_INCOMPATIBLE"

// A receipt cannot establish a column name by itself. Only an exact echo
// of a selector from the validated command can identify a named column.
func Diagnostics(rows any, request Object) []any {
	known := map[string]bool{}
	choices, _ := request["newColumns"].([]any)
	for _, choice := range choices {
		item, _ := choice.(Object)
		if name, ok := item["column"].(string); ok && name != "" {
			known[name] = true
		}
	}
	list, _ := rows.([]any)
	safe := make([]any, 0, len(list))
	for _, value := range list {
		d, ok := value.(Object)
		if !ok {
			continue
		}
		item := fields(d, "ordinal")
		switch d["code"] {
		case "MISSING_MAPPED_COLUMN", "NEW_COLUMN_DECISION_REQUIRED", "COLUMN_NOT_NEW", "COLUMN_TYPE_CHANGED", "INCOMPATIBLE_COLUMN_TYPE":
			item["code"] = d["code"]
		default:
			item["code"] = "OWNER_REQUEST_FAILED"
		}
		if name, _ := d["column"].(string); known[name] {
			item["column"] = name
		}
		for _, k := range []string{"expected", "actual"} {
			if s, ok := d[k].(string); ok && one(s, types) {
				item[k] = s
			}
		}
		safe = append(safe, item)
	}
	return safe
}

func Problem(o, request Object, code string) Object {
	out := fields(o, timing)
	if out == nil {
		out = Object{}
	}
	out["code"] = Code(code)
	switch code {
	case Incompatible:
		out["diagnostics"] = Diagnostics(o["diagnostics"], request)
	case "ONB_UNIT_REJECTED":
		rejection(out, o)
		if o["status"] == json.Number("422") && o["workflowState"] == "ERROR" && o["reasonCode"] == "OWNER_ERROR" {
			out["status"], out["workflowState"], out["reasonCode"] = o["status"], "ERROR", "OWNER_ERROR"
			if actions, ok := o["allowedActions"].([]any); ok && len(actions) == 1 && actions[0] == "NONE" {
				out["allowedActions"] = actions
			}
		}
	}
	return out
}

func Revision(o, request Object) Object {
	if o == nil {
		return nil
	}
	out := fields(o, "onboardingVersionId parentVersionId challengeId version lockVersion revision humanApprovalRequired replay "+timing)
	for _, key := range []string{"state", "workflowState", "status", "challengeStatus"} {
		if s, _ := o[key].(string); one(s, "ABSENT DRAFT PENDING IN_REVIEW CHANGES_REQUESTED APPROVED REJECTED EXPIRED CANCELLED PUBLISHED ACTIVE SUPERSEDED FAILED SUCCEEDED") {
			out[key] = s
		}
	}
	for _, key := range []string{"sourceId", "commandKey"} {
		if s, _ := request[key].(string); s != "" && o[key] == s {
			out[key] = s
		}
	}
	if link, ok := o["reviewUrl"].(string); ok {
		if u, err := url.Parse(link); err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == "" && u.RawQuery == "" {
			out["reviewUrl"] = link
		}
	}
	if ref := fields(o["assetRef"], "assetId profileId"); len(ref) == 2 {
		out["assetRef"] = ref
	}
	if ref := fields(o["unitProfileRef"], "profileId profileVersion unitRef schemaHash"); len(ref) == 4 {
		out["unitProfileRef"] = ref
	}
	if _, ok := o["diagnostics"].([]any); ok {
		out["diagnostics"] = Diagnostics(o["diagnostics"], request)
	}
	for _, key := range []string{"newColumns", "compositions"} {
		if rows, ok := o[key].([]any); ok && (len(rows) == 0 || reflect.DeepEqual(rows, request[key])) {
			out[key] = rows
		}
	}
	if code, ok := o["code"]; ok {
		out["code"] = Code(code)
	}
	return out
}
