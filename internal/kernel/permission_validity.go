package kernel

import (
	"github.com/GioNob/ouf-mcp-server/internal/authorization"
	"github.com/google/jsonschema-go/jsonschema"
)

// Project every copy, including complete oneOf branches used by clients that
// generate their own argument types. The owner manifest also pins CSV jobs.
func permissionSchema(s *jsonschema.Schema) {
	if s == nil {
		return
	}
	if end := s.Properties["validUntil"]; end != nil {
		s.Properties["validFrom"].Pattern = authorization.InstantPattern
		end.Format = ""
		end.Description = "Obbligatorio. UNTIL_REVOKED significa fino a revoca. Per un permesso temporaneo indica un istante RFC 3339 successivo a validFrom e precedente al 2099-01-01T00:00:00Z."
		end.AnyOf = []*jsonschema.Schema{
			{Type: "string", Enum: []any{authorization.UntilRevoked}},
			{Type: "string", Format: "date-time", Pattern: authorization.InstantPattern},
		}
	}
	for _, field := range s.Properties {
		permissionSchema(field)
	}
	for _, branch := range s.OneOf {
		permissionSchema(branch)
	}
	permissionSchema(s.Items)
}

// JSON Schema format can be annotation-only. Check calendar dates and
// ordering before dispatch and before presenting a page from Authorization.
func permissionWindows(page map[string]any) (permanent, valid bool) {
	check := func(item any) bool {
		row, _ := item.(map[string]any)
		from, _ := row["validFrom"].(string)
		until, _ := row["validUntil"].(string)
		permanent = permanent || until == authorization.UntilRevoked
		return authorization.ValidPermissionWindow(from, until)
	}
	if grant := page["grant"]; grant != nil && !check(grant) {
		return false, false
	}
	for _, key := range []string{"grants", "assignments"} {
		if rows, present := page[key]; present {
			list, ok := rows.([]any)
			if !ok {
				return false, false
			}
			for _, row := range list {
				if !check(row) {
					return false, false
				}
			}
		}
	}
	if catalogue, ok := page["roleCatalogue"].(map[string]any); ok {
		roles, valid := permissionWindows(catalogue)
		return permanent || roles, valid
	}
	return permanent, true
}
