package manifest

import (
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/google/jsonschema-go/jsonschema"
)

const CodelistSetting = "OUF_MCP_CODELIST_V1_ENABLED"
const CodelistV2Setting = "OUF_MCP_CODELIST_V2_ENABLED"

const CodelistV3Setting = "OUF_MCP_CODELIST_V3_ENABLED"

func CodelistV3Enabled() bool {
	return RowModelV2Enabled() && strings.EqualFold(os.Getenv(CodelistV3Setting), "true")
}

// V3 also enables the v2 exchange for owners that fall back at OPEN.
func CodelistV2Enabled() bool {
	return CodelistV3Enabled() || RowModelV2Enabled() && strings.EqualFold(os.Getenv(CodelistV2Setting), "true")
}

func CodelistEnabled() bool {
	return CodelistV2Enabled() || RowModelV2Enabled() && strings.EqualFold(os.Getenv(CodelistSetting), "true")
}

// Keep the frozen directory identical to the owner export. The vector test
// checks both embedded documents against the SHA-256 manifest.
func readingDocument(local bool) (map[string]any, error) {
	doc, err := contracts.CSVReadingDocument(local)
	if err != nil || !CodelistEnabled() {
		return doc, err
	}
	type object = map[string]any
	var proposal object
	if err = json.Unmarshal([]byte(proposalSchema), &proposal); err != nil {
		return nil, err
	}
	delete(proposal, "$id")
	delete(proposal, "$schema")
	props := doc["properties"].(object)
	field := props["fields"].(object)["additionalProperties"].(object)
	if local {
		field = field["oneOf"].([]object)[0]
	}
	fields := field["properties"].(object)
	forms := []any{fields["codelist"], proposal}
	if CodelistV2Enabled() {
		// A single tool also serves practices pinned to v1.
		name := object{"type": "string", "minLength": 1, "maxLength": 256}
		iri := object{"type": "string", "minLength": 1, "maxLength": 4096}
		forms = append(forms, object{
			"type": "object", "additionalProperties": false,
			"properties": object{
				"propertyIri": iri, "rangeIri": iri,
				"auxiliaryFields": object{"type": "array", "uniqueItems": true, "maxItems": 31, "items": name},
				"placeholders":    object{"type": "object", "maxProperties": 256, "additionalProperties": object{"type": "array", "uniqueItems": true, "maxItems": 256, "items": name}},
				"dateField":       name, "date": object{"type": "string", "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
				"sourceCurrent": object{"const": true},
			},
		})
	}
	fields["codelist"] = object{"oneOf": forms}
	return doc, nil
}

func resolveReading(local bool) (*jsonschema.Resolved, error) {
	doc, err := readingDocument(local)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return resolveCodelist(string(raw))
}
func resolveCodelist(raw string) (*jsonschema.Resolved, error) {
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
}

var codelistReading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(false) })
var localCodelistReading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(true) })
var CodelistSummarySchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveCodelist(summarySchema) })
var CodelistProposalSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveCodelist(proposalSchema) })

var v2Reading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(false) })
var localV2Reading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(true) })

func ReadingSchema(local bool) (*jsonschema.Resolved, error) {
	if CodelistV2Enabled() {
		if local {
			return localV2Reading()
		}
		return v2Reading()
	}
	if CodelistEnabled() {
		if local {
			return localCodelistReading()
		}
		return codelistReading()
	}
	if local {
		return contracts.LocalReadingSchema()
	}
	return contracts.CSVReadingSchema()
}
