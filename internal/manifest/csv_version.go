package manifest

import (
	"os"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
)

const CSVVersionSetting = "OUF_ANALYSIS_CSV_VERSION_ENABLED"

func CSVVersionEnabled() bool {
	return RowModelV2Enabled() && strings.EqualFold(os.Getenv(CSVVersionSetting), "true")
}

// Answers belong to an existing plan. Only a table opening may carry one.
func csvPlanSelection(schema map[string]any) {
	type object = map[string]any
	props := schema["properties"].(object)
	props["csvChoice"] = object{"type": "string", "pattern": "^[0-9a-f]{64}$"}
	uuid := object{"$ref": "#/$defs/uuid"}
	replace := object{"type": "object", "additionalProperties": false,
		"required":   []string{"mode", "sourceId", "basePracticeRef", "basePublicationRef"},
		"properties": object{"mode": object{"const": "REPLACE"}, "sourceId": object{"type": "string", "pattern": "^csv-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"}, "basePracticeRef": uuid, "basePublicationRef": object{"type": "string", "pattern": fileprivacy.PublicationPattern, "maxLength": 512}}}
	props["destination"] = object{"oneOf": []object{replace, {"type": "object", "additionalProperties": false, "required": []string{"mode"}, "properties": object{"mode": object{"const": "NEW"}}}}}
	schema["allOf"] = append(schema["allOf"].([]any), object{
		"if": object{"anyOf": []object{{"required": []string{"csvChoice"}}, {"required": []string{"destination"}}}},
		"then": object{"required": []string{"commandKey", "mode", "tableDiscoveryVersion", "unitProfileRef", "assetId"},
			"not":        object{"required": []string{"csvChoice", "destination"}},
			"properties": object{"unitProfileRef": object{"properties": object{"unitRef": object{"const": "table:0"}}}}}})
}
