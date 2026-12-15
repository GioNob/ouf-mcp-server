package contracts

import (
	_ "embed"
	"encoding/json"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
)

//go:embed ouf.row-model.v1/ouf.row-model.v1.schema.json
var rowModelJSON []byte

//go:embed ouf.row-model.v2/ouf.row-model.v2.schema.json
var rowModelV2JSON []byte

var RowModelSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	return resolveRowModel(rowModelJSON)
})

var RowModelV2Schema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	return resolveRowModel(rowModelV2JSON)
})

// Resolve the same closed definitions for the two producer boundaries.
// A proposal has no result. Only the owner can add a verification.
var CSVSourceSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return producerSchema(true) })
var RowBasisSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return producerSchema(false) })

func producerSchema(source bool) (*jsonschema.Resolved, error) {
	var root map[string]any
	if err := json.Unmarshal(rowModelV2JSON, &root); err != nil {
		return nil, err
	}
	doc := root["oneOf"].([]any)[1].(map[string]any)
	if source {
		doc = map[string]any{"$ref": "#/$defs/source"}
	} else {
		delete(doc["properties"].(map[string]any), "result")
		doc["required"] = []string{"contract", "tenant", "analysisId", "revision", "source", "catalog", "evidence", "plan"}
	}
	doc["$defs"] = root["$defs"]
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return resolveRowModel(raw)
}

func resolveRowModel(document []byte) (*jsonschema.Resolved, error) {
	// Translate the character class in the ECMAScript code pattern to RE2.
	raw := strings.ReplaceAll(string(document), `\\u00`, `\\x`)
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
}

// CSVReadingDocument projects only the interpretation fields owned by chat.
// Inline the acyclic subset so references work inside the enclosing tool too.
func CSVReadingDocument() (map[string]any, error) {
	type object = map[string]any
	var root object
	if err := json.Unmarshal(rowModelV2JSON, &root); err != nil {
		return nil, err
	}
	defs := root["$defs"].(object)
	var expand func(any) any
	expand = func(v any) any {
		switch x := v.(type) {
		case string:
			return strings.ReplaceAll(x, `\u00`, `\x`)
		case object:
			if ref, ok := x["$ref"].(string); ok {
				return expand(defs[strings.TrimPrefix(ref, "#/$defs/")])
			}
			out := object{}
			for k, value := range x {
				out[k] = expand(value)
			}
			return out
		case []any:
			out := make([]any, len(x))
			for i, value := range x {
				out[i] = expand(value)
			}
			return out
		}
		return v
	}
	plan := expand(defs["plan"]).(object)["properties"].(object)
	leaf := plan["leaves"].(object)["items"].(object)["properties"].(object)
	field := object{"node": defs["id"]}
	for _, k := range []string{"reason", "reader", "dependsOn", "nativeList", "constructor", "transformations", "codelist"} {
		field[k] = leaf[k]
	}
	field["dependsOn"].(object)["maxItems"] = 512
	for _, k := range []string{"groups", "nodes", "valueMaps"} {
		plan[k].(object)["maxItems"] = 512
	}
	groups := plan["groups"].(object)
	groups["minItems"] = 1
	group := groups["items"].(object)["properties"].(object)
	group["scope"] = object{"const": "LOT"}
	group["key"].(object)["minItems"] = 1
	group["when"].(object)["items"].(object)["properties"].(object)["in"].(object)["maxItems"] = 512
	text := object{"type": "string", "pattern": `\S`, "maxLength": 2048}
	props := object{"grain": text, "dataset": defs["iri"], "reason": text, "answer": text, "groups": groups, "nodes": plan["nodes"], "valueMaps": plan["valueMaps"], "key": group["key"],
		"fields": object{"type": "object", "maxProperties": 512, "additionalProperties": object{"type": "object", "additionalProperties": false, "properties": field}}}
	return object{"type": "object", "additionalProperties": false, "required": []string{"grain", "dataset", "reason"}, "oneOf": []object{{"required": []string{"key"}}, {"required": []string{"groups"}}}, "properties": props}, nil
}

var CSVReadingSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	doc, err := CSVReadingDocument()
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return resolveRowModel(raw)
})
