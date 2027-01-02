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

// Keep the alternative grammars isolated: their logical IDs are unchanged.
//
//go:embed ouf.row-model.v2/ouf.row-model.v2.csv-key-128.schema.json
var localRowJSON []byte

//go:embed ouf.row-model.v2/ouf.mapping-bundle.v1.csv-key-128.schema.json
var localMappingJSON []byte

var LocalRowSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveRowModel(localRowJSON) })
var LocalMappingSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveRowModel(localMappingJSON) })
var LocalBasisSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return producerSchema(localRowJSON, false) })

var RowModelSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	return resolveRowModel(rowModelJSON)
})

var RowModelV2Schema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	return resolveRowModel(rowModelV2JSON)
})

// Resolve the same closed definitions for the two producer boundaries.
// A proposal has no result. Only the owner can add a verification.
var CSVSourceSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return producerSchema(rowModelV2JSON, true) })
var RowBasisSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return producerSchema(rowModelV2JSON, false) })

// MaxFileRows is the most rows a file may have in the contract between the
// modules. Onboarding applies the lower ceiling of the installation.
const MaxFileRows = 1_000_000

// Public proposals exclude all observations and private proof details.
// The historical schemas are only for previously frozen bindings.
var HistoricalChatSource = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(rowModelV2JSON, true, true, true) })
var HistoricalChatBasis = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(rowModelV2JSON, false, true, true) })
var HistoricalChatLocalBasis = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(localRowJSON, false, true, true) })
var ChatSourceSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(rowModelV2JSON, true, true) })
var ChatBasisSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(rowModelV2JSON, false, true) })
var ChatLocalBasisSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveProducer(localRowJSON, false, true) })

func producerSchema(document []byte, source bool) (*jsonschema.Resolved, error) {
	return resolveProducer(document, source, false)
}

func resolveProducer(document []byte, source, chat bool, historical ...bool) (*jsonschema.Resolved, error) {
	var root map[string]any
	if err := json.Unmarshal(document, &root); err != nil {
		return nil, err
	}
	if chat && len(historical) == 0 {
		type obj = map[string]any
		defs := root["$defs"].(obj)
		defs["scalar"] = obj{"type": "object", "additionalProperties": false, "required": []string{"type"}, "properties": obj{"type": obj{"const": "string"}}}
		src := defs["source"].(obj)
		delete(src["properties"].(obj), "observed")
		src["properties"].(obj)["mode"] = obj{"const": "CSV"}
		delete(src["allOf"].([]any)[0].(obj)["then"].(obj), "required")
		e := defs["evidence"].(obj)
		e["required"] = []string{"id", "kind", "ref"}
		detail := obj{"required": []string{"detail"}}
		e["if"] = obj{"properties": obj{"id": obj{"pattern": "^(file|csv-typed-v1|reader-(0|[1-9][0-9]*))$"}}}
		e["then"] = obj{"not": detail}
		e["else"] = detail
	} else if chat {
		type obj = map[string]any
		defs := root["$defs"].(obj)
		defs["scalar"] = obj{"type": "object", "additionalProperties": false, "required": []string{"type", "nullable"}, "properties": obj{"type": obj{"const": "string"}, "nullable": obj{"type": "boolean"}}}
		observed := defs["observed"].(obj)
		observed["required"] = []string{"rowCount", "columns"}
		props := observed["properties"].(obj)
		delete(props, "fileHash")
		props["rowCount"].(obj)["maximum"] = MaxFileRows
		col := props["columns"].(obj)["additionalProperties"].(obj)
		col["required"] = []string{"nullCount", "distinctCount"}
		delete(col["properties"].(obj), "frequenciesHash")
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
func CSVReadingDocument(local bool) (map[string]any, error) {
	type object = map[string]any
	var root object
	document := rowModelV2JSON
	if local {
		document = localRowJSON
	}
	if err := json.Unmarshal(document, &root); err != nil {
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
	props := object{"grain": text, "reason": text, "answer": text, "groups": groups, "nodes": plan["nodes"], "valueMaps": plan["valueMaps"], "key": group["key"],
		"fields": object{"type": "object", "maxProperties": 512, "additionalProperties": object{"type": "object", "additionalProperties": false, "properties": field}}}
	if local {
		target := leaf["target"].(object)["oneOf"].([]any)[1]
		props["fields"].(object)["additionalProperties"] = object{"oneOf": []object{
			{"type": "object", "additionalProperties": false, "properties": field},
			{"type": "object", "additionalProperties": false, "required": []string{"target"}, "properties": object{"target": target, "reason": text}},
		}}
	}
	return object{"type": "object", "additionalProperties": false, "required": []string{"grain", "reason"}, "oneOf": []object{{"required": []string{"key"}}, {"required": []string{"groups"}}}, "properties": props}, nil
}

var CSVReadingSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return readingSchema(false) })
var LocalReadingSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return readingSchema(true) })

func readingSchema(local bool) (*jsonschema.Resolved, error) {
	doc, err := CSVReadingDocument(local)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return resolveRowModel(raw)
}
