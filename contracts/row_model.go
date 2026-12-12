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

func resolveRowModel(document []byte) (*jsonschema.Resolved, error) {
	// Translate the character class in the ECMAScript code pattern to RE2.
	raw := strings.ReplaceAll(string(document), `\\u00`, `\\x`)
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
}
