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

var RowModelSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) {
	// Translate the character class in the ECMAScript code pattern to RE2.
	raw := strings.ReplaceAll(string(rowModelJSON), `\\u00`, `\\x`)
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
})
