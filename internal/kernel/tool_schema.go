package kernel

import (
	"encoding/json"
	"sync"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/jsonschema-go/jsonschema"
)

type compiledToolInput struct {
	input    *jsonschema.Resolved
	decision *jsonschema.Resolved
	forms    []string
}

// HTTP handler registrations use only the embedded manifest and fixed input
// schemas. Key by schema content because upload modes can share a tool name.
var handlerToolInputs toolInputCache

type toolInputCache struct {
	bySchema sync.Map // string -> func() compiledToolInput
}

func (c *toolInputCache) compile(schema *jsonschema.Schema) compiledToolInput {
	raw, err := json.Marshal(schema)
	if err != nil {
		panic(err)
	}
	if c == nil {
		return compileToolInput(schema, raw)
	}
	key := string(raw)
	if cached, ok := c.bySchema.Load(key); ok {
		return cached.(func() compiledToolInput)()
	}
	cached, _ := c.bySchema.LoadOrStore(key, sync.OnceValue(func() compiledToolInput {
		return compileToolInput(schema, raw)
	}))
	return cached.(func() compiledToolInput)()
}

func compileToolInput(schema *jsonschema.Schema, raw json.RawMessage) compiledToolInput {
	input, err := schema.Resolve(nil)
	if err != nil {
		panic(err)
	}
	decision, err := nextstep.DecisionSchema(raw)
	if err != nil {
		panic(err)
	}
	return compiledToolInput{input: input, decision: decision, forms: manifest.InputForms(raw)}
}
