package kernel

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// A typed input is serialized again for the owner. A schema field without a Go
// field would be accepted from the chatbot and then silently lost.
func TestTypedInputsKeepEverySchemaField(t *testing.T) {
	// Read from the original request by the next step, never sent to the owner.
	local := map[string]map[string]bool{"ouf.ingestion.status": {"pollDeadline": true, "canonicalType": true, "practiceRef": true}}
	types := map[string]reflect.Type{
		"urban.object.search":         reflect.TypeOf(objectSearchInput{}),
		"urban.object.related_search": reflect.TypeOf(relatedSearchInput{}),
	}
	for _, name := range []string{"ouf.ingestion.status", "ouf.ingestion.history", "ouf.operations.summary", "ouf.operations.incidents", "ouf.operations.explain"} {
		types[name] = reflect.TypeOf(operationalInput{})
	}
	document, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, c := range document.Capabilities {
		typ, ok := types[c.ToolName]
		if !ok {
			continue
		}
		seen++
		fields := map[string]bool{}
		for i := range typ.NumField() {
			fields[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = true
		}
		var schema struct {
			Properties map[string]json.RawMessage `json:"properties"`
		}
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		for field := range schema.Properties {
			if !fields[field] && !local[c.ToolName][field] {
				t.Errorf("%s loses %s", c.ToolName, field)
			}
		}
	}
	if seen < len(types) {
		t.Fatalf("typed tools found: %d of %d", seen, len(types))
	}
}
