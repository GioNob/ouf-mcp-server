package kernel

import (
	"encoding/json"
	"strings"
	"sync"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

// Only named properties of the published wire types are eligible for
// historical continuation. Never follow an open additionalProperties map.
type historyShape struct {
	fields map[string]*historyShape
	item   *historyShape
	scalar bool
}

type historyTypes struct {
	summary, next, resume historyShape
	inputs                map[string]*historyShape
}

var controlTypes = sync.OnceValue(func() *historyTypes {
	types := &historyTypes{inputs: map[string]*historyShape{}}
	snapshot, err := manifest.Load()
	if err != nil {
		return types
	}
	schema, err := contracts.NextStepSchema()
	if err != nil {
		return types
	}
	raw, _ := json.Marshal(schema.Schema())
	var root nextstep.Object
	if json.Unmarshal(raw, &root) != nil {
		return types
	}
	types.next.include(root, root, 0)
	for _, cap := range snapshot.Capabilities {
		var input nextstep.Object
		if json.Unmarshal(cap.InputSchema, &input) == nil {
			shape := &historyShape{}
			shape.include(input, input, 0)
			types.inputs[cap.ToolName] = shape
			types.resume.include(input, input, 0)
		}
		if cap.ToolName == "source.analysis.read" {
			var out nextstep.Object
			if json.Unmarshal(cap.OutputSchema, &out) != nil {
				continue
			}
			forms, _ := out["oneOf"].([]any)
			for len(forms) > 0 {
				form := forms[0]
				forms = forms[1:]
				obj, _ := form.(nextstep.Object)
				nested, _ := obj["oneOf"].([]any)
				forms = append(forms, nested...)
				props, _ := obj["properties"].(nextstep.Object)
				if props["changeSeq"] != nil {
					types.summary.include(out, obj, 0)
				}
			}
		}
	}
	return types
})

func (s *historyShape) include(root, def nextstep.Object, depth int) {
	if depth > 32 || def == nil {
		return
	}
	if ref, _ := def["$ref"].(string); strings.HasPrefix(ref, "#/") {
		target := root
		for _, part := range strings.Split(ref[2:], "/") {
			target, _ = target[part].(nextstep.Object)
		}
		s.include(root, target, depth+1)
	}
	for _, key := range []string{"oneOf", "anyOf", "allOf"} {
		forms, _ := def[key].([]any)
		for _, f := range forms {
			branch, _ := f.(nextstep.Object)
			s.include(root, branch, depth+1)
		}
	}
	switch def["type"] {
	case "string", "boolean", "number", "integer", "null":
		s.scalar = true
	}
	if def["enum"] != nil || def["const"] != nil {
		s.scalar = true
	}
	if items, ok := def["items"].(nextstep.Object); ok {
		if s.item == nil {
			s.item = &historyShape{}
		}
		s.item.include(root, items, depth+1)
	}
	props, _ := def["properties"].(nextstep.Object)
	for name, raw := range props {
		switch strings.ToLower(name) {
		case "samplevalues", "examples", "entries", "values", "valuemaps", "distinctvalues", "distinctvaluescursor", "sample", "rows", "cells", "enum", "when", "codelistproposals", "counterexample", "evidence", "original", "originalvalue", "typedcolumns", "readerproofs":
			continue
		}
		if s.fields == nil {
			s.fields = map[string]*historyShape{}
		}
		if s.fields[name] == nil {
			s.fields[name] = &historyShape{}
		}
		field, _ := raw.(nextstep.Object)
		s.fields[name].include(root, field, depth+1)
	}
}

func (s *historyShape) project(v any) bool {
	if s == nil {
		return false
	}
	switch obj := v.(type) {
	case nextstep.Object:
		tool, _ := obj["tool"].(string)
		for k, child := range obj {
			field := s.fields[k]
			if field != nil {
				switch k {
				case "next":
					field = &controlTypes().next
				case "arguments":
					field = controlTypes().inputs[tool]
				case "resumeArguments":
					field = &controlTypes().resume
				}
			}
			if !field.project(child) {
				delete(obj, k)
			}
		}
		return s.fields != nil
	case []any:
		if s.item == nil {
			return false
		}
		for _, child := range obj {
			if !s.item.project(child) {
				return false
			}
		}
		return true
	case nil, string, bool, json.Number, float64:
		return s.scalar
	}
	return false
}
