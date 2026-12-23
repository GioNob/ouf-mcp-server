package manifest

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

func TestCSVLinksSwitch(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	var baseline string
	for _, flag := range []string{"", "false", "true"} {
		t.Setenv(CSVPublicLinksSetting, flag)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, err := m.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		if flag == "" {
			baseline = sum
		}
		if (sum != baseline) != (flag == "true") {
			t.Fatal("manifest switch")
		}
		for _, c := range m.Capabilities {
			if c.ToolName != "urban.object.related_search" {
				continue
			}
			var schema jsonschema.Schema
			if json.Unmarshal(c.InputSchema, &schema) != nil {
				t.Fatal("schema")
			}
			s, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			id := "712728fc-c3a1-4aa3-b1aa-86233a324f76"
			args := map[string]any{"sourceId": "s", "canonicalType": "M", "practiceRef": id, "publicationRef": id + ":1:sha256:" + strings.Repeat("a", 64)}
			if (s.Validate(args) == nil) != (flag == "true") {
				t.Fatal("selector")
			}
			for k, v := range args {
				delete(args, k)
				if s.Validate(args) == nil {
					t.Fatal("missing field")
				}
				args[k] = v
			}
			for k, v := range map[string]any{"limit": float64(1), "openLinksV1": true, "anchorObjectId": id} {
				args[k] = v
				if s.Validate(args) == nil {
					t.Fatal("mixed selector")
				}
				delete(args, k)
			}
		}
	}
}

func TestCSVSearchSwitch(t *testing.T) {
	for _, on := range []string{"false", "true"} {
		t.Setenv(RowModelSetting, "true")
		t.Setenv(RowModelV2Setting, on)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, c := range m.Capabilities {
			if c.ToolName != "urban.object.search" {
				continue
			}
			found = true
			var schema jsonschema.Schema
			if json.Unmarshal(c.InputSchema, &schema) != nil {
				t.Fatal("schema")
			}
			s, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			id := "712728fc-c3a1-4aa3-b1aa-86233a324f76"
			args := map[string]any{"sourceId": "s-1", "canonicalType": "MOD", "practiceRef": id, "publicationRef": id + ":1:sha256:" + strings.Repeat("a", 64), "limit": float64(1)}
			if (s.Validate(args) == nil) != (on == "true") {
				t.Error(on, s.Validate(args))
			}
			for k, v := range args {
				delete(args, k)
				if s.Validate(args) == nil {
					t.Error("missing", k)
				}
				args[k] = v
			}
			args["limit"] = float64(2)
			if s.Validate(args) == nil {
				t.Error("limit")
			}
			args["limit"] = float64(1)
			args["type"] = "MOD"
			if s.Validate(args) == nil {
				t.Error("mixed")
			}
			if err := s.Validate(map[string]any{"type": "MOD"}); err != nil {
				t.Error("legacy", err)
			}
		}
		if !found {
			t.Fatal("search")
		}
	}
}

func TestCSVGuidance(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, c := range m.Capabilities {
		if hint := csvGuidance[c.ToolName]; hint != "" && strings.Contains(c.Description(), hint) {
			seen[c.ToolName] = true
			if strings.Contains(c.Description(), "Use when:") {
				t.Errorf("old instructions in %s", c.ToolName)
			}
		}
	}
	for name := range csvGuidance {
		if !seen[name] {
			t.Errorf("guidance missing for %s", name)
		}
	}
}
func TestCSVDecisionSwitch(t *testing.T) {
	for _, on := range []string{"false", "true"} {
		t.Setenv(RowModelSetting, "true")
		t.Setenv(RowModelV2Setting, on)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range m.Capabilities {
			if c.ToolName != "source.analysis.decide" {
				continue
			}
			var schema jsonschema.Schema
			if json.Unmarshal(c.InputSchema, &schema) != nil {
				t.Fatal("schema")
			}
			s, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			args := map[string]any{"analysisId": strings.Repeat("a", 64), "expectedRevision": float64(2), "commandKey": "712728fc-c3a1-4aa3-b1aa-86233a324f76", "rowAction": "PROPOSE", "csvPlan": map[string]any{"grain": "unit", "key": []any{"field"}, "reason": "unique"}}
			if (s.Validate(args) == nil) != (on == "true") {
				t.Fatal(on, s.Validate(args))
			}
			args["openLinksV1"] = true
			if s.Validate(args) == nil {
				t.Fatal("approval from chat")
			}
			delete(args, "openLinksV1")
			plan := args["csvPlan"].(map[string]any)
			for k, v := range map[string]any{"approval": true, "dataset": "urn:test:dataset", "openOrdinals": []any{0}, "accessPolicyRef": "urn:ouf:csv:access:v1"} {
				plan[k] = v
				if s.Validate(args) == nil {
					t.Fatal("injected", k)
				}
				delete(plan, k)
			}
		}
	}
}

func TestCSVRequiredFields(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	snap, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	type obj = map[string]any
	id := "712728fc-c3a1-4aa3-b1aa-86233a324f76"
	for _, cap := range snap.Capabilities {
		if cap.ToolName != "source.analysis.decide" && cap.ToolName != "semantic.discovery.assess" {
			continue
		}
		var schema jsonschema.Schema
		if err = json.Unmarshal(cap.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		resolved, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		args := obj{"analysisId": strings.Repeat("a", 64), "expectedRevision": float64(2)}
		if cap.ToolName == "semantic.discovery.assess" {
			transform := obj{"id": "IDENTITY", "version": float64(1), "args": obj{}}
			args["target"] = obj{"ordinal": float64(0), "subjectRef": "urn:x", "path": []any{"urn:p"}, "transform": transform}
			args["candidate"] = obj{"termRef": id}
			transform["args"] = obj{"label": "x"}
			if resolved.Validate(args) == nil {
				t.Error("assessment args")
			}
			transform["args"] = obj{}
			transform["id"] = "identity"
			if err := resolved.Validate(args); err != nil {
				t.Errorf("legacy assessment rejected with v2 enabled: %v", err)
			}
			transform["id"] = "IDENTITY"
		} else {
			args["commandKey"], args["rowAction"] = id, "PROPOSE"
			step := obj{"propertyIri": "urn:p", "direction": "FORWARD", "classIri": "urn:x", "key": []any{"code"}, "optionalKey": false}
			node := obj{"id": "child", "portion": "", "parent": "record", "evidenceRefs": []any{"file"}, "reason": "relation", "path": []any{step}}
			group := obj{"id": "one", "action": "INCLUDE", "key": []any{"code"}, "scope": "LOT", "classIri": "urn:x", "reason": "key", "when": []any{obj{"field": "code", "in": []any{"A"}}}}
			args["csvPlan"] = obj{"grain": "unit", "reason": "key", "groups": []any{group}, "nodes": []any{node}}
		}
		if err := resolved.Validate(args); err != nil {
			t.Fatal(err)
		}
		var omit func(any, string)
		omit = func(v any, path string) {
			switch x := v.(type) {
			case obj:
				for name, value := range x {
					if name != "nodes" && !(path == "nativeList" && name == "scope") {
						delete(x, name)
						if resolved.Validate(args) == nil {
							t.Error("missing", path, name)
						}
						x[name] = value
					}
					omit(value, path+"."+name)
				}
			case []any:
				for _, item := range x {
					omit(item, path)
				}
			}
		}
		omit(args, cap.ToolName)
		if cap.ToolName == "source.analysis.decide" {
			// Exercise the required interiors of every optional structured field
			// with the same positive vectors consumed by the row-model validator.
			plan := args["csvPlan"].(obj)
			for _, file := range []string{"composizione", "liste"} {
				raw, err := os.ReadFile("../../contracts/ouf.row-model.v2/esempi/" + file + ".json")
				var doc struct {
					Plan struct {
						Leaves    []obj
						ValueMaps []any
					}
				}
				if err != nil || json.Unmarshal(raw, &doc) != nil {
					t.Fatal(file, err)
				}
				plan["valueMaps"] = doc.Plan.ValueMaps
				fields := obj{}
				plan["fields"] = fields
				for _, leaf := range doc.Plan.Leaves {
					for _, key := range []string{"constructor", "nativeList", "codelist"} {
						if value, ok := leaf[key]; ok {
							fields[leaf["field"].(string)] = obj{key: value}
						}
					}
				}
				if err := resolved.Validate(args); err != nil {
					t.Fatal(file, err)
				}
				omit(doc.Plan.ValueMaps, "valueMaps")
				for _, field := range fields {
					for name, value := range field.(obj) {
						omit(value, name)
					}
				}
			}
		}
	}
}
