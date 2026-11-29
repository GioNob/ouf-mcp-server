package manifest

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

func TestSourceAPIContract(t *testing.T) { // MCP-61K-04
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	const key = "00000000-0000-4000-8000-000000000001"
	binding := "gateway://sources/fixture"
	prepare := map[string]any{"bindingRef": binding, "collection": "one", "sourceId": "one", "name": "One", "owner": "fixture", "commandKey": key}
	valid := map[string][]map[string]any{
		"source.api.bindings.read":    {{}, {"limit": 50, "after": "cursor"}},
		"source.api.collections.read": {{"bindingRef": binding}, {"bindingRef": binding, "limit": 1}},
		"source.api.prepare":          {prepare},
		"source.api.read":             {{"sourceId": "one"}, {"commandKey": key}, {"view": "UNIT", "profileId": key, "unitRef": "collection:0", "offset": 1023, "limit": 128}},
	}
	for _, c := range s.Capabilities {
		cases := valid[c.ToolName]
		if cases == nil {
			continue
		}
		delete(valid, c.ToolName)
		if c.PublicationState != "INACTIVE" || c.RequiredAuthorization != "ouf."+c.ToolName || c.CapabilityID != c.RequiredAuthorization ||
			c.GatewayBindingRef != "capability://"+c.CapabilityID || len(c.AllowedActors) != 1 || c.AllowedActors[0] != "HUMAN" {
			t.Fatal("descriptor drift", c.ToolName)
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		resolved, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		check := func(args map[string]any, want bool) {
			t.Helper()
			raw, _ := json.Marshal(args)
			var wire map[string]any
			_ = json.Unmarshal(raw, &wire)
			if err := resolved.Validate(wire); (err == nil) != want {
				t.Fatalf("%s %s: %v", c.ToolName, raw, err)
			}
		}
		for _, args := range cases {
			check(args, true)
			for _, field := range strings.Fields("url origin endpoint credential token password headers") {
				bad := maps.Clone(args)
				bad[field] = "untrusted"
				check(bad, false)
				if c.ToolName == "source.api.prepare" {
					bad = maps.Clone(args)
					bad["extraction"] = map[string]any{field: "untrusted"}
					check(bad, false)
				}
			}
		}
		switch c.ToolName {
		case "source.api.read":
			for _, extra := range []map[string]any{{"assetId": key}, {"commandKey": key}, {"unitRef": "collection:1"}, {"limit": 129}, {"offset": -1}} {
				args := maps.Clone(cases[2])
				maps.Copy(args, extra)
				check(args, false)
			}
			check(map[string]any{"sourceId": "one", "commandKey": key}, false)
		case "source.api.prepare":
			for _, change := range []map[string]any{{"commandKey": "00000000-0000-1000-8000-000000000001"}, {"collection": "../one"}, {"bindingRef": "one"}, {"extraction": map[string]any{"pageSize": 1001}}} {
				args := maps.Clone(prepare)
				maps.Copy(args, change)
				check(args, false)
			}
		default:
			for _, limit := range []int{0, 51} {
				args := maps.Clone(cases[0])
				args["limit"] = limit
				check(args, false)
			}
		}
	}
	if len(valid) != 0 {
		t.Fatal("missing API descriptors", valid)
	}
}

func TestSchemaChangeManifestPredecessor(t *testing.T) {
	const predecessorInactive = "964038ada11175f3b44a15c6c4be7c1bca03a3b8a1836a05d8807316fc862d36"
	const predecessorActive = "65dbfeb6dfa62e69b7d55cf031ced75e4d3e3f37210d56c41149adfe35e9fb5c"
	for _, tc := range []struct {
		name                  string
		conversation, notices bool
		predecessor           string
	}{
		{"source API inactive", false, false, predecessorInactive},
		{"source API active", true, false, predecessorActive},
		{"schema notices active", true, true, predecessorActive},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			for i, c := range s.Capabilities {
				if tc.conversation && c.NextPolicy == "sourceAPI" && (tc.notices || c.ToolName != "source.onboarding.notices.read") {
					s.Capabilities[i].PublicationState = "ACTIVE"
				}
			}
			sum, err := s.Checksum()
			if err != nil || AnalysisPredecessor(sum) != tc.predecessor {
				t.Fatalf("wrong predecessor for %s: %s (%v)", sum, AnalysisPredecessor(sum), err)
			}
			if AnalysisStorageBaseline(sum) != AnalysisStorageBaseline(tc.predecessor) {
				t.Fatal("file-plan storage fence changed")
			}
		})
	}
}
