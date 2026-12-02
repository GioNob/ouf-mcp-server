package manifest

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

var sourceAPIActivationIDs = []string{
	"ouf.source.api.bindings.read",
	"ouf.source.api.collections.read",
	"ouf.source.api.prepare",
	"ouf.source.api.read",
	"ouf.source.api.registration.prepare",
	"ouf.source.api.collections.select",
	"ouf.source.api.cadence.set",
	"ouf.ingestion.delta.read",
	"ouf.onboarding.schema-notices.read",
}

func TestSourceAPIActivationToolEligible(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if s.Version != "1.25.0-source-api-activation-v1" || s.PredecessorVersion != "1.24.0-analysis-renewal-v1" {
		t.Fatalf("unexpected manifest lineage: %s <- %s", s.Version, s.PredecessorVersion)
	}
	eligible := make(map[string]Capability)
	for _, c := range s.ToolEligible() {
		eligible[c.CapabilityID] = c
	}
	for _, id := range sourceAPIActivationIDs {
		c, ok := eligible[id]
		if !ok || c.PublicationState != "ACTIVE" {
			t.Errorf("%s is missing from the active tools", id)
			continue
		}
		wantGrant := id
		if id == "ouf.ingestion.delta.read" {
			wantGrant = "ingestion.operations.read"
		}
		if c.RequiredAuthorization != wantGrant || c.GatewayBindingRef != "capability://"+id || !slices.Equal(c.AllowedActors, []string{"HUMAN"}) {
			t.Errorf("%s has unexpected authorization or binding", id)
		}
	}
}

func sourceAPIPreActivationSnapshot(t *testing.T) *Snapshot {
	t.Helper()
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	s.Version = "1.24.0-analysis-renewal-v1"
	s.PredecessorVersion = "1.23.0-source-api-schema-change-v1"
	for i, c := range s.Capabilities {
		if slices.Contains(sourceAPIActivationIDs, c.CapabilityID) {
			s.Capabilities[i].PublicationState = "INACTIVE"
		}
	}
	return s
}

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
		if c.PublicationState != "ACTIVE" || c.RequiredAuthorization != "ouf."+c.ToolName || c.CapabilityID != c.RequiredAuthorization ||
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
	for _, tc := range []struct {
		name, predecessor     string
		conversation, notices bool
	}{
		{"source API inactive", "a921e8f8d33eefa0dc9a370f3282729fce2e8b98383c240fb9b108fca2aee895", false, false},
		{"source API active", "4b8aac269b109b71da9285fb957fd9fe166893e4f959c8cc7d645146afe37635", true, false},
		{"schema notices active", "13c69877bdf06835e221dd5ef6771d27d9ebcd1202d54b96862b980d65c5354d", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := sourceAPIPreActivationSnapshot(t)
			for i, c := range s.Capabilities {
				if tc.conversation && c.NextPolicy == "sourceAPI" && (tc.notices || c.ToolName != "source.onboarding.notices.read") {
					s.Capabilities[i].PublicationState = "ACTIVE"
				}
			}
			sum, err := s.Checksum()
			if err != nil || AnalysisPredecessor(sum) != tc.predecessor {
				t.Fatalf("wrong predecessor for %s: %s (%v)", sum, AnalysisPredecessor(sum), err)
			}
			if AnalysisCSVWriteManifest(sum) != servicePredecessorActive {
				t.Fatal("file-plan storage fence changed")
			}
		})
	}
}
