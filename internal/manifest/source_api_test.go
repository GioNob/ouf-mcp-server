package manifest

import (
	"encoding/json"
	"maps"
	"net/http/httptest"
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

func TestSourceAPISUAPProfileContract(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	const (
		binding  = "gateway://sources/suap-fixture"
		practice = "suap-fixture"
		key      = "00000000-0000-4000-8000-000000000001"
	)
	registration := httptest.NewTestServer(t, nil)
	registration.Client()
	endpoint := "https:" + strings.TrimPrefix(registration.URL, "http:")
	for _, profile := range []struct{ collection, stateField, closed string }{
		{"scia_vicinato", "stato_pratica", "EVASA"},
		{"aut_carburanti", "esito_iter", "DEFIN"},
	} {
		t.Run(profile.collection, func(t *testing.T) {
			sourceID := "suap-" + strings.ReplaceAll(profile.collection, "_", "-")
			prepare := map[string]any{
				"practiceRef": practice, "bindingRef": binding, "collection": profile.collection, "sourceId": sourceID,
				"name": "SUAP fixture", "owner": "fixture", "commandKey": key, "extraction": map[string]any{"mode": "CURSOR"},
			}
			valid := map[string]map[string]any{
				"source.api.bindings.read":        {"limit": 4},
				"source.api.collections.read":     {"bindingRef": binding, "practiceRef": practice},
				"source.api.prepare":              prepare,
				"source.api.read":                 {"view": "UNIT", "practiceRef": practice, "profileId": key, "unitRef": "collection:0"},
				"source.api.registration.prepare": {"endpoint": endpoint, "commandKey": key},
				"source.api.collections.select":   {"practiceRef": practice, "bindingRef": binding, "collections": []any{"scia_vicinato", "aut_carburanti"}, "expectedVersion": float64(1), "commandKey": key},
				"source.api.cadence.set":          {"practiceRef": practice, "collection": profile.collection, "sourceId": sourceID, "onboardingVersionId": key, "expectedVersion": float64(1), "pollInterval": "PT1H", "commandKey": key},
			}
			for _, c := range s.ToolEligible() {
				args, ok := valid[c.ToolName]
				if !ok {
					continue
				}
				delete(valid, c.ToolName)
				t.Run(c.ToolName, func(t *testing.T) {
					var schema jsonschema.Schema
					if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
						t.Fatal(err)
					}
					resolved, err := schema.Resolve(nil)
					if err != nil {
						t.Fatal(err)
					}
					if err := resolved.Validate(args); err != nil {
						t.Fatal(err)
					}
					// These are southbound parameters derived from the approved extraction profile.
					for field, value := range map[string]string{"fields": "id," + profile.stateField, "status": profile.closed} {
						bad := maps.Clone(args)
						bad[field] = value
						if err := resolved.Validate(bad); err == nil {
							t.Errorf("accepted a raw provider %s parameter", field)
						}
						if c.ToolName == "source.api.prepare" {
							bad = maps.Clone(args)
							bad["extraction"] = map[string]any{"mode": "CURSOR", field: value}
							if err := resolved.Validate(bad); err == nil {
								t.Errorf("accepted a raw provider %s parameter in extraction", field)
							}
						}
					}
				})
			}
			if len(valid) != 0 {
				t.Fatal("missing SUAP tool descriptors", valid)
			}
		})
	}
}

func TestSchemaChangeManifestPredecessor(t *testing.T) {
	// Historical T2 checksums computed from the pinned manifest, with the
	// original schema for revision.prepare in each publication state.
	for _, tc := range []struct{ name, sum, predecessor string }{
		{"source API inactive", "a92704287569c8ba60a935efdcec01214d2fc8c55062ebfd0c8a4f35bdb32dc4", "a921e8f8d33eefa0dc9a370f3282729fce2e8b98383c240fb9b108fca2aee895"},
		{"source API active", "8f0b516990fb2070dfd766faf4e93a0485844c28016aa81bac610b36e8e4d765", "4b8aac269b109b71da9285fb957fd9fe166893e4f959c8cc7d645146afe37635"},
		{"schema notices active", "643b88265772c27b2701c1943b924dd03b7e9aec3aa523e00578c46563a6bb7a", "13c69877bdf06835e221dd5ef6771d27d9ebcd1202d54b96862b980d65c5354d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AnalysisPredecessor(tc.sum); got != tc.predecessor {
				t.Fatalf("wrong predecessor for %s: %s", tc.sum, got)
			}
			if AnalysisCSVWriteManifest(tc.sum) != servicePredecessorActive {
				t.Fatal("file-plan storage fence changed")
			}
		})
	}
}
