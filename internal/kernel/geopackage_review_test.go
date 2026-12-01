package kernel

import (
	"encoding/json"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/jsonschema-go/jsonschema"
)

func TestGeoPackageSpatialReviewSchema(t *testing.T) {
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	var schema jsonschema.Schema
	for _, c := range m.ToolEligible() {
		if c.ToolName == "source.onboarding.review.prepare" {
			if err := json.Unmarshal(c.InputSchema, &schema); err != nil {
				t.Fatal(err)
			}
		}
	}
	resolved, err := schema.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	nodes := func(unit string, managed, spatial bool) (railObject, railObject) {
		t.Helper()
		var proposal railObject
		if err := json.Unmarshal([]byte(reviewExecutionJSON), &proposal); err != nil {
			t.Fatal(err)
		}
		if managed {
			proposal["contract"] = "ouf.managed-unit-execution-proposal.v1"
		}
		crsPolicy := railObject{"sourceAxisOrder": "XY", "mismatchAction": "REJECT"}
		if spatial {
			proposal["udp"].(railObject)["spatial"] = railObject{
				"policyRef": "urn:test:spatial", "relationships": []any{},
				"geometry": railObject{"sourceField": "urn:test:geometry", "expectedSourceCrs": "EPSG:4326",
					"canonicalSrid": 4326, "normalizationVersion": "test-v1", "accessLabel": "RESTRICTED", "crsPolicy": crsPolicy},
			}
		}
		args := railObject{"sourceId": "cameras", "onboardingVersionId": unitProfile, "expectedVersion": 1, "commandKey": unitProfile, "executionProposal": proposal}
		if unit != "" {
			args["unitProfileRef"] = railObject{"profileId": unitProfile, "profileVersion": 2, "unitRef": unit, "schemaHash": structuralHash}
		}
		return args, crsPolicy
	}
	control := railObject{"sourceX": 1, "sourceY": 2, "targetX": 3, "targetY": 4, "tolerance": 1}
	operation := railObject{"operationId": "test", "sourceSrid": 4326, "targetSrid": 3003,
		"pipeline": "+proj=pipeline +step +proj=noop", "projVersion": "test",
		"accuracyMeters": nil, "accuracyStatement": "fixture", "sourceBounds": []int{0, 0, 3, 4},
		"controlPoints": []railObject{control, control}, "requiredGrids": railObject{}}
	for _, tc := range []struct {
		name, unit              string
		managed, spatial, valid bool
		change                  func(railObject)
	}{
		{"layer reject", "layer:0", true, true, true, nil},
		{"layer convert", "layer:0", true, true, true, func(p railObject) { p["mismatchAction"], p["sourceOperation"] = "CONVERT", operation }},
		{"closed operation", "layer:0", true, true, false, func(p railObject) { p["sourceOperation"] = railObject{"unknown": true} }},
		{"closed policy", "layer:0", true, true, false, func(p railObject) { p["unknown"] = true }},
		{"layer without spatial", "layer:0", true, false, false, nil},
		{"layer typed csv", "layer:0", false, false, false, nil},
		{"non-layer with spatial", "sheet:0", true, true, false, nil},
		{"missing layer selection", "", true, true, false, nil},
		{"worksheet", "sheet:0", true, false, true, nil},
		{"csv", "", false, false, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args, policy := nodes(tc.unit, tc.managed, tc.spatial)
			if tc.change != nil {
				tc.change(policy)
			}
			raw, err := json.Marshal(args)
			if err != nil {
				t.Fatal(err)
			}
			var canonical any
			if err := json.Unmarshal(raw, &canonical); err != nil {
				t.Fatal(err)
			}
			if err := resolved.Validate(canonical); (err == nil) != tc.valid {
				t.Fatalf("valid=%v, errore=%v", tc.valid, err)
			}
		})
	}
}
