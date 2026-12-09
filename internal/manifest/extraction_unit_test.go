package manifest

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"
)

// The fixture is shared verbatim with the Gateway contract. Compare keywords,
// references and required lists before resolving them against the tool root.
func TestExtractionUnitArgumentFragments(t *testing.T) { // MCP-62E-03
	var contract struct {
		Defs  map[string]any            `json:"$defs"`
		Tools map[string]map[string]any `json:"tools"`
	}
	raw, err := os.ReadFile("testdata/contract-extraction-unit-v1-schemas.json")
	if err != nil || json.Unmarshal(raw, &contract) != nil {
		t.Fatal("contract fixture unavailable", err)
	}
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	ref := func(name string) any { return map[string]any{"$ref": "#/$defs/" + name} }
	count := 0
	for _, c := range m.Capabilities {
		delta, ok := contract.Tools[c.ToolName]
		if !ok {
			continue
		}
		count++
		t.Run(c.ToolName, func(t *testing.T) {
			equal := func(got, want any) {
				t.Helper()
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("got %v, want %v", got, want)
				}
			}
			var s map[string]any
			if err := json.Unmarshal(c.InputSchema, &s); err != nil {
				t.Fatal(err)
			}
			defs := s["$defs"].(map[string]any)
			props := s["properties"].(map[string]any)
			for k, v := range defs {
				if expected, ok := contract.Defs[k]; ok {
					if k == "uploadMediaType" {
						media := v.(map[string]any)
						values := media["enum"].([]any)
						equal(values[len(values)-1], "application/geopackage+sqlite3")
						media["enum"] = values[:len(values)-1]
					}
					equal(v, expected)
				}
			}
			switch c.ToolName {
			case "source.file.upload":
				file := props["file"].(map[string]any)["properties"].(map[string]any)
				equal(file["mime_type"], ref("uploadMediaType"))
				equal(defs["uploadMediaType"], contract.Defs["uploadMediaType"])
			case "source.file.profile":
				equal(props["readOptions"], ref("xlsxReadOptions"))
				equal(defs["xlsxReadOptions"], contract.Defs["xlsxReadOptions"])
			case "source.file.preview":
				branches := s["oneOf"].([]any)
				equal(props["unitRef"], ref("unitRef"))
				equal(defs["unitRef"], contract.Defs["unitRef"])
				equal(defs["uuid"], contract.Defs["uuid"])
				want := delta["newOneOfBranches"].([]any)
				equal(len(branches), 6+len(want)+1)
				equal(branches[6:6+len(want)], want)
				b, _ := json.Marshal(branches[0])
				if fmt.Sprintf("%x", sha256.Sum256(b)) != "043c97227257b58eadeb1b8f6d450082cb80ab12467dbda420082a9081c1879a" {
					t.Fatal("BATCH_V1 preview changed")
				}
				// Digest only the five unchanged historical branches.
				b, _ = json.Marshal(branches[1:6])
				if fmt.Sprintf("%x", sha256.Sum256(b)) != "6e237f6562fe96099883e4102c4a5b6994e7378feac31de58c684ea1aa31b717" {
					t.Fatal("legacy preview branches changed")
				}
			default:
				equal(props["unitProfileRef"], ref("unitProfileRef"))
				for _, name := range []string{"uuid", "unitRef", "unitProfileRef"} {
					equal(defs[name], contract.Defs[name])
				}
				if v, ok := delta["oneOf"]; ok {
					forms := s["oneOf"].([]any)
					want := v.([]any)
					for i, form := range forms[2:4] {
						var required []any
						for _, key := range form.(map[string]any)["required"].([]any) {
							if key != "expectedRevision" && key != "work" {
								required = append(required, key)
							}
						}
						equal(required, want[i].(map[string]any)["required"])
					}
				}
				if v, ok := delta["anyOf"]; ok {
					forms := s["anyOf"]
					if c.ToolName == "source.onboarding.create" {
						forms = s["then"].(map[string]any)["anyOf"]
					}
					equal(forms, v)
				}
				if c.ToolName == "source.onboarding.review.prepare" {
					arms := props["executionProposal"].(map[string]any)["oneOf"].([]any)
					legacy, unit := arms[0].(map[string]any), arms[1].(map[string]any)
					b, _ := json.Marshal(legacy)
					if fmt.Sprintf("%x", sha256.Sum256(b)) != "caf1507de2bdb81bb0808a6725433e7f5a1f7e9007fb1fb9356394e2421cec77" {
						t.Fatal("typed-csv:v2 changed")
					}
					equal(unit["$id"], "urn:ouf:managed-unit-execution-proposal:v1")
					equal(unit["properties"].(map[string]any)["contract"], map[string]any{"const": "ouf.managed-unit-execution-proposal.v1"})
					udp := unit["properties"].(map[string]any)["udp"].(map[string]any)
					delete(udp["properties"].(map[string]any), "spatial")
					b, _ = json.Marshal(unit)
					if fmt.Sprintf("%x", sha256.Sum256(b)) != "61b8155e4e29ea4cbc578c179e5e5532b98d02c346b33caf89f07d8ca6121f67" {
						t.Fatal("managed-unit:v1 changed")
					}
				}
			}
		})
	}
	if count != len(contract.Tools) {
		t.Fatalf("covered %d of %d tools", count, len(contract.Tools))
	}
}
