package manifest

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

func TestGeoPackageSharedSpatialContract(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/contract-extraction-unit-v1-schemas.json")
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Defs map[string]any `json:"$defs"`
	}
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	for _, cap := range m.Capabilities {
		if cap.ToolName != "source.onboarding.review.prepare" {
			continue
		}
		var input struct {
			Properties struct {
				ExecutionProposal struct {
					OneOf []struct {
						Properties struct {
							UDP struct {
								Properties map[string]map[string]any
							}
						}
					}
				}
			}
		}
		if err := json.Unmarshal(cap.InputSchema, &input); err != nil {
			t.Fatal(err)
		}
		branches := input.Properties.ExecutionProposal.OneOf
		if len(branches) != 2 || branches[0].Properties.UDP.Properties["spatial"] != nil {
			t.Fatal("il ramo storico deve mantenere il contratto UDP precedente")
		}
		got := branches[1].Properties.UDP.Properties["spatial"]
		defs := got["$defs"]
		delete(got, "$defs")
		wantDefs := map[string]any{"managedUnitSpatialOperation": expected.Defs["managedUnitSpatialOperation"]}
		if !reflect.DeepEqual(got, expected.Defs["managedUnitSpatial"]) || !reflect.DeepEqual(defs, wantDefs) {
			t.Fatal("schema spaziale diverso dal contratto D-110")
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(cap.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		if _, err := schema.Resolve(nil); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("capability di preparazione della review assente")
}
