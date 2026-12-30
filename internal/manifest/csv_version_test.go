package manifest

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
)

func TestCSVVersionPlanForms(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	for _, on := range []bool{false, true} {
		flag := ""
		if on {
			flag = "true"
		}
		t.Setenv(CSVVersionSetting, flag)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range m.Capabilities {
			if c.ToolName != "source.analysis.plan" {
				continue
			}
			var doc jsonschema.Schema
			if json.Unmarshal(c.InputSchema, &doc) != nil {
				t.Fatal("plan")
			}
			schema, err := doc.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			unit := map[string]any{"profileId": uuid.NewString(), "profileVersion": 1, "unitRef": "table:0", "schemaHash": "sha256:" + strings.Repeat("a", 64)}
			args := map[string]any{"commandKey": uuid.NewString(), "mode": "BATCH_V1", "assetId": uuid.NewString(), "tableDiscoveryVersion": 1, "unitProfileRef": unit}
			check := func(want bool) {
				t.Helper()
				raw, _ := json.Marshal(args)
				var val any
				json.Unmarshal(raw, &val)
				if err := schema.Validate(val); (err == nil) != want {
					t.Fatal(on, err)
				}
			}
			check(true)
			args["csvChoice"] = strings.Repeat("a", 64)
			check(on)
			unit["unitRef"] = "sheet:1"
			check(false)
			unit["unitRef"] = "table:0"
			args["destination"] = map[string]any{"mode": "REPLACE", "sourceId": "csv-" + uuid.NewString(), "basePracticeRef": uuid.NewString(), "basePublicationRef": "bundle"}
			check(false)
			delete(args, "csvChoice")
			check(on)
			d := args["destination"].(map[string]any)
			d["basePublicationRef"] = "bundle-a:1:sha256:" + strings.Repeat("a", 64)
			check(on)
			d["basePublicationRef"] = "bundle-a:1:sha256:abcd"
			check(false)
			d["basePublicationRef"] = "bundle-a"
			delete(d, "basePracticeRef")
			check(false)
			args["destination"] = map[string]any{"mode": "NEW"}
			check(on)
			args["destination"].(map[string]any)["name"] = "private"
			check(false)
		}
	}
}
