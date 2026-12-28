package nextstep

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
)

func TestRowModelAPIStartSwitch(t *testing.T) {
	for _, v2 := range []string{"false", "true"} {
		t.Run("v2="+v2, func(t *testing.T) {
			t.Setenv(manifest.RowModelV2Setting, v2)
			checkRowModelAPIStartSwitch(t)
		})
	}
}

func checkRowModelAPIStartSwitch(t *testing.T) {
	profile := uuid.NewString()
	var baseline string
	for _, enabled := range []string{"", "false", "true"} {
		t.Setenv(manifest.RowModelSetting, enabled)
		snapshot, err := manifest.Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, err := snapshot.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		if baseline == "" {
			baseline = sum
		}
		if enabled != "true" && sum != baseline {
			t.Fatal("baseline changed")
		}
		if enabled == "true" && (sum == baseline || !slices.Contains(manifest.AnalysisManifests(sum), baseline) || manifest.AnalysisCSVWriteManifest(sum) != manifest.AnalysisCSVWriteManifest(baseline)) {
			t.Fatal("missing compatibility fence")
		}
		cap, _ := analysis.Find(snapshot, "source.analysis.plan")
		var schema jsonschema.Schema
		if err = json.Unmarshal(cap.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		resolved, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		valid := func(_ string, args Object) bool {
			raw, _ := json.Marshal(args)
			var wire Object
			return json.Unmarshal(raw, &wire) == nil && resolved.Validate(wire) == nil
		}
		// D-129 file starts keep their own discriminator in every snapshot.
		file := Object{"mode": analysis.BatchMode, "assetId": uuid.NewString(), "profileId": profile, "schemaHash": strings.Repeat("a", 64),
			"commandKey": uuid.NewString(), "tableDiscoveryVersion": 1, "unitProfileRef": analysis.UnitProfileRef{
				ProfileID: profile, Version: 1, UnitRef: "table:0", SchemaHash: "sha256:" + strings.Repeat("a", 64)}}
		if !valid("", file) {
			t.Fatal("D-129 file start rejected", enabled)
		}
		file["discoveryKind"], file["discoveryVersion"] = analysis.SchemaDiscovery, 1
		if valid("", file) {
			t.Fatal("mixed file and API start", enabled)
		}
		engine := Engine{BatchActive: true, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }, Valid: valid}
		next := engine.apiResult(apiRead, Object{"view": "UNIT", "practiceRef": "practice"}, Object{"profileId": profile, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": "sha256:" + strings.Repeat("a", 64), "status": "READY", "columns": []any{}})
		args, ok := next["arguments"].(Object)
		if !ok || next["tool"] != "source.analysis.plan" || args["tableDiscoveryVersion"] != nil {
			t.Fatal(next)
		}
		if enabled == "true" {
			if len(args) != 5 || args["discoveryKind"] != analysis.SchemaDiscovery || args["discoveryVersion"] != 1 {
				t.Fatal(args)
			}
		} else if len(args) != 3 {
			t.Fatal("legacy form changed", args)
		}
		args["discoveryKind"], args["discoveryVersion"] = analysis.SchemaDiscovery, 1
		if valid("", args) != (enabled == "true") {
			t.Fatal("switch", args)
		}
		args["discoveryVersion"] = 2
		if valid("", args) {
			t.Fatal("version downgrade")
		}
		delete(args, "discoveryVersion")
		if valid("", args) {
			t.Fatal("missing version")
		}
		delete(args, "discoveryKind")
		args["tableDiscoveryVersion"] = 1
		if valid("", args) {
			t.Fatal("file discriminator on API")
		}
	}
}
