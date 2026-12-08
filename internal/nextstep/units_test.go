package nextstep

import (
	"fmt"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func unitRail(t *testing.T) (*manifest.Snapshot, Engine) {
	t.Helper()
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	e := Engine{Errors: m.NextErrors, Valid: func(tool string, args Object) bool {
		for _, c := range m.Capabilities {
			if c.ToolName == tool {
				return resolve(t, c.InputSchema).Validate(asJSON(t, args)) == nil
			}
		}
		return false
	}}
	return m, e
}

func TestUnitInventoryReachability(t *testing.T) { // MCP-62E-01
	m, e := unitRail(t)
	const profile = "11111111-1111-4111-8111-111111111111"
	cap := manifest.Capability{ToolName: "source.file.preview"}
	for _, count := range []int{0, 1, 2, 4, 5, 12, 64} {
		rows := make([]any, count)
		for i := range rows {
			rows[i] = Object{"unitRef": fmt.Sprintf("sheet:%d", i), "status": "READY", "name": "private-name"}
		}
		seen := map[string]bool{}
		input := Object{"view": "UNITS", "profileId": profile}
		for offset := 0; ; {
			next := e.Evaluate(cap, m.NextPolicies["preview"], input, Object{"profileId": profile, "units": rows[offset:], "hasMore": false}, false)
			if count == 0 {
				if next["reasonCode"] != "SOURCE_UNITS_NONE_READY" || next["actor"] != "AGENT" {
					t.Fatal(next)
				}
				break
			}
			alts := []Object{next}
			if next["action"] == "BLOCKED" {
				alts = next["alternatives"].([]Object)
				if next["reasonCode"] != "SOURCE_UNIT_SELECTION_REQUIRED" || next["actor"] != "AGENT" || len(alts) > 4 {
					t.Fatal(next)
				}
			}
			if strings.Contains(fmt.Sprint(next), "private-name") {
				t.Fatal("sheet name in workflow instructions")
			}
			more := false
			for _, alt := range alts {
				args := alt["arguments"].(Object)
				if args["profileId"] != profile || !e.Valid(cap.ToolName, args) {
					t.Fatal(alt)
				}
				if args["view"] == "UNIT" {
					ref := args["unitRef"].(string)
					if seen[ref] {
						t.Fatal("duplicate option", ref)
					}
					seen[ref] = true
				} else {
					n := args["offset"].(int)
					if n <= offset || n >= count {
						t.Fatal("invalid continuation", n)
					}
					input, offset, more = args, n, true
				}
			}
			if !more {
				break
			}
		}
		if len(seen) != count {
			t.Fatalf("offered %d of %d units", len(seen), count)
		}
	}
}

func TestCSVUnitRailCallCount(t *testing.T) { // MCP-62E-02
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	m, e := unitRail(t)
	const id = "11111111-1111-4111-8111-111111111111"
	c := manifest.Capability{ToolName: "source.file.preview"}
	count := func(unit bool) int {
		t.Helper()
		job := Object{"workflowState": "SUCCEEDED", "resultRef": id, "assetId": id}
		page := Object{"format": "CSV", "profileId": id, "assetId": id, "columns": []any{Object{"name": "id"}}}
		if unit {
			job["unitSummary"] = Object{"readyUnits": 1, "singleReadyUnitRef": "table:0"}
			page["status"], page["unitRef"], page["profileVersion"], page["schemaHash"] = "READY", "table:0", 1, "sha256:"+strings.Repeat("a", 64)
			page["unitKind"], page["origin"] = "TABLE", Object{"assetId": id}
		}
		input := Object{"assetId": id, "jobId": id}
		for i, obs := range []Object{job, page} {
			next := e.Evaluate(c, m.NextPolicies["preview"], input, obs, false)
			args := next["arguments"].(Object)
			tool := next["tool"].(string)
			if !e.Valid(tool, args) || unit && i == 0 && args["view"] != "UNIT" {
				t.Fatal(next)
			}
			if tool == "source.analysis.plan" {
				if unit && (args["mode"] != "BATCH_V1" || args["work"] != nil) {
					t.Fatal("table preview did not offer the governed batch", next)
				}
				return i + 1
			}
			input = args
		}
		t.Fatal("no analysis plan")
		return 0
	}
	if legacy, unit := count(false), count(true); legacy != 2 || unit != legacy {
		t.Fatalf("calls to first plan: historical %d, unit %d", legacy, unit)
	}
}

func TestGeoPackageReadySelection(t *testing.T) {
	m, e := unitRail(t)
	const profile = "11111111-1111-4111-8111-111111111111"
	cap := manifest.Capability{ToolName: "source.file.preview"}
	input := Object{"view": "UNITS", "profileId": profile}
	ready := Object{"unitRef": "layer:0", "unitKind": "LAYER", "status": "READY"}
	rejected := Object{"unitRef": "layer:1", "unitKind": "LAYER", "status": "REJECTED", "rejection": Object{"code": "GPKG_GEOMETRY_3D"}}
	evaluate := func(rows []any, readyCount int) Object {
		return e.Evaluate(cap, m.NextPolicies["preview"], input, Object{"profileId": profile, "units": rows, "hasMore": false,
			"unitSummary": Object{"readyUnits": readyCount}}, false)
	}
	t.Run("un layer pronto in entrambi gli ordini", func(t *testing.T) {
		readySecond := Object{"unitRef": "layer:1", "unitKind": "LAYER", "status": "READY"}
		rejectedFirst := Object{"unitRef": "layer:0", "unitKind": "LAYER", "status": "REJECTED", "rejection": rejected["rejection"]}
		for _, tc := range []struct {
			rows     []any
			selected string
		}{
			{[]any{ready, rejected}, "layer:0"},
			{[]any{rejectedFirst, readySecond}, "layer:1"},
		} {
			next := evaluate(tc.rows, 1)
			if next["action"] != "CALL_TOOL" || next["arguments"].(Object)["unitRef"] != tc.selected {
				t.Fatal(next)
			}
		}
	})
	t.Run("selezione manuale tra più layer pronti", func(t *testing.T) {
		next := evaluate([]any{ready, rejected, Object{"unitRef": "layer:2", "unitKind": "LAYER", "status": "READY"}}, 2)
		choices := next["alternatives"].([]Object)
		if next["action"] != "BLOCKED" || len(choices) != 2 ||
			choices[0]["arguments"].(Object)["unitRef"] != "layer:0" || choices[1]["arguments"].(Object)["unitRef"] != "layer:2" {
			t.Fatal(next)
		}
	})
	t.Run("ultima pagina con altri layer pronti", func(t *testing.T) {
		if next := evaluate([]any{ready}, 2); next["action"] != "BLOCKED" {
			t.Fatal(next)
		}
	})
	t.Run("unico layer pronto con altre pagine", func(t *testing.T) {
		next := e.Evaluate(cap, m.NextPolicies["preview"], input, Object{
			"profileId": profile, "units": []any{ready, rejected}, "hasMore": true, "nextOffset": 2,
			"unitSummary": Object{"readyUnits": 1},
		}, false)
		args, _ := next["arguments"].(Object)
		if next["action"] != "CALL_TOOL" || next["tool"] != cap.ToolName ||
			args["view"] != "UNIT" || args["profileId"] != profile || args["unitRef"] != "layer:0" {
			t.Fatal(next)
		}
	})
	for _, code := range []string{
		"GPKG_METADATA_MISSING", "GPKG_MULTIPLE_GEOMETRY_COLUMNS", "GPKG_GEOMETRY_3D", "GPKG_PRIMARY_KEY_INVALID", "GPKG_CRS_UNDECLARED",
	} {
		t.Run(code, func(t *testing.T) {
			rejected["rejection"] = Object{"code": code}
			next := evaluate([]any{rejected}, 0)
			detail := UnitRejectionMessage(code)
			if next["reasonCode"] != "SOURCE_UNITS_NONE_READY" || detail == "" || !strings.Contains(fmt.Sprint(next), detail) {
				t.Fatal(next)
			}
		})
	}
	t.Run("anteprima geometrica richiesta esplicitamente", func(t *testing.T) {
		next := e.Evaluate(cap, m.NextPolicies["preview"], Object{"view": "GEOMETRY", "profileId": profile, "unitRef": "layer:0"},
			Object{"profileId": profile, "samples": []any{}}, false)
		if next["action"] != "DONE" || next["outcome"] != "SUCCEEDED" || next["tool"] != nil {
			t.Fatal(next)
		}
	})
}

func TestGeoPackageProfileWithoutReadyUnitsReadsInventory(t *testing.T) {
	m, e := unitRail(t)
	const profile = "11111111-1111-4111-8111-111111111111"
	for _, policy := range []string{"profile", "preview"} {
		t.Run(policy, func(t *testing.T) {
			cap := manifest.Capability{ToolName: "source.file." + policy}
			summary := Object{"readyUnits": 0}
			next := e.Evaluate(cap, m.NextPolicies[policy], Object{}, Object{
				"workflowState": "SUCCEEDED", "resultRef": profile, "unitSummary": summary,
			}, false)
			args, _ := next["arguments"].(Object)
			if next["action"] != "CALL_TOOL" || next["tool"] != "source.file.preview" ||
				args["view"] != "UNITS" || args["profileId"] != profile {
				t.Fatalf("expected inventory from %s summary, got %v", policy, next)
			}

			next = e.Evaluate(manifest.Capability{ToolName: "source.file.preview"}, m.NextPolicies["preview"], args, Object{
				"profileId": profile, "unitSummary": summary, "hasMore": false,
				"units": []any{Object{"unitRef": "layer:0", "unitKind": "LAYER", "status": "REJECTED",
					"rejection": Object{"code": "GPKG_GEOMETRY_3D"}}},
			}, false)
			if next["reasonCode"] != "SOURCE_UNITS_NONE_READY" ||
				!strings.Contains(fmt.Sprint(next), "Il layer contiene coordinate Z o M.") {
				t.Fatalf("expected rejection detail in Italian, got %v", next)
			}
		})
	}
}
