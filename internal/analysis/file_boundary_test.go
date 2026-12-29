package analysis

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFileAnalysis935(t *testing.T) {
	const marker = "PRIVATE_SENT_900"

	t.Run("legacy columns hash", func(t *testing.T) {
		_, pin, _ := fixture(t, 1)
		pin.UnitRef = "table:0"
		page := map[string]any{"headerConfirmed": true, "sourceKind": "FILE", "schema": "ouf.source-unit-profile.v1", "status": "READY", "origin": map[string]any{"assetId": pin.AssetID}, "unitRef": pin.UnitRef, "profileId": pin.ProfileID, "profileVersion": pin.Version, "schemaHash": pin.SchemaHash, "columnsHash": "sha256:" + strings.Repeat("b", 64), "columnCount": 1, "view": "UNIT", "offset": 0, "hasMore": false, "columns": []any{map[string]any{"name": "data", "ordinal": 0}}}
		got, _, err := parseProfilePage(wire255(page), pin.AssetID, pin.ProfileID, pin.unitProfileRef(), Profile{}, 0, 1)
		if err != nil || got != pin {
			t.Fatal("excluded hash changed profile", err, got)
		}
	})
	t.Run("columns", func(t *testing.T) {
		_, pin, _ := fixture(t, 2)
		page := map[string]any{"assetId": pin.AssetID, "format": "CSV", "profileId": pin.ProfileID, "profileVersion": pin.Version, "schemaHash": pin.SchemaHash, "columnCount": 2, "view": "COLUMNS", "offset": 1, "hasMore": false, "columns": []any{map[string]any{"name": marker}}}
		for _, v := range []any{nil, "true", false, true} {
			if v != nil {
				page["headerConfirmed"] = v
			}
			raw, _ := json.Marshal(page)
			_, names, err := previewPage(raw, pin.AssetID, pin.ProfileID, pin, 1, 1)
			if (err == nil) != (v == true) {
				t.Errorf("confirmation %v names=%v err=%v", v, names, err)
			}
		}
	})
	t.Run("destinations", func(t *testing.T) {
		item := listed(marker)
		lists, err := readCSVLists(wire255([]any{map[string]any{"name": marker, "visibleRows": marker, "destination": item.Destination, "visibleSince": item.VisibleSince}}))
		if err != nil {
			t.Fatal(err)
		}
		s := CSVSelection{}
		s.offer(lists)
		if strings.Contains(string(wire255([]any{s, s.question("id", "")})), marker) {
			t.Fatal("name persisted or returned")
		}
	})
}
