package analysis

import (
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
	"strings"
	"testing"
)

func TestCSVVersionCounts(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting} {
		t.Setenv(k, "true")
	}
	pin := CSVPin{SourceID: "csv-" + uuid.NewString(), PracticeRef: uuid.NewString(), Unit: UnitProfileRef{UnitRef: "table:0", Version: 1, ProfileID: uuid.NewString(), SchemaHash: "sha256:" + strings.Repeat("a", 64)}}
	d := CSVDestination{"REPLACE", pin.SourceID, uuid.NewString(), "bundle"}
	counts := csvObject{"recognized": 7, "returned": 1, "new": 2, "ceased": 3, "kept": 4, "heldRows": 5}
	v := previewObject(wire255(d))
	v["confirmedCounts"] = counts
	body := func() []byte { return wire255(csvObject{"asset": csvObject{"version": v, "unitProfileRef": pin.Unit}}) }
	if c := versionCounts(body(), pin); !c.For(&d) || c.HeldRows != 5 || c.Kept != 4 || c.Returned != 1 {
		t.Fatal(c)
	}
	d.BasePublicationRef = "different"
	if versionCounts(body(), pin).For(&d) {
		t.Fatal("wrong base")
	}
	for _, bad := range []any{nil, -1, 1.3, 1000001, "5"} {
		counts["kept"] = bad
		if versionCounts(body(), pin) != nil {
			t.Fatal("invalid number")
		}
	}
	delete(counts, "kept")
	if versionCounts(body(), pin) != nil {
		t.Fatal("missing kept")
	}
}
