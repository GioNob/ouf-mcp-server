package onboarding

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

func TestProfileDigestsMatchOnboarding(t *testing.T) {
	read := func(name string, dst any) {
		t.Helper()
		body, err := os.ReadFile("../../testdata/chatbot/csv-" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, dst); err != nil {
			t.Fatal(err)
		}
	}
	var flat struct {
		Columns    []Object
		SchemaHash string
		Metadata   struct{ Delimiter string }
	}
	read("profile", &flat)
	var pin analysis.CSVPin
	read("pin", &pin)
	page := flatColumns(pin.AssetID, pin.Unit.ProfileID, pin.Unit.Version, flat.Columns)
	if page.Pin.SchemaHash != flat.SchemaHash {
		t.Fatal("flat schema differs from the published example")
	}
	var model analysis.RowModel
	model.Tenant, model.Contract, model.Catalog = pin.Tenant, pin.Contracts[0], pin.Catalog
	model.Source.UnitProfileRef = pin.Unit
	model.Source.UnitProfileRef.SchemaHash = ""
	var header, decisions []string
	for n, col := range flat.Columns {
		header = append(header, col["name"].(string))
		decisions = append(decisions, pin.KeyDecisions[n].Code)
	}
	unit, got, source := CSV(model, pin.AssetID, pin.PracticeRef, flat.Metadata.Delimiter, header, decisions, false)
	var example json.RawMessage
	read("source", &example)
	if unit.Pin.SchemaHash != pin.Unit.SchemaHash || got.Unit != pin.Unit || got.ProfileHash != pin.ProfileHash || Hash(source) != Hash(example) {
		t.Fatal("unit or public source differs from the published example")
	}
}
