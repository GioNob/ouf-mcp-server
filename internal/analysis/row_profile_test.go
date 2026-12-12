package analysis

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// SHA-256 from the independent ASCII serialization of the complete pair,
// in the order prima, liste. No production rule or source identifier.
const syntheticUnitsH = "sha256:766163f4473697f8f8709908060c0f4653feb007dbd402abd91e33812f60b6ac"

func TestRowProfileReference(t *testing.T) {
	verifyRowHashes(t)
	raw, err := os.ReadFile("../../contracts/row-units-synthetic.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(RowUnitsSetting, string(raw))
	t.Setenv(RowUnitsHashSetting, syntheticUnitsH)
	for _, name := range []string{"prima", "liste"} {
		var c struct{ Model RowModel }
		if err = json.Unmarshal(rowV2Fixture(t, "casi-riferimento/"+name), &c); err != nil {
			t.Fatal(err)
		}
		u, tenant := c.Model.Source.UnitProfileRef, c.Model.Tenant
		got, err := selectedContracts(tenant, u)
		if err != nil || got != rowV2Contracts() {
			t.Fatal(name, err)
		}
		start := BatchStart{Profile: Profile{ProfileID: u.ProfileID, Version: u.Version, UnitRef: u.UnitRef, SchemaHash: u.SchemaHash}}
		if name == "prima" {
			start.Row = &RowProgress{Contracts: got}
		} else {
			start.FileContracts = got
		}
		// BatchStart omits private state on the wire. The SQL profile saves both pins separately.
		type checkpoint struct {
			Row           *RowProgress
			FileContracts RowContracts
		}
		b, err := json.Marshal(checkpoint{start.Row, start.FileContracts})
		var saved checkpoint
		if err != nil || json.Unmarshal(b, &saved) != nil {
			t.Fatal("checkpoint")
		}
		restored := BatchStart{Profile: start.Profile, Row: saved.Row, FileContracts: saved.FileContracts}
		if restored.checkRowSelection(tenant) != nil {
			t.Fatal("restart")
		}
		restored.Profile.UnitRef = map[string]string{"table:0": "collection:0", "collection:0": "table:0"}[u.UnitRef]
		if restored.checkRowSelection(tenant) != ErrProfile {
			t.Fatal("unit swap")
		}
		t.Setenv(manifest.RowModelV2Setting, "false")
		if start.checkRowSelection(tenant) != ErrProfile {
			t.Fatal("silent downgrade")
		}
		t.Setenv(manifest.RowModelV2Setting, "true")
	}
	var units struct{ Units []rowUnit }
	if json.Unmarshal(raw, &units) != nil || len(units.Units) != 2 {
		t.Fatal("reference")
	}
	u := units.Units[0]
	for _, change := range [][2]string{
		{`"tenant":`, `"Tenant":`}, {`"tenant":`, `"tenant":"x","tenant":`},
		{`"unitRef":`, `"sourceId":"x","unitRef":`}, {`"profileId":`, `"profileID":`},
		{`"bundle":`, `"extra":null,"bundle":`}, {`"collection:0"`, `"collection:00"`},
		{"ouf.row-model.v2", "ouf.row-model.v1"},
	} {
		bad := strings.Replace(string(raw), change[0], change[1], 1)
		h, err := rowHash(previewObject([]byte(bad)))
		if err != nil || bad == string(raw) {
			t.Fatal(change)
		}
		t.Setenv(RowUnitsSetting, bad)
		t.Setenv(RowUnitsHashSetting, h)
		if _, err = selectedContracts(u.Tenant, u.Unit); err != ErrProfile {
			t.Fatalf("accepted %v", change)
		}
	}
}

// For the synthetic exchange only. The caller supplies 37's exact object
// and 32's independently published H. Never compute the latter here.
func TestRowProfileExchange(t *testing.T) {
	if os.Getenv("MCP_TEST_ROW_EXCHANGE") != "1" {
		t.Skip("requires 32 and 37 fixtures")
	}
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	var rules struct{ Units []rowUnit }
	if json.Unmarshal([]byte(os.Getenv(RowUnitsSetting)), &rules) != nil || len(rules.Units) == 0 {
		t.Fatal("missing exchange")
	}
	for _, rule := range rules.Units {
		if got, err := selectedContracts(rule.Tenant, rule.Unit); err != nil || got != rowV2Contracts() {
			t.Fatal("independent selection mismatch")
		}
	}
}
