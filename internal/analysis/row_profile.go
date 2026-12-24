package analysis

import (
	"encoding/json"
	"os"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const (
	RowUnitsSetting     = "OUF_ANALYSIS_ROW_MODEL_V2_UNITS"
	RowUnitsHashSetting = "OUF_ANALYSIS_ROW_MODEL_V2_UNITS_HASH"
)

type rowUnit struct {
	Tenant    string         `json:"tenant"`
	Unit      UnitProfileRef `json:"unitProfileRef"`
	Contracts struct {
		Model   string `json:"model"`
		Bundle  string `json:"bundle"`
		Outcome string `json:"outcome"`
	} `json:"contracts"`
}

// The expected H comes from the independently approved Onboarding selection.
// Compare the typed round trip too: unknown fields and case aliases must fail.
func selectedContracts(tenant string, unit UnitProfileRef) (RowContracts, error) {
	var selected RowContracts
	if !manifest.RowModelV2Enabled() || unit.UnitRef != "collection:0" && unit.UnitRef != "table:0" {
		return selected, nil
	}
	var rules struct {
		Units []rowUnit `json:"units"`
	}
	raw := []byte(os.Getenv(RowUnitsSetting))
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &rules) != nil || rules.Units == nil {
		return selected, ErrProfile
	}
	h, err := rowHash(previewObject(raw))
	if err != nil || h != os.Getenv(RowUnitsHashSetting) {
		return selected, ErrProfile
	}
	canonical, err := json.Marshal(rules)
	if err != nil {
		return selected, ErrProfile
	}
	if typed, err := rowHash(previewObject(canonical)); err != nil || typed != h {
		return selected, ErrProfile
	}
	type key struct {
		tenant string
		unit   UnitProfileRef
	}
	seen := make(map[key]bool)
	for _, rule := range rules.Units {
		k := key{rule.Tenant, rule.Unit}
		triple := RowContracts{rule.Contracts.Model, rule.Contracts.Bundle, rule.Contracts.Outcome}
		if seen[k] || rule.Tenant == "" || strings.TrimSpace(rule.Tenant) != rule.Tenant || !rule.Unit.Valid() ||
			(rule.Unit.UnitRef != "collection:0" && rule.Unit.UnitRef != "table:0") || triple != rowV2Contracts() {
			return RowContracts{}, ErrProfile
		}
		seen[k] = true
		if k == (key{tenant, unit}) {
			selected = triple
		}
	}
	return selected, nil
}

func (start BatchStart) checkRowSelection(tenant string) error {
	unit := start.Profile.unitProfileRef()
	if start.ReaderOpening {
		if !negotiateReaders() || csvReaders[savedContract(start.ReaderContract)] == nil || start.CSV != nil || start.Row != nil || start.Seeded || start.FileContracts != rowV2Contracts() || start.TableDiscoveryVersion != 1 || unit == nil || unit.UnitRef != "table:0" {
			return ErrProfile
		}
		return nil
	}
	if start.CSV != nil {
		if start.Row != nil || start.TableDiscoveryVersion != 1 || start.FileContracts != rowV2Contracts() {
			return ErrProfile
		}
		return start.CSV.Validate(tenant, start.Profile)
	}
	if start.Row != nil && (unit == nil || unit.UnitRef != "collection:0" || start.FileContracts != (RowContracts{})) ||
		start.FileContracts != (RowContracts{}) && (unit == nil || unit.UnitRef != "table:0") {
		return ErrProfile
	}
	if unit == nil || start.Row == nil && unit.UnitRef != "table:0" {
		return nil
	}
	pinned := start.FileContracts
	if start.Row != nil {
		pinned = start.Row.Contracts
		if apiV3(start.Row.CodelistProposals) && !manifest.CodelistV3Enabled() || apiV2(start.Row.CodelistProposals) && !manifest.CodelistV2Enabled() {
			return ErrProfile
		}
		if len(start.Row.CodelistProposals) > 0 && (!manifest.CodelistEnabled() || pinned != rowV2Contracts()) {
			return ErrProfile
		}
	}
	selected, err := selectedContracts(tenant, *unit)
	if err != nil || pinned != selected {
		return ErrProfile
	}
	return nil
}
