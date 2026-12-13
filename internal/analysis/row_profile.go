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
	if !manifest.RowModelV2Enabled() || unit.UnitRef != "collection:0" && unit.UnitRef != "table:0" {
		return RowContracts{}, nil
	}
	rules, err := selectedRowUnits()
	if err != nil {
		return RowContracts{}, err
	}
	for _, rule := range rules {
		if rule.Tenant == tenant && rule.Unit == unit {
			return rowV2Contracts(), nil
		}
	}
	return RowContracts{}, nil
}

func selectedRowUnits() ([]rowUnit, error) {
	var rules struct {
		Units []rowUnit `json:"units"`
	}
	raw := []byte(os.Getenv(RowUnitsSetting))
	if !ValidEvidenceJSON(raw) || json.Unmarshal(raw, &rules) != nil || rules.Units == nil {
		return nil, ErrProfile
	}
	h, err := rowHash(previewObject(raw))
	if err != nil || h != os.Getenv(RowUnitsHashSetting) {
		return nil, ErrProfile
	}
	canonical, err := json.Marshal(rules)
	if err != nil {
		return nil, ErrProfile
	}
	if typed, err := rowHash(previewObject(canonical)); err != nil || typed != h {
		return nil, ErrProfile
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
			return nil, ErrProfile
		}
		seen[k] = true
	}
	return rules.Units, nil
}

// The switch requires a verified API unit selection. The owner still has
// to authorize the current observation for the selected practice or run.
func RowPeriodicConfigured() bool {
	if !manifest.RowModelPeriodicEnabled() {
		return false
	}
	rules, err := selectedRowUnits()
	if err != nil {
		return false
	}
	for _, rule := range rules {
		if rule.Unit.UnitRef == "collection:0" {
			return true
		}
	}
	return false
}

func RowPeriodicUnit(unit UnitProfileRef) bool {
	if !manifest.RowModelPeriodicEnabled() || unit.UnitRef != "collection:0" {
		return false
	}
	rules, err := selectedRowUnits()
	if err != nil {
		return false
	}
	for _, rule := range rules {
		if rule.Unit == unit {
			return true
		}
	}
	return false
}

func (start BatchStart) checkRowSelection(tenant string) error {
	unit := start.Profile.unitProfileRef()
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
	}
	selected, err := selectedContracts(tenant, *unit)
	if err != nil || pinned != selected {
		return ErrProfile
	}
	return nil
}
