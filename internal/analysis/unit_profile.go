package analysis

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

var unitPattern = regexp.MustCompile(`^(table|sheet|layer|collection):(0|[1-9][0-9]{0,3})$`)
var unitHash = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

var bindingPattern = regexp.MustCompile(`^gateway://sources/[a-z0-9][a-z0-9-]{0,62}$`)
var collectionPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

func ValidCollectionOrigin(binding, collection string) bool {
	return bindingPattern.MatchString(binding) && collectionPattern.MatchString(collection)
}

type UnitProfileRef struct {
	ProfileID  string `json:"profileId"`
	Version    int    `json:"profileVersion"`
	UnitRef    string `json:"unitRef"`
	SchemaHash string `json:"schemaHash"`
}

func (p Profile) unitProfileRef() *UnitProfileRef {
	if p.UnitRef == "" {
		return nil
	}
	return &UnitProfileRef{ProfileID: p.ProfileID, Version: p.Version, UnitRef: p.UnitRef, SchemaHash: p.SchemaHash}
}

func (r UnitProfileRef) Valid() bool {
	return CanonicalUUID(r.ProfileID) && r.Version > 0 && r.Version <= 2147483647 && len(r.UnitRef) <= 16 && unitPattern.MatchString(r.UnitRef) && unitHash.MatchString(r.SchemaHash)
}

// UnitError carries only contract-defined codes across the owner boundary.
type UnitError string

func (e UnitError) Error() string { return string(e) }

func OwnerUnitError(code string) error {
	switch code {
	case "ONB_UNIT_SCHEMA_CHANGED", "ONB_UNIT_PROFILE_CHANGED", "ONB_PROFILE_UNIT_NOT_FOUND",
		"ONB_UNIT_REJECTED", "ONB_UNIT_SELECTION_CHANGED", "ONB_UNIT_ALREADY_BOUND",
		"ONB_UNIT_ASSET_ALREADY_BOUND", "ONB_UNIT_PROFILE_OUTDATED", "ONB_UNIT_FORMAT_UNSUPPORTED",
		"ONB_FILE_MEDIA_TYPE_MISMATCH", "ONB_FILE_MEDIA_TYPE_UNSUPPORTED", "ONB_FILE_LIMIT_EXCEEDED",
		"ONB_READ_OPTIONS_UNSUPPORTED", "ONB_FILE_PROFILE_NOT_FOUND":
		return UnitError(code)
	}
	return nil
}

func (c Coordinator) PlanUnit(ctx context.Context, i orchestration.Identity, unit UnitProfileRef, expected int64, work []Work) (View, error) {
	if !unit.Valid() || (strings.HasPrefix(unit.UnitRef, "collection:") && unit.UnitRef != "collection:0") {
		return View{}, ErrInvalid
	}
	return c.plan(ctx, i, "", unit.ProfileID, &unit, expected, work)
}

func (c Coordinator) readProfilePage(ctx context.Context, i orchestration.Identity, checksum, asset, profile string, unit *UnitProfileRef, pin Profile, offset, limit int) (Profile, []string, error) {
	body, err := c.readOwnedProfilePage(ctx, i, checksum, asset, profile, unit, offset, limit)
	if err != nil {
		return Profile{}, nil, err
	}
	return parseProfilePage(body, asset, profile, unit, pin, offset, limit)
}

type profilePage struct {
	Profile
	Schema, Status, SourceKind, ColumnsHash string
	Origin                                  struct{ AssetID, BindingRef, Collection string }
	UnitKind                                string
	View                                    string
	Offset, NextOffset                      *int
	HasMore                                 *bool
	Columns                                 []json.RawMessage
}

func (page *profilePage) normalize(unit *UnitProfileRef, batch bool) (string, error) {
	if unit == nil {
		if page.UnitRef != "" {
			return "", ErrProfile
		}
		return "COLUMNS", nil
	}
	// CodelistChatProjection retains origin.assetId and the pinned unit,
	// but omits both file discriminators. Never infer an API origin.
	projected := manifest.CodelistEnabled() && unit.UnitRef != "collection:0" && page.Schema == "" && page.SourceKind == "" && (page.AssetID == "" || page.AssetID == page.Origin.AssetID)
	if projected {
		page.Schema, page.SourceKind = "ouf.source-unit-profile.v1", "FILE"
	}
	if page.Schema != "ouf.source-unit-profile.v1" || page.UnitRef != unit.UnitRef {
		return "", ErrProfile
	}
	if unit.UnitRef == "collection:0" {
		if page.SourceKind != "API" || page.UnitKind != "COLLECTION" || page.AssetID != "" || page.Origin.AssetID != "" || !ValidCollectionOrigin(page.Origin.BindingRef, page.Origin.Collection) {
			return "", ErrProfile
		}
	} else if page.SourceKind != "FILE" || !CanonicalUUID(page.Origin.AssetID) {
		return "", ErrProfile
	}
	if page.Version != unit.Version {
		return "", UnitError("ONB_UNIT_PROFILE_CHANGED")
	}
	if page.Status == "REJECTED" {
		return "", UnitError("ONB_UNIT_REJECTED")
	}
	if page.Status != "READY" {
		return "", ErrProfile
	}
	if page.SchemaHash != unit.SchemaHash {
		return "", UnitError("ONB_UNIT_SCHEMA_CHANGED")
	}
	page.AssetID = page.Origin.AssetID
	if unit.UnitRef == "table:0" && !batch && !projected {
		page.UnitRef, page.SchemaHash = "", page.ColumnsHash
	}
	return "UNIT", nil
}
