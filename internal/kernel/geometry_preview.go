package kernel

import (
	"encoding/json"
	"regexp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

const (
	maxGeometrySamples = 3
	maxSampleVertices  = 128
	maxSampleBytes     = 8 * 1024
	maxGeometryBytes   = 32 * 1024
)

var layerPreviewRef = regexp.MustCompile("^layer:(0|[1-9]|[1-5][0-9]|6[0-3])$")
var previewCRS = regexp.MustCompile("^EPSG:[1-9][0-9]{0,5}$")

type geometryPreview struct {
	Schema         string            `json:"schema"`
	View           string            `json:"view"`
	ProfileID      string            `json:"profileId"`
	ProfileVersion int               `json:"profileVersion"`
	UnitRef        string            `json:"unitRef"`
	SchemaHash     string            `json:"schemaHash"`
	SourceCRS      string            `json:"sourceCrs"`
	Samples        []json.RawMessage `json:"samples"`
}

type geometrySample struct {
	GeoJSON    json.RawMessage `json:"geoJson"`
	Simplified *bool           `json:"simplified"`
}

func projectGeometryPreview(body []byte, profileID, unitRef string, limit int) ([]byte, error) {
	if limit == 0 {
		limit = 1
	}
	var preview geometryPreview
	if limit < 1 || limit > maxGeometrySamples || !analysis.ValidEvidenceJSON(body) ||
		json.Unmarshal(body, &preview) != nil || preview.Schema != "ouf.source-unit-geometry.v1" ||
		preview.View != "GEOMETRY" || preview.ProfileID != profileID || preview.UnitRef != unitRef ||
		!layerPreviewRef.MatchString(unitRef) || !previewCRS.MatchString(preview.SourceCRS) || preview.Samples == nil ||
		!(analysis.UnitProfileRef{ProfileID: preview.ProfileID, Version: preview.ProfileVersion, UnitRef: preview.UnitRef, SchemaHash: preview.SchemaHash}).Valid() {
		return nil, analysis.ErrProfile
	}
	samples := preview.Samples
	preview.Samples = make([]json.RawMessage, 0, limit)
	for _, raw := range samples[:min(len(samples), limit)] {
		var sample geometrySample
		if json.Unmarshal(raw, &sample) != nil || sample.Simplified == nil {
			continue
		}
		vertices := 0
		sample.GeoJSON = projectGeoJSON(sample.GeoJSON, &vertices, 0)
		if sample.GeoJSON == nil {
			continue
		}
		encoded, err := json.Marshal(sample)
		if err == nil && len(encoded) <= maxSampleBytes {
			preview.Samples = append(preview.Samples, encoded)
		}
	}
	// Three samples of at most 128 vertices and 8 KiB fit the aggregate
	// budgets. Check the serialized envelope as well.
	out, err := json.Marshal(preview)
	if err != nil || len(out) > maxGeometryBytes {
		return nil, analysis.ErrProfile
	}
	return out, nil
}

type previewGeoJSON struct {
	Type        string            `json:"type"`
	Coordinates json.RawMessage   `json:"coordinates,omitempty"`
	Geometries  []json.RawMessage `json:"geometries,omitempty"`
}

// Accept only GeoJSON geometry members and bounded, finite 2D positions.
func projectGeoJSON(raw json.RawMessage, vertices *int, depth int) json.RawMessage {
	var g previewGeoJSON
	if depth >= 16 || json.Unmarshal(raw, &g) != nil {
		return nil
	}
	switch g.Type {
	case "GeometryCollection":
		if len(g.Geometries) == 0 || len(g.Geometries) > maxSampleVertices || g.Coordinates != nil {
			return nil
		}
		for i, child := range g.Geometries {
			g.Geometries[i] = projectGeoJSON(child, vertices, depth+1)
			if g.Geometries[i] == nil {
				return nil
			}
		}
	default:
		nesting, ok := map[string]int{
			"Point": 0, "MultiPoint": 1, "LineString": 1, "MultiLineString": 2,
			"Polygon": 2, "MultiPolygon": 3,
		}[g.Type]
		if !ok || g.Geometries != nil || !countPositions(g.Coordinates, nesting, vertices) {
			return nil
		}
	}
	out, err := json.Marshal(g)
	if err != nil || len(out) > maxSampleBytes {
		return nil
	}
	return out
}

func countPositions(raw json.RawMessage, depth int, vertices *int) bool {
	if depth == 0 {
		var pair []*float64
		if *vertices >= maxSampleVertices || json.Unmarshal(raw, &pair) != nil ||
			len(pair) != 2 || pair[0] == nil || pair[1] == nil {
			return false
		}
		*vertices += 1
		return true
	}
	var elements []json.RawMessage
	if json.Unmarshal(raw, &elements) != nil || len(elements) == 0 || len(elements) > maxSampleVertices {
		return false
	}
	for _, element := range elements {
		if !countPositions(element, depth-1, vertices) {
			return false
		}
	}
	return true
}
