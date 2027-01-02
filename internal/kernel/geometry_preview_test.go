package kernel

import (
	"strings"
	"testing"
)

func TestGeoPackageGeometryProjection(t *testing.T) {
	out, err := projectUnitPreview([]byte(`{"view":"GEOMETRY","profileId":"`+unitProfile+`","unitRef":"layer:0"}`), []byte(geometryEnvelope(`[{"geoJson":{"type":"Point","coordinates":[2.1,3.2]},"simplified":false}]`)))
	if err == nil || len(out) != 0 {
		t.Fatal("geometry returned to chat")
	}
}

func geometryEnvelope(samples string) string {
	return `{"schema":"ouf.source-unit-geometry.v1","view":"GEOMETRY","profileId":"` + unitProfile +
		`","profileVersion":2,"unitRef":"layer:0","schemaHash":"` + structuralHash +
		`","sourceCrs":"EPSG:4326","samples":` + samples + `,"cursor":"omitted","excludedCount":42}`
}

func TestGeoPackageExtentProjection(t *testing.T) {
	for _, tc := range []struct {
		name, part string
		want       bool
	}{
		{"autorizzato", `,"extent":{"minX":1,"minY":2,"maxX":3,"maxY":4,"ownerExtra":"omitted"}`, false},
		{"senza grant", "", false},
		{"incompleto", `,"extent":{"minX":1,"minY":2,"maxX":3}`, false},
		{"non numerico", `,"extent":{"minX":1,"minY":2,"maxX":3,"maxY":"non finito"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := `{"view":"UNIT","profileId":"` + unitProfile + `","unitRef":"layer:0"}`
			body := `{"schema":"ouf.source-unit-profile.v1","view":"UNIT","profileId":"` + unitProfile +
				`","profileVersion":2,"status":"READY","unitRef":"layer:0","unitKind":"LAYER","sourceKind":"FILE","origin":{"assetId":"` + unitAsset +
				`"},"offset":0,"columnCount":1,"columns":[{"name":"geom","nativeType":"POINT"}],"hasMore":false,` +
				`"geometry":{"column":"geom","sourceCrs":"EPSG:4326","geoJson":"omitted"` + tc.part + "}}"
			out, err := projectUnitPreview([]byte(query), []byte(body))
			if err != nil || strings.Contains(string(out), `"extent"`) != tc.want ||
				!strings.Contains(string(out), "EPSG:4326") || strings.Contains(string(out), "omitted") {
				t.Fatalf("metadati inattesi %s, %v", out, err)
			}
		})
	}
}
