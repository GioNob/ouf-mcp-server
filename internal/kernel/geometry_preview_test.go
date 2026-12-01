package kernel

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGeoPackageGeometryProjection(t *testing.T) {
	point := `{"geoJson":{"type":"Point","coordinates":[2.1,3.2],"ownerExtra":"omitted"},"simplified":false,"fid":7,"attributes":{"label":"omitted"}}`
	coords := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat("[1,2],", n), ",") + "]" }
	line := func(coords string) string {
		return `{"geoJson":{"type":"LineString","coordinates":` + coords + `},"simplified":true}`
	}
	padded := "0." + strings.Repeat("1", 4096)
	overBytes := `{"geoJson":{"type":"Point","coordinates":[` + padded + "," + padded + `]},"simplified":false}`
	for _, tc := range []struct {
		name, rows, limit string
		want              int
	}{
		{"authorized", point, "", 1},
		{"unauthorized", "", "", 0},
		{"default limit", point + "," + point, "", 1},
		{"requested limit", point + "," + point + "," + point, `,"limit":2`, 2},
		{"combined vertex limit", strings.Join([]string{line(coords(128)), line(coords(128)), line(coords(128))}, ","), `,"limit":3`, 3},
		{"over vertex budget", line(coords(129)), "", 0},
		{"over byte budget", overBytes, "", 0},
		{"three dimensional", strings.Replace(point, "[2.1,3.2]", "[2.1,3.2,4.3]", 1), "", 0},
		{"feature instead of geometry", strings.Replace(point, "Point", "Feature", 1), "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := `{"view":"GEOMETRY","profileId":"` + unitProfile + `","unitRef":"layer:0"` + tc.limit + "}"
			raw := geometryEnvelope("[" + tc.rows + "]")
			out, err := projectUnitPreview([]byte(query), []byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			var preview geometryPreview
			if err := json.Unmarshal(out, &preview); err != nil || preview.Samples == nil || len(preview.Samples) != tc.want ||
				preview.ProfileVersion != 2 || preview.SchemaHash != structuralHash || preview.SourceCRS != "EPSG:4326" {
				t.Fatalf("risposta inattesa %s, %v", out, err)
			}
			for _, forbidden := range []string{"omitted", "fid", "attributes", "cursor", "excludedCount"} {
				if strings.Contains(string(out), forbidden) {
					t.Fatalf("campo non consentito %s", forbidden)
				}
			}
			if tc.name == "authorized" && !strings.Contains(string(out), `"coordinates":[2.1,3.2]`) {
				t.Fatal("coordinate del punto alterate")
			}
		})
	}
}

func geometryEnvelope(samples string) string {
	return `{"schema":"ouf.source-unit-geometry.v1","view":"GEOMETRY","profileId":"` + unitProfile +
		`","profileVersion":2,"unitRef":"layer:0","schemaHash":"` + structuralHash +
		`","sourceCrs":"EPSG:4326","samples":` + samples + `,"cursor":"omitted","excludedCount":42}`
}

func TestGeoPackageGeometryEvidenceMustMatch(t *testing.T) {
	body := geometryEnvelope("[]")
	for _, tc := range []struct{ name, from, to string }{
		{"profilo diverso", unitProfile, unitAsset},
		{"layer diverso", "layer:0", "layer:1"},
		{"versione assente", `"profileVersion":2,`, ""},
		{"hash errato", structuralHash, "invalid"},
		{"CRS errato", "EPSG:4326", "EPSG:0"},
		{"schema errato", "ouf.source-unit-geometry.v1", "ouf.source-unit-profile.v1"},
		{"campioni nulli", `"samples":[]`, `"samples":null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := projectGeometryPreview([]byte(strings.Replace(body, tc.from, tc.to, 1)), unitProfile, "layer:0", 1); err == nil {
				t.Fatal("evidenza incompatibile accettata")
			}
		})
	}
}

func TestGeoPackageExtentProjection(t *testing.T) {
	for _, tc := range []struct {
		name, part string
		want       bool
	}{
		{"autorizzato", `,"extent":{"minX":1,"minY":2,"maxX":3,"maxY":4,"ownerExtra":"omitted"}`, true},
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
