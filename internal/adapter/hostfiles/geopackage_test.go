package hostfiles

import "testing"

func TestGeoPackageAttachmentMediaType(t *testing.T) {
	for _, tc := range []struct {
		name, mime, want string
	}{
		{"cameras.gpkg", "", GeoPackageMediaType},
		{"cameras.GPKG", "", GeoPackageMediaType},
		{"", GeoPackageMediaType, GeoPackageMediaType},
		{"cameras.gpkg", "text/csv", "text/csv"},
		{"table.csv", "", "text/csv"},
		{"workbook.xlsx", "", XLSXMediaType},
		{"historic", "", "text/csv"},
	} {
		if got := (Input{FileName: tc.name, MimeType: tc.mime}).MediaType(); got != tc.want {
			t.Errorf("%q, %q: MIME %q, atteso %q", tc.name, tc.mime, got, tc.want)
		}
	}
}
