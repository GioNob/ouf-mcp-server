package manifest

import (
	"slices"
	"testing"
)

// Flag changes affect new practices only. Persisted v1 analysis and CSV
// storage fences remain readable under the matching feature combination.
func TestCodelistV2Compatibility336(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	t.Setenv(CodelistSetting, "true")
	for _, terms := range []string{"true", "false"} {
		t.Setenv(CSVMissingTermsSetting, terms)
		for _, local := range []string{"true", "false"} {
			t.Setenv(CSVLocalKeySetting, local)
			sum := func(enabled string) string {
				t.Setenv(CodelistV2Setting, enabled)
				m, e := Load()
				if e != nil {
					t.Fatal(e)
				}
				h, e := m.Checksum()
				if e != nil {
					t.Fatal(e)
				}
				return h
			}
			old := sum("")
			current := sum("true")
			if old == current || sum("false") != old || !slices.Contains(AnalysisManifests(current), old) || AnalysisCSVWriteManifest(old) != AnalysisCSVWriteManifest(current) {
				t.Fatal("incompatible reading or write fence", local, terms)
			}
		}
	}
}
