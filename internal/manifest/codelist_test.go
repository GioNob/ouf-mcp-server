package manifest

import (
	"os"
	"slices"
	"testing"
)

func TestCodelistManifest(t *testing.T) {
	for k, s := range map[string]string{"proposal": proposalSchema, "summary": summarySchema} {
		raw, err := os.ReadFile("../../contracts/ouf.codelist.v1/ouf.codelist." + k + ".v1.schema.json")
		if err != nil || string(raw) != s {
			t.Fatal(k, err)
		}
	}
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	for _, local := range []string{"false", "true"} {
		t.Setenv(CSVLocalKeySetting, local)
		t.Setenv(CodelistSetting, "")
		base, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		prior, _ := base.Checksum()
		t.Setenv(CodelistSetting, "true")
		extended, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		sum, _ := extended.Checksum()
		if sum == prior || !slices.Contains(AnalysisManifests(sum), prior) || AnalysisCSVWriteManifest(sum) != AnalysisCSVWriteManifest(prior) {
			t.Fatal(sum)
		}
	}
}
