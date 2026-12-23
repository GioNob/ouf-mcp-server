package manifest

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
)

func TestCodelistProjectSchema(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	t.Setenv(RowModelV2Setting, "true")
	raw, err := os.ReadFile("../../contracts/ouf.codelist.v1/vectors/01-notation-new-code/case.json")
	var v struct{ Proposal any }
	if err != nil || json.Unmarshal(raw, &v) != nil {
		t.Fatal("proposal fixture")
	}
	const id = "00000000-0000-4000-8000-000000000001"
	args := map[string]any{"mode": "BATCH_V1", "commandKey": id, "discoveryKind": "API_SCHEMA", "discoveryVersion": 1, "unitProfileRef": map[string]any{"profileId": id, "profileVersion": 1, "unitRef": "collection:0", "schemaHash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, "codelistProposals": []any{v.Proposal}}
	for _, enabled := range []string{"false", "true"} {
		t.Setenv(CodelistSetting, enabled)
		m, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range m.Capabilities {
			if c.ToolName == "source.analysis.plan" {
				s, e := resolveCodelist(string(c.InputSchema))
				if e != nil {
					t.Fatal(e)
				}
				if e = s.Validate(args); (e == nil) != (enabled == "true") {
					t.Fatal(enabled, e)
				}
			}
		}
	}
}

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
