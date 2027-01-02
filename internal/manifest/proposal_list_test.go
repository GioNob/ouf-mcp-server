package manifest

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

// Voce 110: a new chat lists the term proposals of a practice from the
// analysis alone. Voce 115: after an approval the person publishes in the THS.
// Only the opt-in CSV snapshot changes; it keeps its saved practices.
func TestPracticeProposalListManifest(t *testing.T) {
	t.Setenv(RowModelSetting, "true")
	id := strings.Repeat("a", 64)
	for _, v2 := range []string{"false", "true"} {
		t.Setenv(RowModelV2Setting, v2)
		for _, local := range []string{"false", "true"} {
			t.Setenv(CSVLocalKeySetting, local)
			s, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			var read Capability
			for _, c := range s.Capabilities {
				if c.ToolName == "semantic.proposal.read" {
					read = c
				}
			}
			var schema jsonschema.Schema
			if err := json.Unmarshal(read.InputSchema, &schema); err != nil {
				t.Fatal(err)
			}
			resolved, err := schema.Resolve(nil)
			if err != nil {
				t.Fatal(err)
			}
			listed := resolved.Validate(map[string]any{"analysisId": id}) == nil
			if listed != (v2 == "true") {
				t.Fatal("the practice list form belongs only to the CSV snapshot", v2, local)
			}
			for _, old := range []map[string]any{{"commandKey": "k"}, {"reviewContextRef": id}, {"reviewBatchId": "11111111-1111-4111-8111-111111111111"}} {
				if resolved.Validate(old) != nil {
					t.Fatal("an existing form was lost", old)
				}
			}
			if resolved.Validate(map[string]any{"analysisId": id, "includeState": true}) == nil {
				t.Fatal("the list form accepts only analysisId")
			}
			approved := ""
			for _, r := range s.NextPolicies["semanticDecision"].Rules {
				if r.When["state"] == "APPROVED" {
					approved = r.Action + "/" + r.Reason
				}
			}
			if v2 == "true" && approved != "WAIT_FOR_HUMAN/SEMANTIC_PUBLICATION_REQUIRED" || v2 == "false" && approved != "POLL/SEMANTIC_PUBLICATION_PENDING" {
				t.Fatal("approved proposal continuation", v2, approved)
			}
			if v2 == "true" {
				sum, err := s.Checksum()
				if err != nil {
					t.Fatal(err)
				}
				prior := "381dcf2d61cd4bc41e8cbf92478b6784731d56fe128636a9197e199d791eb8c7"
				if local == "true" {
					prior = "abe588ff1607cfda8fdb5d81963466a7959aa119037fdfd94f788afe2d40c568"
				}
				if sum == prior || !slices.Contains(AnalysisManifests(sum), prior) {
					t.Fatal("saved practices of the previous snapshot must stay readable", sum)
				}
			}
		}
	}
}
