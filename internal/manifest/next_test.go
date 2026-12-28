package manifest

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
)

func TestInputConstraintMatchesPublishedOneOfBranches(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		"source.analysis.plan":              {"(assetId, commandKey, mode=BATCH_V1, profileId, schemaHash)", "(assetId, commandKey, mode=BATCH_V1, profileId, schemaHash, unitProfileRef)", "(assetId, expectedRevision, profileId, work)", "(expectedRevision, unitProfileRef, work)", "(commandKey, replanOf)", "(column, commandKey, intent, replanOf, requestId)", "(commandKey, mode=BATCH_V1, unitProfileRef)", "(assetId, commandKey, mode=BATCH_V1, profileId, schemaHash, tableDiscoveryVersion=1, unitProfileRef)", "(assetId, commandKey, mode=BATCH_V1, tableDiscoveryVersion=1, unitProfileRef)"},
		"source.analysis.read":              {"(analysisId)", "(analysisId, view=STATUS)", "(analysisId, view=SUMMARY)", "(analysisId, cursor, view=SUMMARY)", "(analysisId, cursor)", "(analysisId, view=BATCH)", "(analysisId, cursor, view=BATCH)", "(analysisId, batchId, cursor, ordinal, view=CANDIDATES)", "(analysisId, view=TABLE_DRAFT)", "(analysisId, view=TABLE_DETAIL)"},
		"source.analysis.decide":            {"(analysisId, batchId, commandKey, decisions, expectedRevision)", "(analysisId, batchId, commandKey, expectedRevision, rowClassChoice)"},
		"ouf.operations.incidents":          {"()", "(snapshot=true)", "(cursor)", "(coverage=true, snapshot=true)", "(coverage=true, cursor)", "(resumeFrom)"},
		"authorization.permissions.read":    {"(view=ROLES)", "(view=CAPABILITIES)", "(subjectId)", "(externalRoleRef)"},
		"authorization.permissions.propose": {"(grantId, operation, reason)", "(operation=REPLACE_ROLES, reason, roleCatalogue)"},
		"semantic.propose": {
			"(artifactType, authorityRef, commandKey, definition, labels, localName, namespace, ownerRef, semanticId, semanticVersion)",
			"(artifactType=ONTOLOGY, authorityRef, commandKey, labels, localName, mediaType=text/turtle, namespace, ownerRef, rdfTurtle, semanticId, semanticVersion)",
		},
		"semantic.discovery.adopt":  {"(candidateId, commandKey, requestId)", "(analysisId, assessRef, commandKey)"},
		"semantic.discovery.assess": {"(analysisId, candidate, expectedRevision, target)", "(analysisId, expectedRevision, target)"},
		"semantic.approval.request": {
			"(commandKey, expectedRowVersion, revisionId, validationRunId)",
			"(analysisId, commandKey, expectedRowVersion, projection=BATCH_V1, revisionId, validationRunId)",
			"(analysisId, batchAction=ADD, commandKey, item, projection=BATCH_V1, reviewContextRef)",
			"(analysisId, batchAction=REMOVE, commandKey, item, projection=BATCH_V1, reviewContextRef)",
			"(analysisId, batchAction=SUBMIT, commandKey, projection=BATCH_V1, reviewBatchId, reviewContextRef)",
			"(analysisId, batchAction=RESUBMIT, commandKey, projection=BATCH_V1, reviewBatchId, reviewContextRef)",
			"(batchAction=ADD, commandKey, item, reviewContextRef)",
			"(batchAction=REMOVE, commandKey, item, reviewContextRef)",
			"(batchAction=SUBMIT, commandKey, reviewBatchId, reviewContextRef)",
			"(batchAction=RESUBMIT, commandKey, reviewBatchId, reviewContextRef)",
		},
		"semantic.proposal.read":          {"(commandKey)", "(analysisId, commandKey, projection=BATCH_V1)", "(analysisId, projection=BATCH_V1, reviewContextRef)", "(analysisId, projection=BATCH_V1, reviewBatchId)", "(reviewContextRef)", "(reviewBatchId)"},
		"source.file.preview":             {"(assetId, mode=BATCH_V1, profileId)", "(assetId, profileId)", "(assetId, jobId)", "(view=ASSETS)", "(assetId, profileId, view=COLUMNS)", "(assetId, distinctValuesCursor, profileId, view=COLUMNS)", "(profileId, view=UNITS)", "(profileId, unitRef, view=UNIT)", "(distinctValuesCursor, profileId, unitRef, view=UNIT)", "(profileId, unitRef, view=GEOMETRY)"},
		"source.onboarding.read":          {"(onboardingVersionId, sourceId)", "(sourceId, view=LATEST)"},
		"source.onboarding.revision.read": {"(onboardingVersionId, sourceId)", "(commandKey, parentVersionId, sourceId)"},
	}
	for _, c := range s.ToolEligible() {
		var shape struct{ OneOf []json.RawMessage }
		if err := json.Unmarshal(c.InputSchema, &shape); err != nil {
			t.Fatal(err)
		}
		desc := c.Description()
		if !strings.HasSuffix(desc, FollowNext) {
			t.Fatalf("%s missing next instruction", c.ToolName)
		}
		if len(shape.OneOf) == 0 {
			if strings.Contains(desc, "Input constraint:") {
				t.Fatal(c.ToolName, "unexpected union description")
			}
			continue
		}
		forms := InputForms(c.InputSchema)
		published := forms
		if c.ToolName == "source.file.preview" {
			published = []string{"(assetId, mode=BATCH_V1, profileId)", "(assetId, profileId)", "(assetId, jobId)", "(view=ASSETS)", "(assetId, profileId, view=COLUMNS)", "(profileId, view=UNITS)", "(profileId, unitRef, view=UNIT)"}
			if strings.Contains(desc, "GEOMETRY") || strings.Contains(desc, "distinctValues") {
				t.Fatal("retired preview in tool description")
			}
		}
		if !reflect.DeepEqual(forms, want[c.ToolName]) || !strings.Contains(desc, "Input constraint: "+strings.Join(published, " or ")+".") {
			t.Errorf("%s: %v", c.ToolName, forms)
		}
		delete(want, c.ToolName)
	}
	if len(want) != 0 {
		t.Fatal("missing published unions", want)
	}
}

func TestWaitSchemaAndRuleChecksum(t *testing.T) {
	raw, err := os.ReadFile("../../contracts/ouf-next-step-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		Wait struct{ InputSchema any } `json:"x-ouf-wait-tool"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatal(err)
	}
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range s.ToolEligible() {
		if c.ToolName == "ouf.wait" {
			var input any
			if json.Unmarshal(c.InputSchema, &input) != nil || !reflect.DeepEqual(input, contract.Wait.InputSchema) || c.Owner != "mcp" || c.OperationClass != "READ" {
				t.Fatal("wait descriptor differs from contract")
			}
		}
	}
	digest, _ := s.Checksum()
	s.NextPolicies["udp"].Rules[0].Reason = "CHANGED_FOR_TEST"
	modified, _ := s.Checksum()
	if digest == modified {
		t.Fatal("next policies missing from manifest checksum")
	}
}

func TestAnalysisPlanInputFormsAreExclusive(t *testing.T) {
	m, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range m.ToolEligible() {
		if cap.ToolName != "source.analysis.plan" {
			continue
		}
		var schema jsonschema.Schema
		if err := json.Unmarshal(cap.InputSchema, &schema); err != nil {
			t.Fatal(err)
		}
		input, err := schema.Resolve(nil)
		if err != nil {
			t.Fatal(err)
		}
		id := strings.Repeat("b", 64)
		key := "00000000-0000-4000-8000-000000000001"
		hash := "sha256:" + id
		work := []any{map[string]any{"tool": "semantic.search", "columns": []any{0}, "arguments": map[string]any{"q": "name"}}}
		unit := map[string]any{"profileId": key, "profileVersion": 2, "unitRef": "sheet:1", "schemaHash": hash}
		csvUnit := map[string]any{"profileId": key, "profileVersion": 2, "unitRef": "table:0", "schemaHash": hash}
		apiUnit := map[string]any{"profileId": key, "profileVersion": 2, "unitRef": "collection:0", "schemaHash": hash}
		for _, tc := range []struct {
			args map[string]any
			want bool
		}{
			{map[string]any{"assetId": key, "profileId": key, "expectedRevision": 0, "work": work}, true},
			{map[string]any{"unitProfileRef": unit, "expectedRevision": 0, "work": work}, true},
			{map[string]any{"unitProfileRef": unit, "assetId": key, "profileId": key, "expectedRevision": 0, "work": work}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "unitProfileRef": unit}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "unitProfileRef": csvUnit}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": csvUnit}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": unit}, true},
			{map[string]any{"mode": "BATCH_V1", "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": csvUnit}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": csvUnit}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "schemaHash": id, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": csvUnit}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": csvUnit}, true},
			{map[string]any{"mode": "BATCH_V1", "commandKey": key, "unitProfileRef": apiUnit}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "commandKey": key, "tableDiscoveryVersion": 1, "unitProfileRef": apiUnit}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "unitProfileRef": csvUnit,
				"descriptions": map[string]any{"0": "Codice univoco della scuola"}, "rowClass": "urn:fixture:school"}, true},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "unitProfileRef": csvUnit,
				"descriptions": map[string]any{"0": strings.Repeat("a", 501)}}, false},
			{map[string]any{"mode": "BATCH_V1", "assetId": key, "profileId": key, "schemaHash": id, "commandKey": key, "unitProfileRef": unit, "work": work}, false},
			{map[string]any{"unitProfileRef": unit, "expectedRevision": 0, "work": work, "replanOf": id, "commandKey": key}, false},
			{map[string]any{"replanOf": id, "commandKey": key}, true},
			{map[string]any{"replanOf": id, "commandKey": key, "column": 0, "requestId": key, "intent": strings.Repeat("è", 2000)}, true},
			{map[string]any{"replanOf": id, "commandKey": key, "column": 0, "requestId": key, "intent": strings.Repeat("è", 2001)}, false},
			{map[string]any{"replanOf": id}, false},
			{map[string]any{"replanOf": id, "commandKey": "invalid"}, false},
			{map[string]any{"replanOf": id, "commandKey": key, "assetId": key}, false},
			{map[string]any{"replanOf": id, "commandKey": key, "expectedRevision": 0}, false},
		} {
			if got := input.Validate(tc.args) == nil; got != tc.want {
				t.Fatal(tc.args, got)
			}
		}
		return
	}
	t.Fatal("missing plan tool")
}
