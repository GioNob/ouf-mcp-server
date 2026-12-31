package nextstep

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestE6InverseSelection(t *testing.T) {
	raw, err := os.ReadFile("testdata/e-definition.json")
	var def Object
	if err != nil || json.Unmarshal(raw, &def) != nil {
		t.Fatal("fixture")
	}
	in := Object{"semanticId": def["iri"], "revisionId": def["revisionId"], "publicationSetId": "00000000-0000-4000-8000-000000000035"}
	out := Object{"artifact_type": "RELATIONSHIP", "status": "ACTIVE", "semantic_id": def["iri"], "revision_id": def["revisionId"], "publication_set_id": in["publicationSetId"], "definition": def}
	run := func() Object {
		return (Engine{}).Evaluate(manifest.Capability{ToolName: "semantic.get"}, manifest.Policy{}, in, out, false)
	}
	t.Setenv(manifest.ReferencesSetting, "false")
	noReferences := func() {
		options, _ := run()["alternatives"].([]Object)
		for _, opt := range options {
			if opt["tool"] == "urban.object.related_search" {
				t.Fatal("unverified inverse")
			}
		}
	}
	noReferences()
	t.Setenv(manifest.ReferencesSetting, "true")
	options, _ := run()["alternatives"].([]Object)
	if len(options) != 2 {
		t.Fatal("inverse missing")
	}
	for n, dir := range []string{"OUTBOUND", "INBOUND"} {
		args := options[n]["arguments"].(Object)
		if args["relationIri"] != def["iri"] || args["direction"] != dir {
			t.Fatal("not canonical")
		}
	}
	out["revision_id"] = in["publicationSetId"]
	noReferences()
}
func TestE6THS(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "00000000-0000-4000-8000-000000000002"
	next := Object{"action": "DONE"}
	ReferenceReview(next, id)
	if !strings.Contains(next["userMessage"].(string), "https://review.invalid/trusted-human/onboarding/references/?practice="+id) {
		t.Fatal("review")
	}
	for _, invalid := range []string{"", "00000000-0000-0000-0000-000000000000", id + "&other=x"} {
		next = Object{"action": "DONE"}
		ReferenceReview(next, invalid)
		if next["userMessage"] != nil {
			t.Fatal("unbound invitation")
		}
	}
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid/PRIVATE")
	next = Object{"action": "DONE"}
	ReferenceReview(next, id)
	if next["userMessage"] != nil {
		t.Fatal("invalid origin")
	}
}

func TestReferenceLongSummary(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "00000000-0000-4000-8000-000000000002"
	data := "https://review.invalid/trusted-human/published-data/?practice=" + id
	n := Object{"action": "DONE", "reasonCode": "READ_VERIFIED", "userMessage": strings.Repeat("x", 280) + " " + data}
	ReferenceReview(n, id)
	Guide(n)
	msg, _ := n["userMessage"].(string)
	if runes(msg) > messageMax || !strings.Contains(msg, data) || !strings.Contains(msg, "/trusted-human/onboarding/references/?practice="+id) || strings.Contains(msg, doneTurn) {
		t.Fatal("lost published or review page")
	}
}

func TestReferenceGovernedArtifact(t *testing.T) {
	t.Setenv(manifest.ReferencesSetting, "true")
	read := func(name string) Object {
		raw, err := os.ReadFile("../analysis/testdata/reference-discovery/" + name + ".json")
		var doc Object
		if err != nil || json.Unmarshal(raw, &doc) != nil {
			t.Fatal("fixture")
		}
		return doc
	}
	create, def := read("create"), read("definition")
	in := Object{"semanticId": create["semanticId"], "revisionId": def["revisionId"], "publicationSetId": "00000000-0000-4000-8000-000000000035"}
	out := Object{"artifact_type": create["artifactType"], "status": "ACTIVE", "semantic_id": in["semanticId"], "revision_id": def["revisionId"], "publication_set_id": in["publicationSetId"], "definition": def}
	opts, _ := referenceDirections(in, out)["alternatives"].([]Object)
	if len(opts) != 2 || def["iri"] == in["semanticId"] {
		t.Fatal("missing governed relation")
	}
	for i, dir := range []string{"OUTBOUND", "INBOUND"} {
		args := opts[i]["arguments"].(Object)
		if len(args) != 2 || args["relationIri"] != def["iri"] || args["direction"] != dir {
			t.Fatal("incorrect selector")
		}
	}
	for _, bad := range []any{nil, "", "bad id", []any{"x"}} {
		in["semanticId"], out["semantic_id"] = bad, bad
		if referenceDirections(in, out) != nil {
			t.Fatal("invalid identifier")
		}
	}
	in["semanticId"] = create["semanticId"]
	out["semantic_id"] = def["iri"]
	if referenceDirections(in, out) != nil {
		t.Fatal("different artifact")
	}
}
func TestD2Next(t *testing.T) {
	t.Setenv(manifest.LiveCatalogsSetting, "true")
	e := Engine{Valid: func(string, Object) bool { return true }}
	id := "00000000-0000-4000-8000-000000000032"
	n := e.discoveryContinuation(Object{}, Object{"continuationRequestId": id, "state": "SUCCEEDED"})
	if n["tool"] != "semantic.discovery.status" || n["arguments"].(Object)["requestId"] != id {
		t.Fatal("continuation")
	}
	candidate := "00000000-0000-4000-8000-000000000036"
	e.CommandKey = func(string, Object, Object, Object) string { return "00000000-0000-4000-8000-000000000038" }
	input := Object{"requestId": id}
	page := Object{"requestId": id, "state": "SUCCEEDED", "candidates": []any{Object{"candidateId": candidate, "providerId": "catalog-a", "providerTrust": "HIGH"}}}
	if e.discoveryChoice(input, page) != nil {
		t.Fatal("no owner authorization")
	}
	page["adoptableCandidateIds"] = []any{candidate}
	n = e.discoveryChoice(input, page)
	opts, _ := n["alternatives"].([]Object)
	if n["action"] == "CALL_TOOL" || len(opts) != 1 || opts[0]["tool"] != "semantic.discovery.adopt" {
		t.Fatal("missing explicit choice")
	}
	page["state"] = "RUNNING"
	if e.discoveryChoice(input, page) != nil {
		t.Fatal("early choice")
	}
}
