package analysis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestTableMappingUsesVerifiedGroupAndCodelist(t *testing.T) {
	pin := func(id string) PublishedMatch {
		return PublishedMatch{SemanticID: id, SemanticVersion: "1.0", RevisionID: uuid.NewString(), PublicationSetID: uuid.NewString()}
	}
	class, geometry, property, vocab, valueMap := pin("urn:school"), pin("urn:point"), pin("urn:category"), pin("urn:vocabulary"), pin("urn:catalog-map")
	g := &TableGroup{Ref: "urn:group", Kind: "GEOMETRY", Members: []TableGroupMember{
		{Ordinal: 0, Role: "lat", Reader: "DECIMAL_COMMA_V1"}, {Ordinal: 1, Role: "lon", Reader: "DECIMAL_COMMA_V1"}},
		SubjectRef: class.SemanticID, Path: []string{geometry.SemanticID}, Publication: &geometry,
		Transform: TableTransform{ID: "POINT_FROM_LAT_LON_V1", Version: 1}, Evidence: []json.RawMessage{json.RawMessage(`"valid"`)}}
	matched, zero := 12, 0
	list := &TableCodelist{CodelistRef: vocab.SemanticID, ValueMapRef: valueMap.SemanticID, Matched: &matched, Unmatched: &zero, Ambiguous: &zero,
		UnmatchedPolicy: "BLOCK", Property: &property, Vocabulary: &vocab, ValueMap: &valueMap}
	items := []TableReviewItem{
		{Ordinal: 0, Name: "lat", Disposition: TableDisposition{Kind: "GROUP", Group: g, GroupRef: g.Ref, Role: "lat"}},
		{Ordinal: 1, Name: "lon", Disposition: TableDisposition{Kind: "GROUP", Group: g, GroupRef: g.Ref, Role: "lon"}},
		{Ordinal: 2, Name: "categoria", Disposition: TableDisposition{Kind: "CODELIST", Preferred: &TableCandidate{TableAssessment: TableAssessment{Codelist: list}}}},
	}
	proof := []TableVerifiedPublication{{-1, "CLASS", class}, {0, "PROPERTY", geometry}, {1, "PROPERTY", geometry},
		{2, "PROPERTY", property}, {2, "VOCABULARY", vocab}, {2, "VALUE_MAP", valueMap}}
	draft := TableDraft{RowClass: TableRowClass{ClassRef: class.SemanticID}, ProfileRef: &UnitProfileRef{UnitRef: "table:0"}}
	mapping, err := CompileTableMapping(draft, items, proof)
	if err != nil || len(mapping.Compositions) != 1 || mapping.Compositions[0]["constructorId"] != "POINT_FROM_LAT_LON_V1" ||
		len(mapping.Fields) != 3 || mapping.Fields[2]["transform"] != "VALUE_MAP_V1" {
		t.Fatal(mapping, err)
	}
	if _, err = CompileTableMapping(draft, items, proof[:len(proof)-1]); err == nil {
		t.Fatal("unverified value map")
	}
	ambiguous := 1
	list.Ambiguous = &ambiguous
	if _, err = CompileTableMapping(draft, items, proof); err == nil {
		t.Fatal("ambiguous codelist")
	}
}
