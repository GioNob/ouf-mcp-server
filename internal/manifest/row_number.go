package manifest

import (
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
)

// CSVRowNumberSetting lets a plan ask OUF to number the rows of a list that
// has no code (D-210).
const CSVRowNumberSetting = "OUF_ANALYSIS_CSV_ROW_NUMBER_ENABLED"

func CSVRowNumberEnabled() bool {
	return RowModelV2Enabled() && strings.EqualFold(os.Getenv(CSVRowNumberSetting), "true")
}

// CSVRowNumberGuidance tells the agent when the numbers are the answer.
const CSVRowNumberGuidance = "Solo se nessuna colonna è un codice assegnato dalla fonte, usa rowNumbers true al posto di key: ouf numera le righe."

// AllowRowNumbers adds the third way to tell the rows apart, next to key and
// groups. It is asked for by name: a key that is missing stays an error.
//
// Only the advertised tool and the check of a plan have it. The snapshot stays
// the same, because the saved practices are bound to its checksum.
func AllowRowNumbers(plan *jsonschema.Schema) {
	yes := any(true)
	plan.Properties["rowNumbers"] = &jsonschema.Schema{Const: &yes, Description: CSVRowNumberGuidance}

	// The two forms of today keep their keys. With the numbers a group has
	// none, and one that names a key is refused later with its reason.
	group := plan.Properties["groups"].Items
	group.Properties["key"].MinItems = nil
	include := func(then *jsonschema.Schema) *jsonschema.Schema {
		action := any("INCLUDE")
		return &jsonschema.Schema{If: &jsonschema.Schema{Properties: map[string]*jsonschema.Schema{"action": {Const: &action}}, Required: []string{"action"}}, Then: then}
	}
	for _, rule := range group.AllOf {
		if rule.Then != nil && len(rule.Then.Required) > 0 {
			rule.Then.Required = []string{"scope", "classIri"}
		}
	}
	keyed := include(&jsonschema.Schema{Required: []string{"key"}, Properties: map[string]*jsonschema.Schema{"key": {MinItems: new(1)}}})
	without := func(name string) *jsonschema.Schema {
		return &jsonschema.Schema{Required: []string{name}}
	}
	plan.OneOf = []*jsonschema.Schema{
		{Required: []string{"key"}, Not: without("rowNumbers")},
		{Required: []string{"groups"}, Not: without("rowNumbers"), Properties: map[string]*jsonschema.Schema{"groups": {Items: keyed}}},
		{Required: []string{"rowNumbers"}, Not: without("key")},
	}
}

var numberedReadings sync.Map

// NumberedReadingSchema checks a plan that asks for the numbers. It ignores the
// switch: a plan admitted while it was on still reaches the owner.
func NumberedReadingSchema(local bool) (*jsonschema.Resolved, error) {
	variant := [3]bool{local, CodelistEnabled(), CodelistV2Enabled()}
	if known, ok := numberedReadings.Load(variant); ok {
		return known.(*jsonschema.Resolved), nil
	}
	doc, err := readingDocument(local)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	var schema jsonschema.Schema
	if err = json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	AllowRowNumbers(&schema)
	resolved, err := schema.Resolve(nil)
	if err != nil {
		return nil, err
	}
	numberedReadings.Store(variant, resolved)
	return resolved, nil
}
