package manifest

import (
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/google/jsonschema-go/jsonschema"
)

const CodelistSetting = "OUF_MCP_CODELIST_V1_ENABLED"

func CodelistEnabled() bool {
	return RowModelV2Enabled() && strings.EqualFold(os.Getenv(CodelistSetting), "true")
}

// Keep the frozen directory identical to the owner export. The vector test
// checks both embedded documents against the SHA-256 manifest.
func readingDocument(local bool) (map[string]any, error) {
	doc, err := contracts.CSVReadingDocument(local)
	if err != nil || !CodelistEnabled() {
		return doc, err
	}
	type object = map[string]any
	var proposal object
	if err = json.Unmarshal([]byte(proposalSchema), &proposal); err != nil {
		return nil, err
	}
	delete(proposal, "$id")
	delete(proposal, "$schema")
	props := doc["properties"].(object)
	field := props["fields"].(object)["additionalProperties"].(object)
	if local {
		field = field["oneOf"].([]object)[0]
	}
	fields := field["properties"].(object)
	fields["codelist"] = object{"oneOf": []any{fields["codelist"], proposal}}
	return doc, nil
}

func resolveReading(local bool) (*jsonschema.Resolved, error) {
	doc, err := readingDocument(local)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return resolveCodelist(string(raw))
}
func resolveCodelist(raw string) (*jsonschema.Resolved, error) {
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
}

var codelistReading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(false) })
var localCodelistReading = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveReading(true) })
var CodelistSummarySchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveCodelist(summarySchema) })
var CodelistProposalSchema = sync.OnceValues(func() (*jsonschema.Resolved, error) { return resolveCodelist(proposalSchema) })

func ReadingSchema(local bool) (*jsonschema.Resolved, error) {
	if CodelistEnabled() {
		if local {
			return localCodelistReading()
		}
		return codelistReading()
	}
	if local {
		return contracts.LocalReadingSchema()
	}
	return contracts.CSVReadingSchema()
}
