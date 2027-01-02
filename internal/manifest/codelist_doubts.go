package manifest

import (
	_ "embed"
	"encoding/json"
	"os"
	"strings"
)

const CodelistDoubtsSetting = "OUF_MCP_CODELIST_DOUBTS_ENABLED"
const CodelistDoubtsTool = "source.values.doubts.read"

//go:embed codelist_doubts.json
var codelistDoubts []byte

func CodelistDoubtsEnabled() bool {
	return strings.EqualFold(os.Getenv(CodelistDoubtsSetting), "true")
}

// The published baseline and its checksum stay identical while the switch is off.
func enableCodelistDoubts(s *Snapshot) error {
	var c Capability
	if err := json.Unmarshal(codelistDoubts, &c); err != nil {
		return err
	}
	s.Capabilities = append(s.Capabilities, c)
	s.NextPolicies[c.NextPolicy] = Policy{Read: c.ToolName, Rules: []Rule{{Action: "BLOCKED", Reason: "OWNER_RESULT_INVALID",
		Actor: "OPERATOR", Message: "Verifica la risposta sui valori dubbi."}}}
	return nil
}
