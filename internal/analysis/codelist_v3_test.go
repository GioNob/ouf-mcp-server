package analysis

import (
	"encoding/json"
	"strings"
	"testing"
)

const summary357 = `{"contract":"ouf.codelist.summary.v3","field":"f","status":"VERIFIED_PARTIAL","distinct":{"total":4,"positive":1,"negative":1,"doubt":1,"missing":1},"rows":{"total":10,"positive":4,"negative":3,"doubt":2,"missing":1},"route":"PRIVATE","meaning":"PRIVATE","explanation":"PRIVATE"}`

func TestThreeClasses357(t *testing.T) {
	enable336(t)
	pin := CSVPin{Extensions: []string{"ouf.codelist.v3"}}
	known := map[string]bool{"f": true}
	t.Setenv("OUF_MCP_CODELIST_V3_ENABLED", "false")
	if _, err := parseSummary([]byte(summary357), known); err == nil || pin.reduced() {
		t.Fatal("disabled")
	}
	t.Setenv("OUF_MCP_CODELIST_V3_ENABLED", "true")
	t.Setenv(flag336, "false")
	s, err := parseSummary([]byte(summary357), known)
	if err != nil || !pin.reduced() {
		t.Fatal("v3", err)
	}
	raw, _ := json.Marshal(s)
	var saved CodelistSummary
	if strings.Contains(string(raw), "PRIVATE") || json.Unmarshal(raw, &saved) != nil || saved != s {
		t.Fatal("checkpoint")
	}
	msg := saved.VocabularyMessage()
	for _, want := range []string{"Righe", "Valori distinti", "4 riconosciuti", "3 non presenti", "2 da decidere", "1 mancante", "non bloccano il caricamento", "non sono visibili in chat"} {
		if !strings.Contains(msg, want) {
			t.Error(msg, want)
		}
	}
	for _, bad := range []string{strings.Replace(summary357, "10", "11", 1), strings.Replace(summary357, "doubt", "ambiguous", 1), strings.Replace(summary357, "VERIFIED_PARTIAL", "VERIFIED", 1)} {
		if _, err := parseSummary([]byte(bad), known); err == nil {
			t.Error("invalid aggregate")
		}
	}
}

func TestProfile357(t *testing.T) {
	enable336(t)
	t.Setenv("OUF_MCP_CODELIST_V3_ENABLED", "true")
	for _, version := range []string{"v3", "v2", "v1"} {
		pin := CSVPin{Extensions: []string{"ouf.codelist." + version}}
		if !pin.reduced() || pin.proposalContract() != "ouf.codelist.proposal."+version {
			t.Fatal(version)
		}
		_, blocked, err := decodeSummaries([]json.RawMessage{json.RawMessage(summary357)}, map[string]bool{"f": true}, pin.CodelistV2(), pin.CodelistV3())
		if (err == nil) != (version == "v3") || blocked {
			t.Fatal(version, err)
		}
	}
}
