package analysis

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestDisabledAnalysisBytes248(t *testing.T) {
	file := os.Getenv("OUF_COMPARE_248")
	if file == "" {
		t.Skip("requires archive comparison")
	}
	t.Setenv("OUF_MCP_CODELIST_V1_ENABLED", "false")
	col := TableWorkItem{Name: "sigla"}
	col.Metadata.Examples = []json.RawMessage{json.RawMessage("\"IT\"")}
	args := tableAssessmentArgs(TableAssessInput{}, BatchStart{}, TableAssessmentBinding{}, col)
	profile := Profile{AssetID: "00000000-0000-4000-8000-000000000021", ProfileID: "618219ff-8a6f-5e44-bb7b-495d40297959", UnitRef: "table:0", Version: 1}
	got, _ := json.Marshal([]any{args, csvCreate(profile, "fixture"), projectArgs(BatchStart{ID: "batch", Profile: profile, Row: &RowProgress{ModelID: "fixture"}})})
	if os.Getenv("OUF_RECORD_248") == "1" {
		if err := os.WriteFile(file+".analysis", got, 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(file + ".analysis")
	if err != nil || !bytes.Equal(got, want) {
		t.Error("ASSESS / OPEN / PROJECT", err)
	}
}
