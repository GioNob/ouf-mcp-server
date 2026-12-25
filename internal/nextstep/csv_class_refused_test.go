package nextstep

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// Another name helps only when the service did not find the first one. After a
// conflict the person must not be asked to look for a better word.
func TestCSVClassSearchRefused(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	e := csvTestEngine(t)
	for refusal, want := range map[string]string{
		`{"status":409,"code":"OWNER_REQUEST_FAILED"}`:         "Il nome non c’entra e il file resta caricato",
		`{"status":404,"code":"SEMANTIC_REFERENCE_NOT_FOUND"}`: "Ripeti la ricerca con il nome dell’oggetto",
		`null`: "Ripeti la ricerca con il nome dell’oggetto",
	} {
		d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 3, Phase: "CLASS_CHOICE", Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}}}
		if err := json.Unmarshal([]byte(`{"reason":"`+analysis.CSVCandidateRefused+`","refusal":`+refusal+`}`), &d.RowClass); err != nil {
			t.Fatal(err)
		}
		msg, _ := e.CSVDecision(d)["userMessage"].(string)
		if !strings.Contains(msg, want) || strings.Contains(msg, "non c’entra") != strings.Contains(msg, "segnala il codice OWNER_REQUEST_FAILED") {
			t.Errorf("%s: %s", refusal, msg)
		}
	}
}
