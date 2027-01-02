package orchestration

import (
	"encoding/json"
	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"os"
	"strings"
	"testing"
)

func TestChatbotReceipts(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistV3Setting, "true")
	fixture := func(name string) []byte {
		raw, e := os.ReadFile("../testdata/chatbot/" + name + ".json")
		if e != nil {
			t.Fatal(e)
		}
		return raw
	}
	raw := fixture("csv-vocabulary-abstain")
	args := []byte(`{"basis":{"plan":{"leaves":[{"field":"f1","codelist":{"contract":"ouf.codelist.proposal.v3"}}]}}}`)
	clean := aggregateReceipt([]byte(strings.Replace(string(raw), "Controlla la richiesta in ouf.", "SENTINEL", 1)), args)
	s, ok := codelistv2.PublicAbstention(clean)
	if !ok || s.Reason != "INCOMPATIBLE" || strings.Contains(string(clean), "SENTINEL") || aggregateReceipt(raw, []byte("{}")) != nil {
		t.Error("abstention")
	}
	for _, name := range []string{"csv-quarantine-total", "csv-key-alternative", "csv-quarantine-partial", "csv-row-verified", "csv-visible-anomalies", "csv-row-blocked"} {
		t.Run(name, func(t *testing.T) {
			var obj map[string]any
			json.Unmarshal(fixture(name), &obj)
			for _, key := range []string{"rowOutcome", "loadOutcome", "failedRules"} {
				if obj[key] == nil {
					continue
				}
				valid := func() bool {
					raw, _ := json.Marshal(obj[key])
					switch key {
					case "rowOutcome":
						return PublicRows(raw, 3) != nil
					case "loadOutcome":
						return PublicLoad(raw, 3) != nil
					default:
						return PublicRules(raw, 3) != nil
					}
				}
				if !valid() {
					t.Fatal("public")
				}
				var target map[string]any
				if key == "failedRules" {
					target = obj[key].([]any)[0].(map[string]any)
				} else {
					target = obj[key].(map[string]any)
					if q, ok := target["questions"].([]any); ok && len(q) > 0 {
						target = q[0].(map[string]any)
					}
				}
				target["extra"] = "SENTINEL"
				if valid() {
					t.Fatal("unlisted")
				}
				delete(target, "extra")
				if key == "rowOutcome" {
					delete(obj[key].(map[string]any), "hasExcluded")
					if valid() {
						t.Fatal("missing flag")
					}
				}
			}
		})
	}
}

func TestHeldRelationsAreANumberOnly(t *testing.T) {
	const rows = `{"status":"NONE","hasExcluded":false,"hasIdenticalCopies":false,"hasMoreQuestions":false,"reasons":[],"keyOrdinals":[0],"questions":[]`
	for value, want := range map[string]string{"0": "", "1": "1 collegamento resta fuori", "3": "3 collegamenti restano fuori"} {
		raw := CSVOutcomeFields("rowOutcome", json.RawMessage(rows+`,"heldRelations":`+value+`,"unlisted":"SENTINEL"}`))
		d := PublicRows(raw, 3)
		if d == nil || d.HeldRelations == nil || !strings.HasPrefix(d.LinksNotice(), want) || want == "" && d.LinksNotice() != "" {
			t.Error(value, d)
		}
	}
	for _, value := range []string{"-1", "1.5", `"A"`, `["A"]`, "null"} {
		if PublicRows([]byte(rows+`,"heldRelations":`+value+`}`), 3) != nil {
			t.Error(value)
		}
	}
}
