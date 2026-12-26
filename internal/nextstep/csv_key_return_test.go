package nextstep

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVKeyReturnAsksThePerson(t *testing.T) {
	raw, err := os.ReadFile("../orchestration/testdata/onboarding-held-rows.json")
	var answers map[string]json.RawMessage
	if err != nil || json.Unmarshal(raw, &answers) != nil {
		t.Fatal(err)
	}
	const id = "batch"
	reading := &analysis.CSVReading{Grain: "Una riga per oggetto", Key: []string{"sigla"}}
	other := &analysis.CSVReading{Grain: "Una riga per oggetto", Key: []string{"titolo"}}
	const page = " Vedrai quali sono, con il motivo, nella pagina di approvazione."
	for name, c := range map[string]struct {
		code, want string
		offer      analysis.CSVKeyOffer
		plans      []string // the key of each complete plan, "" for an instruction
	}{
		"key-first": {"KEY_UNIQUENESS_OR_MINIMALITY", "Con la chiave «sigla» entra 1 riga su 4. Con «titolo» ne entrerebbero 4. Quale delle due è il codice che la fonte assegna, diverso per ogni riga? Le righe con il codice mancante o ripetuto restano in quarantena." + page, analysis.CSVKeyOffer{Revision: 5, Other: other}, []string{"sigla", "titolo"}},
		"both":      {"KEY_UNIQUENESS_OR_MINIMALITY", "Con la chiave «tipo» non entra nessuna riga su 4. Con «codice» ne entrerebbero 3. Quale delle due è il codice che la fonte assegna, diverso per ogni riga? Le righe con il codice mancante o ripetuto restano in quarantena." + page, analysis.CSVKeyOffer{Revision: 5}, []string{"sigla", ""}},
		"missing-1": {"KEY_INCOMPLETE", "In 1 riga manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, entra anche quella riga; se no, resta in quarantena." + page, analysis.CSVKeyOffer{Revision: 5, Optional: other}, []string{"sigla", "titolo"}},
		"missing-2": {"KEY_INCOMPLETE", "In 2 righe manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, entrano anche quelle righe; se no, restano in quarantena." + page, analysis.CSVKeyOffer{Revision: 5}, []string{"sigla", ""}},
	} {
		var card struct{ KeyReturn *orchestration.KeyReturn }
		if json.Unmarshal(orchestration.RefusalCard(orchestration.RowPropose, 422, c.code, answers[name]), &card) != nil || card.KeyReturn == nil {
			t.Fatal(name)
		}
		r := analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{c.code}, Reading: reading, KeyReturn: card.KeyReturn, KeyOffer: &c.offer}
		e := Engine{Valid: func(string, Object) bool { return true }, CommandKey: func(string, Object, Object, Object) string { return "derived" }}
		station, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		if station != "PROPOSE" || next["action"] != "BLOCKED" || next["reasonCode"] != c.code || next["userMessage"] != c.want || runes(c.want) > 400 {
			t.Error(name, station, next["action"], next["userMessage"])
			continue
		}
		options, _ := next["alternatives"].([]Object)
		if len(options) != len(c.plans) {
			t.Error(name, next)
			continue
		}
		keys := map[any]bool{}
		for n, option := range options {
			args := option["arguments"].(Object)
			keys[args["commandKey"]] = true
			plan, whole := args["csvPlan"].(analysis.CSVReading)
			if option["tool"] != "source.analysis.decide" || args["expectedRevision"] != int64(5) || args["rowAction"] != "PROPOSE" || whole != (c.plans[n] != "") || whole && plan.Key[0] != c.plans[n] || !whole && !strings.Contains(option["userMessage"].(string), "csvPlan") {
				t.Error(name, n, option)
			}
			if runes(option["userMessage"].(string)) > 400 {
				t.Error(name, "long option")
			}
		}
		if len(keys) != len(options) || options[0]["arguments"].(Object)["commandKey"] != r.KeyAnswer(id, 5) {
			t.Error(name, "command keys", keys)
		}
		// Without the plans the question is still told, never a silent retry.
		r.KeyOffer = nil
		if _, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour)); next["userMessage"] != c.want || next["action"] == "CALL_TOOL" || next["action"] == "POLL" {
			t.Error(name, next)
		}
	}
	long := strings.Repeat("colonna molto lunga ", 20)
	r := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"}, Reading: reading, KeyReturn: &orchestration.KeyReturn{Missing: 7, Keys: []orchestration.KeyCount{{Key: long, Entered: 1, Rows: 9, Better: long + "b", BetterRows: 8}, {Key: "x"}}}}
	if _, next := (Engine{}).CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour)); runes(next["userMessage"].(string)) > 400 || !strings.Contains(next["userMessage"].(string), "su 9") {
		t.Error(next["userMessage"])
	}
}
