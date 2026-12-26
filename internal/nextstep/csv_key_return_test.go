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
	if _, next := (Engine{}).CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour)); runes(next["userMessage"].(string)) > 400 || !strings.Contains(next["userMessage"].(string), "gruppi") {
		t.Error(next["userMessage"])
	}
}

// The key is already confirmed: a reading goes on and nothing is asked.
func TestCSVKeyConfirmedGoesOn(t *testing.T) {
	r := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"}, Reading: &analysis.CSVReading{Key: []string{"a"}}, KeyAgain: true, KeyReturn: &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: "a", Entered: 80, Rows: 86, Better: "b", BetterRows: 84}}}}
	e := rowKeyEngine()
	station, next := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	msg, _ := next["userMessage"].(string)
	if station != "PROPOSE" || next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" || next["alternatives"] != nil || !strings.Contains(msg, "entrano 80 righe su 86") || strings.Contains(msg, "?") || runes(msg) > 400 {
		t.Fatal(station, next)
	}
}

func TestCSVUnexplainedRefusalSaysTheTruth(t *testing.T) {
	id := strings.Repeat("a", 64)
	reading := &analysis.CSVReading{Grain: "Una riga per oggetto", Key: []string{"a"}}
	e := serviceWaitEngine(t, time.Now())
	due := time.Now().Add(time.Minute)
	for _, state := range []string{analysis.CSVPrepared, analysis.CSVUncertain} {
		for _, offers := range []*analysis.CSVMeaningOffers{nil, {}} {
			r := analysis.CSVRevision{State: state, Reading: reading, Due: due, ServiceWait: true, ConsecutiveFailures: 1, MeaningOffers: offers}
			if _, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour)); next["userMessage"] != csvServiceWait {
				t.Error("a service that is down", next["userMessage"])
			}
			r.Unexplained = 1
			_, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
			if msg, _ := next["userMessage"].(string); !strings.Contains(msg, "senza dirne il motivo") || strings.Contains(msg, "attesa di un servizio") || runes(msg) > 400 {
				t.Error("a refusal", next)
			}
		}
	}
	e = rowKeyEngine()
	r := analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{analysis.CSVUnexplained}, Reading: reading, Unexplained: 3, KeyOffer: &analysis.CSVKeyOffer{Revision: 5}}
	station, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	msg, _ := next["userMessage"].(string)
	options, _ := next["alternatives"].([]Object)
	if station != "PROPOSE" || next["action"] != "BLOCKED" || next["reasonCode"] != analysis.CSVUnexplained || runes(msg) > 400 || len(options) != 2 || !strings.Contains(msg, analysis.CSVUnexplained) {
		t.Fatal(station, next)
	}
	if args := options[0]["arguments"].(Object); options[0]["tool"] != "source.analysis.decide" || args["commandKey"] != r.KeyAnswer(id, 5) || args["expectedRevision"] != int64(5) || options[1]["tool"] != "source.analysis.read" {
		t.Fatal(options)
	}
}

// The rule reaches the agent with the first request of a key, in every form of
// it, and no text invites it to join columns.
func TestCSVKeyRuleComesFirst(t *testing.T) {
	e := rowKeyEngine()
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), Revision: 3}
	first := e.meaningPlan(d, Object{"analysisId": d.AnalysisID})
	d.OtherWordsColumns = []analysis.CSVColumnRef{{Ordinal: 1, Name: "b"}}
	words := e.meaningPlan(d, Object{"analysisId": d.AnalysisID})
	for name, next := range map[string]Object{"plan": first, "other words": words} {
		options, _ := next["alternatives"].([]Object)
		found := false
		for _, option := range options {
			msg, _ := option["userMessage"].(string)
			found = found || strings.Contains(msg, "il codice assegnato dalla fonte") && strings.Contains(msg, "per far entrare")
			if runes(msg) > 400 {
				t.Error(name, runes(msg))
			}
		}
		if !found {
			t.Error(name, options)
		}
	}
}

// The owner has no page for the keys of the groups: the person answers in chat,
// and can also keep them as they are.
func TestCSVGroupKeysAreAskedInChat(t *testing.T) {
	long := strings.Repeat("colonna molto lunga ", 12)
	for name, names := range map[string][]string{"short": {"a", "prima", "b", "seconda"}, "long": {long + "a", long + "b", long + "c", long + "d"}} {
		for groups := 2; groups <= 8; groups++ {
			r := analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"}, Reading: &analysis.CSVReading{Reason: "attuale"},
				KeyOffer: &analysis.CSVKeyOffer{Revision: 2, Other: &analysis.CSVReading{Reason: "altre"}}, KeyReturn: &orchestration.KeyReturn{}}
			for n := range groups {
				r.KeyReturn.Keys = append(r.KeyReturn.Keys, orchestration.KeyCount{Key: names[n%2*2], Entered: 40, Rows: 90, Better: names[n%2*2+1], BetterRows: 60 + int64(n)})
			}
			_, next := rowKeyEngine().CSVNext("id", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
			msg, _ := next["userMessage"].(string)
			options, _ := next["alternatives"].([]Object)
			if next["action"] != "BLOCKED" || len(options) != 3 || runes(msg) > 400 || strings.Contains(msg, "pagina protetta") ||
				!strings.Contains(msg, "entrano 40 righe su 90") || !strings.Contains(msg, "ne entrerebbero 60") || !strings.Contains(msg, "ne entrerebbero 61") || !strings.Contains(msg, "Per ogni gruppo, quale colonna") {
				t.Fatal(name, groups, next)
			}
			same, other := options[0]["arguments"].(Object), options[1]["arguments"].(Object)
			if same["commandKey"] != r.KeyAnswer("id", 2) || same["csvPlan"].(analysis.CSVReading).Reason != "attuale" || other["csvPlan"].(analysis.CSVReading).Reason != "altre" || other["commandKey"] == same["commandKey"] || options[2]["arguments"].(Object)["view"] != "TABLE_DRAFT" {
				t.Fatal(name, groups, options)
			}
		}
	}
}

func TestIdenticalRowsWaitForPage(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "12345678-1234-4234-8234-123456789abc"
	url := "https://review.invalid/trusted-human/onboarding/?practice=" + id
	r := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{"IDENTICAL_ROWS"}, ReasonsURL: url, KeyReturn: &orchestration.KeyReturn{Page: true, Identical: 4, Groups: 2}}
	_, step := rowKeyEngine().CSVNext("id", analysis.CSVPin{PracticeRef: id}, r, time.Now().Add(time.Hour))
	msg := step["userMessage"].(string)
	opts := step["alternatives"].([]Object)
	if !strings.Contains(msg, "4 righe") || !strings.Contains(msg, "2 gruppi") || !strings.HasSuffix(msg, url) || !strings.Contains(msg, "fatto") || len(opts) != 2 || opts[0]["tool"] != "source.analysis.read" || opts[0]["arguments"].(Object)["view"] != "ROW_MODEL" || opts[1]["arguments"].(Object)["view"] != "TABLE_DRAFT" {
		t.Fatal(step)
	}
}
