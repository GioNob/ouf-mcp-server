package nextstep

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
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
		"key-first": {"KEY_UNIQUENESS_OR_MINIMALITY", "Con la chiave «sigla» entra 1 riga su 4. Con «titolo» ne entrerebbero 4. Quale delle due è il codice che la fonte assegna, diverso per ogni riga? I conteggi sono provvisori. Se confermi le copie identiche entra una riga per gruppo." + page, analysis.CSVKeyOffer{Revision: 5, Other: other}, []string{"sigla", "titolo"}},
		"both":      {"KEY_UNIQUENESS_OR_MINIMALITY", "Con la chiave «tipo» non entra nessuna riga su 4. Con «codice» ne entrerebbero 3. Quale delle due è il codice che la fonte assegna, diverso per ogni riga? I conteggi sono provvisori. Se confermi le copie identiche entra una riga per gruppo." + page, analysis.CSVKeyOffer{Revision: 5}, []string{"sigla", ""}},
		"missing-1": {"KEY_INCOMPLETE", "In 1 riga manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, entra anche quella riga; se no, resta in quarantena." + page, analysis.CSVKeyOffer{Revision: 5, Optional: other}, []string{"sigla", "titolo"}},
		"missing-2": {"KEY_INCOMPLETE", "In 2 righe manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, entrano anche quelle righe; se no, restano in quarantena." + page, analysis.CSVKeyOffer{Revision: 5}, []string{"sigla"}},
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
	r := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"}, Reading: reading, KeyReturn: &orchestration.KeyReturn{Links: []orchestration.LinkCount{{Key: []string{"y"}, Rows: 7}}, Keys: []orchestration.KeyCount{{Key: long, Entered: 1, Rows: 9, Better: long + "b", BetterRows: 8}, {Key: "x"}}}}
	if _, next := (Engine{}).CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour)); runes(next["userMessage"].(string)) > 400 || !strings.Contains(next["userMessage"].(string), "ogni gruppo") {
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
			if next["action"] != "BLOCKED" || len(options) < 2 || runes(msg) > 400 || strings.Contains(msg, "pagina protetta") || !strings.Contains(msg, "entrano 40 righe su 90") || !strings.Contains(msg, "Per ogni gruppo") || !strings.Contains(msg, "60") || !strings.Contains(msg, "61") {
				t.Fatal(name, groups, next)
			}
			if strings.Contains(msg, "Poi ti faccio") {
				if name == "short" || len(options) != 2 {
					t.Fatal(name, groups, "one message is enough", next)
				}
				continue // TestNoQuestionIsAnsweredUnseen follows the pages.
			}
			if len(options) != 3 || options[2]["tool"] != "source.analysis.decide" || !strings.Contains(msg, fmt.Sprint(59+groups)) {
				t.Fatal(name, groups, next)
			}
			same, other := options[0]["arguments"].(Object), options[1]["arguments"].(Object)
			if same["commandKey"] != r.KeyAnswer("id", 2) || same["csvPlan"].(analysis.CSVReading).Reason != "attuale" || other["csvPlan"].(analysis.CSVReading).Reason != "altre" || other["commandKey"] == same["commandKey"] || options[2]["arguments"].(Object)["commandKey"] != r.KeyChoice("id", 2, "MIXED") || !strings.Contains(options[2]["userMessage"].(string), "solo ciò che la persona ha scelto") {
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
	Guide(step)
	msg := step["userMessage"].(string)
	opts := step["alternatives"].([]Object)
	if !strings.Contains(msg, "4 righe") || !strings.Contains(msg, "2 gruppi") || !strings.HasSuffix(msg, url+copyLine) || strings.Count(msg, "fatto") != 1 || len(opts) != 2 || opts[0]["tool"] != "source.analysis.read" || opts[0]["arguments"].(Object)["view"] != "ROW_MODEL" || opts[1]["arguments"].(Object)["view"] != "TABLE_DRAFT" {
		t.Fatal(step)
	}
}

// Several questions at once: each one is told, and every option is an answer
// to all of them with a command key of its own.
func TestCSVOpenQuestionsAreAnsweredTogether(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	long := strings.Repeat("colonna molto lunga ", 12)
	plan := func(reason string) *analysis.CSVReading { return &analysis.CSVReading{Reason: reason} }
	for _, prefix := range []string{"", long} {
		for keys := 0; keys <= 3; keys++ {
			for links := 0; links <= 4; links++ {
				if keys+links < 2 {
					continue
				}
				r := analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{"KEY_INCOMPLETE"}, Reading: plan("attuale"), KeyReturn: &orchestration.KeyReturn{},
					KeyOffer: &analysis.CSVKeyOffer{Revision: 2}}
				for n := range keys {
					r.KeyReturn.Keys = append(r.KeyReturn.Keys, orchestration.KeyCount{Key: prefix + "k" + string(rune('a'+n)), Entered: 40, Rows: 90, Better: prefix + "b" + string(rune('a'+n)), BetterRows: 60 + int64(n), Groups: []int{n}})
					r.KeyOffer.Other = plan("altre")
				}
				for n := range links {
					r.KeyReturn.Links = append(r.KeyReturn.Links, orchestration.LinkCount{Key: []string{prefix + "l" + string(rune('a'+n))}, Rows: 11 + int64(n)})
					r.KeyOffer.Optional = plan("facoltativi")
				}
				if keys > 0 && links > 0 {
					r.KeyOffer.Both = plan("tutto")
				}
				_, next := rowKeyEngine().CSVNext("id", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
				msg, _ := next["userMessage"].(string)
				all := !strings.Contains(msg, "Poi ti faccio ")
				if next["action"] != "BLOCKED" || runes(msg) > 400 || strings.Count(msg, "?") == 0 || !all && prefix == "" {
					t.Error(keys, links, runes(msg), msg)
				}
				for n := range keys {
					if (all || n == 0) && !strings.Contains(msg, fmt.Sprint(60+n)) && links > 0 {
						t.Error(keys, links, "key", n, msg)
					}
				}
				for n := range links {
					if all && !strings.Contains(msg, fmt.Sprint(11+n)) {
						t.Error(keys, links, "linked object", n, msg)
					}
				}
				if links > 0 && !strings.Contains(msg, "mancare davvero?") && all {
					t.Error("no question", msg)
				}
				if prefix == "" && keys == 0 && (!strings.Contains(msg, "«la»") || !strings.Contains(msg, "«lb»")) {
					t.Error("which linked object", msg)
				}
				options, _ := next["alternatives"].([]Object)
				seen := map[any]bool{}
				for _, o := range options {
					args := o["arguments"].(Object)
					cmd := analysis.CSVCommand{AnalysisID: "id", ExpectedRevision: 2, CommandKey: args["commandKey"].(string), Reading: *r.Reading}
					told, _ := o["userMessage"].(string)
					if seen[args["commandKey"]] || o["tool"] != "source.analysis.decide" || runes(told) > 400 || (cmd.CommandKey != r.KeyAnswer("id", 2) && !slices.ContainsFunc(analysis.CSVKeyChoices, func(c string) bool { return cmd.CommandKey == r.KeyChoice("id", 2, c) })) == all {
						t.Error(keys, links, "not an answer", o)
					}
					seen[args["commandKey"]] = true
				}
				want := 3 // The same plan, one alternative and the mixed answer.
				if keys > 0 && links > 0 {
					want = 5
				}
				if keys == 1 && links == 1 {
					want = 4 // Four whole plans are all the answers.
				}
				if !all {
					want = 2 // The two answers to this page.
				}
				if len(options) != want {
					t.Error(keys, links, len(options), "options")
				}
			}
		}
	}
}

// Two groups have the key of the question and the owner does not say which one
// has the better column: the message names them and asks.
func TestCSVKeyOfSeveralGroupsNamesThem(t *testing.T) {
	r := analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{"KEY_UNIQUENESS_OR_MINIMALITY"},
		Reading:   &analysis.CSVReading{Groups: []analysis.CSVGroup{{ID: "scuole", Key: []string{"codice"}}, {ID: "uffici", Key: []string{"codice"}}}},
		KeyReturn: &orchestration.KeyReturn{Keys: []orchestration.KeyCount{{Key: "codice", Entered: 40, Rows: 90, Better: "numero", BetterRows: 60, Groups: []int{0, 1}}}}, KeyOffer: &analysis.CSVKeyOffer{Revision: 2}}
	_, next := rowKeyEngine().CSVNext("id", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	msg, _ := next["userMessage"].(string)
	options, _ := next["alternatives"].([]Object)
	if !strings.Contains(msg, "La usano i gruppi «scuole», «uffici»: per quali va cambiata?") || runes(msg) > 400 || len(options) != 2 || options[1]["arguments"].(Object)["csvPlan"] != nil || !strings.Contains(options[1]["userMessage"].(string), "gruppi che la persona ha indicato") {
		t.Fatal(next)
	}
}
