package nextstep

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// manyQuestions is a refusal with questions about the keys of the groups and
// about the linked objects of a real plan.
func manyQuestions(keys, links, width int, same bool) analysis.CSVRevision {
	name := func(kind string, n int) string {
		return kind + strings.Repeat("x", max(0, width-3)) + string(rune('a'+n))
	}
	plan := analysis.CSVReading{Grain: "Una riga per oggetto", Reason: "Codici"}
	k := &orchestration.KeyReturn{}
	for n := range max(keys, 1) {
		key := name("k", n)
		if same {
			key = name("k", 0)
		}
		plan.Groups = append(plan.Groups, analysis.CSVGroup{ID: "gruppo " + string(rune('a'+n)), Action: "INCLUDE", Key: []string{key}, When: []analysis.CSVCondition{{Field: "tipo", In: []string{fmt.Sprint(n)}}}})
		if n < keys {
			k.Keys = append(k.Keys, orchestration.KeyCount{Key: key, Entered: 40, Rows: 90_000, Better: name("b", n), BetterRows: 60_001 + int64(n), Groups: []int{n}})
		}
	}
	var nodes []Object
	for n := range links {
		key := []string{"comune", name("l", n)}
		nodes = append(nodes, Object{"id": fmt.Sprint("n", n), "parent": "record", "path": []Object{{"propertyIri": fmt.Sprint("urn:test:p", n), "classIri": "urn:test:c", "direction": "FORWARD", "key": key, "optionalKey": false}}})
		k.Links = append(k.Links, orchestration.LinkCount{Key: key, Rows: 70_001 + int64(n)})
	}
	plan.Nodes, _ = json.Marshal(nodes)
	return analysis.CSVRevision{State: analysis.CSVRefused, CommandKey: "refused", Reasons: []string{"KEY_INCOMPLETE"}, Reading: &plan, KeyReturn: k}
}

func TestKeyQuestionsSurviveDelivery(t *testing.T) {
	for middle := 60; middle < 180; middle += 7 {
		r := manyQuestions(1, 0, 1, false)
		r.KeyOffer = &analysis.CSVKeyOffer{Revision: 2}
		name := func(v string) string { return strings.Repeat("è", middle) + v + strings.Repeat("字", 239-middle) }
		r.KeyReturn.Keys[0].Key, r.KeyReturn.Keys[0].Better = name("A"), name("B")
		_, next := rowKeyEngine().CSVNext("id", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
		before := csvKeyPageOf(r).message
		FitMessages(next)
		msg := next["userMessage"].(string)
		names := shownName.FindAllString(msg, -1)
		if before != msg || runes(msg) > messageMax || !strings.Contains(msg, "?") || len(names) < 2 || names[0] == names[1] {
			t.Fatalf("middle %d: %s", middle, msg)
		}
	}
}

func TestQuotedKeyNamesStillFit(t *testing.T) {
	for _, quote := range []string{"«", "»", "«x»"} {
		r := manyQuestions(1, 0, 1, false)
		r.KeyOffer = &analysis.CSVKeyOffer{Revision: 2}
		c := &r.KeyReturn.Keys[0]
		c.Key, c.Better = strings.Repeat(quote, 230)+"A", strings.Repeat(quote, 230)+"B"
		msg := csvKeyPageOf(r).message
		if runes(msg) > messageMax || !strings.Contains(msg, "?") || !strings.Contains(msg, "60001") {
			t.Fatalf("quoted question lost: %q", msg)
		}
	}
}

func TestPageReturnsToEachLostLink(t *testing.T) {
	for skip := 1; skip < 5; skip++ {
		r := manyQuestions(0, 5, 240, false)
		plan := *r.Reading
		var nodes []Object
		if err := json.Unmarshal(plan.Nodes, &nodes); err != nil {
			t.Fatal(err)
		}
		nodes[skip]["path"].([]any)[0].(Object)["optionalKey"] = true
		plan.Nodes, _ = json.Marshal(nodes)
		cmd := analysis.CSVCommand{AnalysisID: "id", ExpectedRevision: 2, Reading: plan, CommandKey: r.PageAnswer("id", 2, "MIXED", 0, 1, *r.Reading)}
		r.KeyOffer = &analysis.CSVKeyOffer{Revision: 2}
		r.AskNext(r.KeyOffer, cmd)
		page := csvKeyPageOf(r)
		if strings.Contains(page.message, fmt.Sprint(70001+skip)) {
			t.Fatal("already answered", page)
		}
		for _, option := range rowKeyEngine().csvKeyPageAnswers("id", analysis.CSVPin{}, r, page) {
			cmd.CommandKey = option["arguments"].(Object)["commandKey"].(string)
			cmd.Reading = *r.Reading
			after := &analysis.CSVKeyOffer{Revision: 2}
			r.AskNext(after, cmd)
			if after.From != min(skip, page.to) {
				t.Fatalf("skip %d, page end %d, resumed at %d", skip, page.to, after.From)
			}
		}
	}
}

// Nobody confirms what the message did not show: whatever the number of the
// questions and the length of the names, each command answers only the
// questions told with it, and the others come next.
func TestNoQuestionIsAnsweredUnseen(t *testing.T) {
	pages := 0
	for _, width := range []int{3, 24, 240} {
		for _, same := range []bool{false, true} {
			for _, keys := range []int{0, 1, 2, 4, 8} {
				for links := 0; keys+links <= 8; links++ {
					total := keys + links
					if total == 0 {
						continue
					}
					r := manyQuestions(keys, links, width, same)
					offer := &analysis.CSVKeyOffer{Revision: 2}
					plan := *r.Reading
					where := fmt.Sprint(keys, "+", links, " width ", width, " same ", same)
					for turn := 0; offer.From < total; turn++ {
						if turn > total {
							t.Fatal(where, "never ends")
						}
						r.KeyOffer = offer
						_, next := rowKeyEngine().CSVNext("id", analysis.CSVPin{}, r, time.Now().Add(time.Hour))
						msg, _ := next["userMessage"].(string)
						shown := func(n int) bool {
							if n < keys {
								return strings.Contains(msg, fmt.Sprint(60_001+n)) && (!same || keys == 1 || strings.Contains(msg, "«gruppo "+string(rune('a'+n))+"»"))
							}
							return strings.Contains(msg, fmt.Sprint(70_001+n-keys))
						}
						if runes(msg) > messageMax || !strings.Contains(msg, "?") {
							t.Error(where, runes(msg), msg)
						}
						end := total
						options, _ := next["alternatives"].([]Object)
						for _, o := range options {
							if told := o["userMessage"].(string); runes(told) > messageMax {
								t.Error(where, "long option", told)
							}
							args := o["arguments"].(Object)
							if args["view"] != nil {
								continue
							}
							cmd := analysis.CSVCommand{AnalysisID: "id", ExpectedRevision: 2, CommandKey: args["commandKey"].(string), Reading: plan}
							after := &analysis.CSVKeyOffer{Revision: 2, From: total}
							r.AskNext(after, cmd)
							for n := offer.From; n < after.From; n++ {
								if !shown(n) {
									t.Error(where, "question", n, "answered unseen by", o["userMessage"], msg)
								}
							}
							end = min(end, after.From)
						}
						if len(options) < 2 || end <= offer.From {
							t.Fatal(where, "no way on", options)
						}
						if end < total {
							pages++
							// The answers of this page change what its questions are about.
							plan.Groups = slices.Clone(plan.Groups)
							for n := offer.From; n < min(end, keys); n++ {
								plan.Groups[n].Key = []string{r.KeyReturn.Keys[n].Better}
							}
						}
						done := analysis.CSVCommand{AnalysisID: "id", ExpectedRevision: 2, CommandKey: r.PageAnswer("id", 2, "MIXED", offer.From, end, plan), Reading: plan}
						offer = &analysis.CSVKeyOffer{Revision: 2}
						if r.AskNext(offer, done); offer.From != end || analysis.Digest(offer.Plan) != analysis.Digest(plan) {
							t.Fatal(where, "the answers are lost", offer.From, end)
						}
						// Without the change of the first page the answers start again.
						if end < total && end <= keys && turn > 0 {
							lost := done
							lost.Reading = *r.Reading
							again := &analysis.CSVKeyOffer{Revision: 2}
							if r.AskNext(again, lost); again.From != 0 {
								t.Error(where, "a lost answer is taken as given")
							}
						}
					}
				}
			}
		}
	}
	if pages == 0 {
		t.Fatal("no case with more than one page")
	}
}
