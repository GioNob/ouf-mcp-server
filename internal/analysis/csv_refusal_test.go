package analysis

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// refuse makes Semantic refuse every proposal for the given reasons.
func refuse(t *testing.T, b *columnBridge, codes ...string) {
	t.Helper()
	answer := b.execute
	b.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		reply, err := answer(r)
		if err != nil || r.CapabilityID == "ouf.semantic.search.batch" || r.CapabilityID == "ouf.semantic.search" {
			return reply, err
		}
		var body csvObject
		if json.Unmarshal(reply.Body, &body) != nil {
			t.Error("fixture")
		}
		body["verdict"], body["reasonCodes"] = "INSUFFICIENT_EVIDENCE", codes
		delete(body, "terms")
		return liveResponse(body), nil
	}
}

// Semantic says why a proposal cannot be used. The same reason reaches the
// chat after the first search. The next rounds look for a different property
// and keep the reason if they find none.
func TestRefusedProposalKeepsItsReason(t *testing.T) {
	const cause = "«Proposta» usa un tipo di dato che OUF non sa ancora verificare"
	store, search, asked, b := refusalRun(t, 4, func(title string) bool { return title == "c3" })
	refuse(t, b, "DATATYPE_RANGE_UNSUPPORTED")
	search()
	v := store.items[3].Disposition
	if v.Kind != "OPEN" || v.ReasonCode != "DATATYPE_RANGE_UNSUPPORTED" || v.Reason != cause {
		t.Fatal("the reason is lost", v.Kind, v.ReasonCode, v.Reason)
	}
	if v = store.items[2].Disposition; v.ReasonCode != NoFitCandidate || v.Reason != "Nessuna corrispondenza trovata" {
		t.Fatal("a reason that nobody gave", v)
	}
	list := store.draft.OtherWords(store.items, time.Now())
	n := slices.IndexFunc(list, func(c CSVColumnRef) bool { return c.Ordinal == 3 })
	if n < 0 || list[n].Refusal != cause {
		t.Fatal("the chat is not told", list)
	}
	// Other words find nothing. The known cause remains in both rounds.
	for _, words := range []string{"capienza", "capacity"} {
		list = store.draft.OtherWords(store.items, time.Now())
		if !slices.ContainsFunc(list, func(c CSVColumnRef) bool { return c.Ordinal == 3 && c.Refusal == cause }) {
			t.Fatal("no round for", words, list)
		}
		*asked = nil
		answerWords(t, store, map[int]string{3: words})
		search()
		if len(*asked) != 1 {
			t.Fatal(*asked)
		}
	}
	if list = store.draft.OtherWords(store.items, time.Now()); slices.ContainsFunc(list, func(c CSVColumnRef) bool { return c.Ordinal == 3 }) {
		t.Fatal("the rounds never end", list)
	}
	if v = store.items[3].Disposition; v.ReasonCode != "DATATYPE_RANGE_UNSUPPORTED" || v.Reason != cause {
		t.Fatal("the reason is lost after other words", v)
	}
	if got := store.draft.Refusals(store.items); len(got) != 1 || got[0].Name != "c3" || got[0].Refusal != cause {
		t.Fatal(got)
	}
}

// A different property found with other words replaces the refusal.
func TestOtherWordsAfterARefusal(t *testing.T) {
	store, search, _, b := refusalRun(t, 4, func(title string) bool { return title == "c3" || title == "capienza" })
	accepted := b.execute
	refuse(t, b, "RANGE_TYPE_INCOMPATIBLE")
	search()
	if v := store.items[3].Disposition; v.ReasonCode != "RANGE_TYPE_INCOMPATIBLE" {
		t.Fatal(v)
	}
	b.execute = accepted
	answerWords(t, store, map[int]string{3: "capienza"})
	search()
	if v := store.items[3].Disposition; v.ReasonCode != CSVMeaningRequired || len(v.MeaningOptions) != 1 || len(store.draft.Refusals(store.items)) != 0 {
		t.Fatal(v)
	}
}

// The chat and the card give one explanation, whatever Semantic answers. An
// unknown code gets no invented reason.
func TestChatAndCardGiveTheSameCause(t *testing.T) {
	const unknown = "«Proposta» non ha superato la verifica"
	texts := map[string]string{
		"CODELIST_UNAVAILABLE":       "«Proposta» richiede un vocabolario che ora non è disponibile",
		"OBJECT_RESOLUTION_REQUIRED": "«Proposta» richiede un vocabolario che ora non è disponibile",
	}
	for _, code := range []string{"CODELIST_UNAVAILABLE", "OBJECT_RESOLUTION_REQUIRED", "DATATYPE_RANGE_UNSUPPORTED", "CSV_INT32_OUT_OF_RANGE", "TARGET_VALUES_INVALID",
		"RANGE_TYPE_INCOMPATIBLE", "DOMAIN_NOT_ESTABLISHED", "VALUE_EVIDENCE_MISSING", "DOMAIN_MISMATCH", "CODELIST_RESOLUTION_REQUIRED", "CSV_READER_LIMIT", "PATH_STEP_UNRESOLVED",
		"TRANSFORM_UNSUPPORTED", "UN_CODICE_NUOVO"} {
		t.Run(code, func(t *testing.T) {
			store, search, _, b := refusalRun(t, 4, func(title string) bool { return title == "c3" })
			refuse(t, b, code)
			search()
			card := store.items[3].Disposition
			_, cause := store.draft.RowClass.Pipeline.Outcome(3)
			told := store.draft.Refusals(store.items)
			words := store.draft.OtherWords(store.items, time.Now())
			n := slices.IndexFunc(words, func(c CSVColumnRef) bool { return c.Ordinal == 3 })
			if card.Kind != "OPEN" || card.Reason == "" || cause != card.Reason || len(told) != 1 || told[0].Refusal != card.Reason || n < 0 || words[n].Refusal != card.Reason {
				t.Fatalf("card %q outcome %q chat %+v words %+v", card.Reason, cause, told, words)
			}
			want := texts[code]
			if want == "" && card.ReasonCode == NoFitCandidate {
				want = unknown
			}
			if want != "" && card.Reason != want {
				t.Fatal(card.ReasonCode, card.Reason)
			}
		})
	}
	// An incomplete search is what the card tells. The chat adds no refusal.
	store, search, _, b := refusalRun(t, 4, func(title string) bool { return title == "c3" })
	refuse(t, b, "DATATYPE_RANGE_UNSUPPORTED")
	search()
	s := store.draft.RowClass.Pipeline.Columns[3]
	s.Truncated = true
	store.items[3].Disposition = s.disposition(store.items[3])
	if v := store.items[3].Disposition; v.ReasonCode != CSVSearchIncomplete || len(store.draft.Refusals(store.items)) != 0 {
		t.Fatal(v, store.draft.Refusals(store.items))
	}
}

// The right property may come only with the second set of words. A refusal,
// known or not, in the first search or in a round, takes no round away.
func TestSecondRoundAfterARefusal(t *testing.T) {
	for _, code := range []string{"DATATYPE_RANGE_UNSUPPORTED", "DOMAIN_NOT_ESTABLISHED", "CODELIST_UNAVAILABLE", "DOMAIN_MISMATCH"} {
		for _, refused := range []string{"c3", "capienza"} {
			t.Run(code+"/"+refused, func(t *testing.T) {
				store, search, _, b := refusalRun(t, 4, func(title string) bool { return title == refused || title == "capacity" })
				accepted := b.execute
				refuse(t, b, code)
				search()
				for _, words := range []string{"capienza", "capacity"} {
					if !slices.ContainsFunc(store.draft.OtherWords(store.items, time.Now()), func(c CSVColumnRef) bool { return c.Ordinal == 3 }) {
						t.Fatal("no round for", words)
					}
					if words == "capacity" {
						b.execute = accepted
					}
					answerWords(t, store, map[int]string{3: words})
					search()
				}
				if v := store.items[3].Disposition; v.ReasonCode != CSVMeaningRequired || len(store.draft.Refusals(store.items)) != 0 {
					t.Fatal(v)
				}
			})
		}
	}
}

func TestRefusalWords(t *testing.T) {
	for _, c := range []struct {
		codes      []string
		code, text string
	}{
		{[]string{"DOMAIN_UNRESTRICTED", "TARGET_VALUES_INVALID"}, "TARGET_VALUES_INVALID", "«Data» non accetta alcuni valori della colonna"},
		// A code without a text of its own is never shown to the person.
		{[]string{"PATH_STEP_UNRESOLVED"}, NoFitCandidate, "«Data» non ha superato la verifica"},
		{nil, NoFitCandidate, "«Data» non ha superato la verifica"},
		// The missing vocabulary explains the refusal better than the type.
		{[]string{"RANGE_TYPE_INCOMPATIBLE", "CODELIST_UNAVAILABLE"}, "CODELIST_UNAVAILABLE", "«Data» richiede un vocabolario che ora non è disponibile"},
	} {
		if r := refusalOf("Data", TableAssessment{Verdict: "UNFIT", ReasonCodes: c.codes}); r.Code != c.code || r.Text() != c.text {
			t.Error(c.codes, r.Code, r.Text())
		}
	}
	if refusalOf("Data", TableAssessment{Verdict: "FIT"}) != nil {
		t.Error("a verified proposal is not refused")
	}
}

// A column assessed one option at a time keeps the reason too.
func TestRefusalOfTheLastOption(t *testing.T) {
	d, _, _, _, _ := interactiveCSV(t)
	job := TableWork{ClassRef: "urn:l:Luogo", Start: d.Start, CatalogHash: d.CatalogHash}
	for code, want := range map[string]string{"DATATYPE_RANGE_UNSUPPORTED": "DATATYPE_RANGE_UNSUPPORTED", "DOMAIN_MISMATCH": NoFitCandidate} {
		raw, _ := json.Marshal(csvObject{"verdict": "INCOMPATIBLE", "assessRef": uuid.NewString(), "bindingHash": Digest(job.ClassRef), "expiresAt": time.Now().UTC().Add(time.Hour), "gaps": []string{"DOMAIN"}, "reasonCodes": []string{code}})
		item := TableWorkItem{State: TableWorkState{Stage: TableAssess, Started: time.Now(), Options: []TableWorkOption{{TermRef: "urn:l:data", RequestID: uuid.NewString(), CandidateID: "c1"}}}}
		res := tableAssessResult(job, item, raw, time.Now())
		if res.BlockCode != "" || res.Disposition.Kind != "OPEN" || res.Disposition.ReasonCode != want {
			t.Error(code, res.BlockCode, res.Disposition)
		}
	}
}
