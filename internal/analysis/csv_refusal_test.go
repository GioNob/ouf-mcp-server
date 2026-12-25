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
		if err != nil || r.CapabilityID == "ouf.semantic.search.batch" {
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
// chat after the first search, and one more round is enough to look for a
// different property. Before, the chat searched three times without knowing.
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
	// Other words find nothing. The known cause remains, without a third round.
	*asked = nil
	answerWords(t, store, map[int]string{3: "capienza"})
	search()
	if len(*asked) != 1 {
		t.Fatal(*asked)
	}
	if list = store.draft.OtherWords(store.items, time.Now()); slices.ContainsFunc(list, func(c CSVColumnRef) bool { return c.Ordinal == 3 }) {
		t.Fatal("a third search for a known cause", list)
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

func TestRefusalWords(t *testing.T) {
	for _, c := range []struct {
		codes      []string
		code, text string
	}{
		{[]string{"DOMAIN_UNRESTRICTED", "TARGET_VALUES_INVALID"}, "TARGET_VALUES_INVALID", "«Data» non accetta alcuni valori della colonna"},
		// A code without a text of its own is never shown to the person.
		{[]string{"PATH_STEP_UNRESOLVED"}, NoFitCandidate, "«Data» non è compatibile con la colonna"},
		{nil, NoFitCandidate, "«Data» non è compatibile con la colonna"},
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
