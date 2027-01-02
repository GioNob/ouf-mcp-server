package analysis

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
)

func TestCodelistV2Flow336(t *testing.T) {
	testAutomaticFlow(t, "ouf.codelist.v2", codelistv2.Proposal)
}

func TestCodelistV3Flow357(t *testing.T) {
	t.Setenv("OUF_MCP_CODELIST_V3_ENABLED", "true")
	testAutomaticFlow(t, "ouf.codelist.v3", codelistv2.ProposalV3)
}

func testAutomaticFlow(t *testing.T, profile, contract string) {
	enable336(t)
	r := cityRun(t, addressClass)
	d, items := &r.store.draft, r.store.items
	d.Start.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := d.Start.CSV
	b.Pin.Extensions = []string{profile}
	for i := 1; i <= 3; i++ {
		item := &items[i]
		src := item.Search.Sources[0]
		term := src.TermRef
		c := TableCandidate{TermRef: term, SubjectRef: addressClass, Path: []string{term}, Origin: TableCandidateRef{TermRef: src.Publication.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, addressClass, d.CatalogHash), Transform: tableTarget(i, addressClass, term).Transform}
		c.Transform.ID = "IDENTITY"
		a := liveAssessment(addressClass, term, r.active)
		if i == 3 {
			a = cityProof(addressClass, r.active)
		}
		raw, _ := json.Marshal(a)
		if !c.decodeAssessment(raw, b, i, item.Name, src.Publication, time.Now()) {
			t.Fatal(i)
		}
		pending := csvChoice(c, src.Publication, nil, meaningText(item.Name, ""), CSVMeaningRequired, "")
		chosen, ok := pending.ChooseMeaning(item.Search, nil, TableChange{Action: "ADOPT", AssessRef: pending.MeaningChoice(0), Reason: "Confermo."}, time.Now())
		if !ok {
			t.Fatal("meaning choice", i)
		}
		item.Disposition = chosen
	}
	reading := r.cmd.Reading
	t.Run("MeaningReviewAutomatic", func(t *testing.T) { checkMeaningAutomatic(t, *d, items, reading) })
	set := func(s string) { reading.Fields = map[string]CSVField{"Comune": {Codelist: json.RawMessage(s)}} }
	for _, bad := range []string{`{}`, `{"date":"2026-02-29"}`, `{"date":"2026-02-01","dateField":"CAP"}`, `{"dateField":"Comune"}`, `{"sourceCurrent":true,"auxiliaryFields":["CAP","CAP"]}`, `{"dateField":"inesistente"}`, `{"dateField":"CAP","auxiliaryFields":["CAP"]}`, `{"sourceCurrent":true,"placeholders":{"indirizzo":["-"]}}`, `{"sourceCurrent":true,"rangeIri":"urn:wrong"}`, `{"sourceCurrent":true,"schemeIri":"urn:x"}`} {
		set(bad)
		if _, err := BuildCSV(*d, items, reading, nil); err == nil {
			t.Error("invalid semantic choice", bad)
		}
	}
	set(`{"sourceCurrent":true,"auxiliaryFields":["CAP"],"placeholders":{"Comune":["-"]}}`)
	offer := reading.Offer()
	visible, _ := json.Marshal(offer)
	if strings.Contains(string(visible), "placeholders") || strings.Contains(string(visible), "sha256:") {
		t.Error("private plan in continuation")
	}
	resumed, err := d.citedPlan(offer, items, &CSVRevision{Reading: &reading})
	if err != nil || Digest(resumed) != Digest(reading) {
		t.Fatal("resume", err)
	}
	rev, err := BuildCSV(*d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rev.boundProposals(b); err != nil {
		t.Fatal("unbound", err)
	}
	leaf := previewObject(rev.Basis)["plan"].(csvObject)["leaves"].([]any)[3].(csvObject)
	raw, _ := json.Marshal(leaf["codelist"])
	p, deps, ok := codelistv2.ReadProposal(raw)
	if !ok || p.Contract != contract || p.Target.SchemeIri != "urn:geo:cities" || p.Validity.Date != "2026-01-01" || p.Fields[0].Field != "Comune" || p.Fields[0].Placeholders[0] != "-" || len(deps) != 1 || deps[0] != "CAP" || len(p.IgnoreEmpty) != 0 {
		t.Fatal("proposal shape")
	}
	if contract == codelistv2.ProposalV3 {
		b.Pin.Extensions = []string{"ouf.codelist.v2"}
		if _, err = rev.boundProposals(b); err == nil {
			t.Fatal("mixed profile")
		}
	}
	b.Pin.Extensions = []string{"ouf.codelist.v1"}
	if _, err = rev.boundProposals(b); err == nil {
		t.Fatal("downgrade")
	}
	b.Pin.Extensions = []string{profile}
	r.cmd.Reading = reading
	j := r.assess(t, r.cmd)
	if j.Stage != "READY" {
		t.Fatal(j.Stage, j.Reason)
	}
	requireMeaningDelivery(t, r, 1)
	if !r.store.rev.HasProposals() || r.store.rev.State != "VERIFYING" {
		t.Fatal("delivery")
	}
}

func TestCodelistV2Closed336(t *testing.T) {
	enable336(t)
	for _, bad := range []string{
		strings.Replace(summary336, `"matched":23`, `"matched":24`, 1),
		strings.Replace(summary336, "VERIFIED_PARTIAL", "VERIFIED", 1),
		strings.Replace(summary336, "VERIFIED_PARTIAL", "ABSTAINED", 1),
		strings.Replace(summary336, "VERIFIED_PARTIAL", "FOREIGN", 1),
		strings.Replace(summary336, `"route"`, `"value":"PRIVATE","route"`, 1),
		strings.Replace(summary336, `"route"`, `"route":null,"route"`, 1),
		strings.Replace(summary336, `"conflicting":0`, `"conflicting":1`, 1),
		strings.Replace(summary336, `"missing":0`, `"missing":null`, 1),
	} {
		if _, err := parseSummary([]byte(bad), map[string]bool{"Comune": true}); err == nil {
			t.Error(bad)
		}
	}
	s, err := parseSummary([]byte(summary336), map[string]bool{"Comune": true})
	raw, _ := json.Marshal(s)
	if err != nil || strings.Contains(string(raw), "PRIVATE") || s.VocabularyMessage() != "23 righe su 24 riconosciute per nome. 1 non trovata: resta riservata." {
		t.Fatal(err, s.VocabularyMessage())
	}
}
