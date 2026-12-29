package analysis

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/codelistv2"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// The links and the texts found by the column search, verified by Semantic.
// A negative code is a list behind the column's own property.
func vocabularyRun(t *testing.T, codes ...int) *linkedRun {
	t.Helper()
	enable336(t)
	t.Setenv("OUF_MCP_CODELIST_V3_ENABLED", "true")
	const root = "urn:geo:Office"
	r := cityRun(t, root)
	d, items := r.store.draft, r.store.items
	d.Start.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := d.Start.CSV
	b.Pin.Extensions, b.MeaningReview = []string{"ouf.codelist.v3"}, true
	p := newPipeline(d, time.Now())
	p.Stage = 8
	city := r.store.items[3].Search.Sources[0]
	hit := func(n int, src TableWorkOption, list bool) {
		term := src.TermRef
		h := columnHit{SemanticID: term, Version: src.Publication.SemanticVersion, Revision: src.Publication.RevisionID,
			Path: []string{addressLink, term}, Label: "Proposta", Score: 9000, Reasons: []string{"LINK_LABEL"}, Reader: textReader}
		item := &items[n]
		opt, err := h.option(b, *item, root)
		if err != nil {
			t.Fatal(err)
		}
		a := liveAssessment(root, term, r.active)
		link := liveAssessment(addressClass, addressLink, r.active)
		link.Terms[1].Role, link.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], link.Terms[1], link.Terms[0], a.Terms[1]}
		if list {
			proof := strings.Replace(string(cityProof(root, r.active).Evidence[0]), `"ordinal":3`, `"ordinal":`+string(rune('0'+n)), 1)
			a.Evidence = []json.RawMessage{json.RawMessage(strings.Replace(proof, cityProperty, term, 1))}
			if term != cityProperty {
				before := r.refuse
				r.refuse = func(asked string) *orchestration.GatewayResponse {
					if asked != term {
						return before(asked)
					}
					v := liveResponse(a)
					return &v
				}
			}
		}
		c := TableCandidate{TermRef: term, SubjectRef: root, Path: h.Path, Origin: TableCandidateRef{TermRef: h.Revision}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash), Transform: opt.Target.Transform}
		raw, _ := json.Marshal(a)
		if !c.decodeAssessment(raw, b, n, item.Name, src.Publication, time.Now()) {
			t.Fatal("assessment", n, term)
		}
		if !slices.ContainsFunc(item.Search.Sources, func(o TableWorkOption) bool { return o.TermRef == term }) {
			item.Search.Sources = append(item.Search.Sources, src)
		}
		s := p.Columns[n]
		if s == nil {
			s = &csvColumnSearch{Stage: 8, Reached: 4, Intent: item.Name}
			p.Columns[n] = s
		}
		if err = s.record(*item, h, c); err != nil || len(s.Fits) == 0 || s.Cause != "" {
			t.Fatal("proposal", n, term, err)
		}
	}
	for n := 1; n <= 3; n++ {
		own := items[n].Search.Sources[0]
		if slices.Contains(codes, n) {
			hit(n, city, true)
		}
		if slices.Contains(codes, -n) {
			hit(n, own, true)
			own = items[1].Search.Sources[0]
		}
		if n == 3 {
			own = items[1].Search.Sources[0]
		}
		hit(n, own, false)
		items[n].Disposition = p.Columns[n].disposition(items[n])
	}
	// Leave the text of the first column to the third one.
	p.Columns[1].Fits = nil
	d.RowClass.Pipeline = p
	r.store.draft = d
	return r
}

func vocabularyReview(t *testing.T, codes ...int) (TableDraft, []TableReviewItem, CSVReading) {
	t.Helper()
	r := vocabularyRun(t, codes...)
	return r.store.draft, r.store.items, r.cmd.Reading
}

func abstained(field, reason string) string {
	return `{"contract":"ouf.codelist.summary.v3","field":"` + field + `","status":"ABSTAINED","reason":"` + reason + `","distinct":{"total":2,"positive":0,"negative":2,"doubt":0,"missing":0},"rows":{"total":2,"positive":0,"negative":2,"doubt":0,"missing":0},"route":"OTHER","meaning":"Collegamento","explanation":"Esito."}`
}

func vocabularyAbstained(t *testing.T, r CSVRevision, field, reason string) *CSVRevision {
	t.Helper()
	s, err := parseSummary(json.RawMessage(abstained(field, reason)), r.proposedFields())
	if err != nil {
		t.Fatal(field, err)
	}
	r.CodelistSummaries = []CodelistSummary{s}
	r.refuse(ErrCSVVocabulary.Error())
	saved, _ := json.Marshal(r)
	var next CSVRevision
	if err = json.Unmarshal(saved, &next); err != nil || !next.validOffers() {
		t.Fatal("checkpoint", err)
	}
	return &next
}

func offeredTerms(t *testing.T, r CSVRevision, n int) (terms []string, leaf csvObject) {
	t.Helper()
	for _, o := range r.MeaningOffers.Columns[n].Options {
		iri, _ := propertyTarget(previewObject(o.Leaf))["propertyIri"].(string)
		terms = append(terms, iri)
	}
	return terms, previewObject(r.Basis)["plan"].(csvObject)["leaves"].([]any)[n].(csvObject)
}

func TestColumnVocabularyReachesTheCard(t *testing.T) {
	d, items, r := vocabularyReview(t, 3)
	rev, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	terms, leaf := offeredTerms(t, rev, 3)
	if len(terms) != 2 || terms[0] != cityProperty {
		t.Fatal("lost proposal", terms)
	}
	option := rev.MeaningOffers.Columns[3].Options[0]
	chosen := previewObject(option.Leaf)
	target := propertyTarget(chosen)
	if chosen["reader"] != "VALUE_MAP_V2" || target["role"] != "CONCEPT" || target["node"] == "record" || len(option.Nodes) != 1 ||
		!slices.Equal(option.Path, []string{addressLink, cityProperty}) && len(option.Path) == 0 {
		t.Fatal("vocabulary leaf", chosen, option.Path)
	}
	proposal, _ := json.Marshal(chosen["codelist"])
	if p, _, ok := codelistv2.ReadProposal(proposal); !ok || p.Contract != codelistv2.ProposalV3 || p.Target.SchemeIri != "urn:geo:cities" {
		t.Fatal("vocabulary proposal")
	}
	// The first proposal is the one whose values the services count.
	if Digest(leaf) != Digest(chosen) || !rev.proposedFields()[items[3].Name] {
		t.Fatal("unverified first proposal")
	}
	if text := previewObject(rev.MeaningOffers.Columns[3].Options[1].Leaf); text["reader"] != textReader || propertyTarget(text)["role"] != "PROPERTY" {
		t.Fatal("text variant", text)
	}
}

func TestUnrecognizedVocabularyLeavesTheText(t *testing.T) {
	d, items, r := vocabularyReview(t, 2, 3)
	first, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Both columns can use the same property, one at a time. The refusal of the
	// second must not bring back the proposal of the first.
	prev := &first
	for _, n := range []int{2, 3} {
		if terms, leaf := offeredTerms(t, *prev, n); terms[0] != cityProperty || leaf["reader"] != "VALUE_MAP_V2" {
			t.Fatal("control", n, terms)
		}
		prev = vocabularyAbstained(t, *prev, items[n].Name, "INCOMPATIBLE")
		next, err := BuildCSV(d, items, r, prev)
		if err != nil {
			t.Fatal(n, err)
		}
		terms, leaf := offeredTerms(t, next, n)
		if len(terms) != 1 || terms[0] == cityProperty || leaf["reader"] != textReader || !next.validOffers() || len(next.CodelistSummaries) != 0 {
			t.Fatal("same proposal again", n, terms, leaf)
		}
		prev = &next
	}
	if terms, _ := offeredTerms(t, *prev, 2); terms[0] == cityProperty || prev.HasProposals() {
		t.Fatal("forgotten refusal", terms)
	}
	// A new catalog may hold another vocabulary. Ask the values again.
	other := *prev
	other.VocabularyMisses = slices.Clone(prev.VocabularyMisses)
	for k := range other.VocabularyMisses {
		other.VocabularyMisses[k].PublicationSetID = "previous"
	}
	other.State = CSVRefused
	if again, err := BuildCSV(d, items, r, &other); err != nil || !again.HasProposals() || len(again.VocabularyMisses) != 0 {
		t.Fatal("old catalog", err)
	}
}

func TestInterruptedVocabularyIsAskedAgain(t *testing.T) {
	d, items, r := vocabularyReview(t, 3)
	first, err := BuildCSV(d, items, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, reason := range []string{"STALE", "NO_EVIDENCE", "UNVERIFIED", "CODELIST_ABSTENTION", "A_FUTURE_REASON"} {
		next, err := BuildCSV(d, items, r, vocabularyAbstained(t, first, items[3].Name, reason))
		if err != nil {
			t.Fatal(err)
		}
		if terms, _ := offeredTerms(t, next, 3); terms[0] != cityProperty {
			t.Fatal("vocabulary lost", reason)
		}
	}
}

// The owner refuses the first proposal, then accepts the next one. In between
// it may be unavailable: that is a wait, never a different proposal.
func TestVocabularyRefusalDelivery(t *testing.T) {
	for _, public := range []bool{false, true} {
		t.Run(map[bool]string{true: "returned", false: "legacy"}[public], func(t *testing.T) { checkVocabularyDelivery(t, public) })
	}
}
func checkVocabularyDelivery(t *testing.T, public bool) {
	r := vocabularyRun(t, 3)
	name := r.store.items[3].Name
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	var readers []any
	down := true
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowReconcile {
			return liveResponse(csvObject{"status": "UNKNOWN", "requestHash": previewObject(req.Arguments)["requestHash"]}), nil
		}
		if req.RowOperation != orchestration.RowPropose {
			return send(req)
		}
		leaf := previewObject(req.Arguments)["basis"].(csvObject)["plan"].(csvObject)["leaves"].([]any)[3].(csvObject)
		readers = append(readers, leaf["reader"])
		if down {
			down = false
			return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "ROW_SEMANTIC_UNAVAILABLE"}}, nil
		}
		if leaf["reader"] == "VALUE_MAP_V2" {
			body := `{"code":"CODELIST_ABSTAIN","next":{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."},"codelistSummaries":[` + abstained(name, "INCOMPATIBLE") + `]}`
			if public {
				// Onboarding dfae6b6b ChatbotContractTest:631, RowModelApi:469-477.
				// Bind its public summary and resume to this run's column and practice.
				doc := previewObject(example934(t, "csv-vocabulary-abstain"))
				p := r.store.draft.Start.CSV.Pin
				doc["practiceRef"], doc["onboardingVersionId"], doc["sourceId"], doc["profileHash"] = p.PracticeRef, p.PracticeRef, p.SourceID, p.ProfileHash
				doc["resume"].(csvObject)["arguments"] = csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}
				doc["codelistSummaries"].([]any)[0].(csvObject)["field"] = name
				doc["version"] = previewObject(req.Arguments)["expectedVersion"]
				body = string(wire255(doc))
			}
			return orchestration.GatewayResponse{Status: 422, Body: json.RawMessage(body), Problem: &orchestration.Problem{Status: 422, Code: "CODELIST_ABSTAIN"}}, nil
		}
		return send(req)
	}
	run := func(want string) {
		t.Helper()
		for range 60 {
			if rev := r.store.rev; rev != nil {
				if rev.State == want {
					return
				}
				rev.Due, rev.ResendAt = time.Time{}, time.Time{}
			}
			if step, err := r.step(nil); err != nil {
				t.Fatal(want, err, step.State)
			}
		}
		t.Fatal("not reached", want, r.store.rev, readers)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal(err)
	}
	run(CSVRefused)
	if public && (r.store.rev.Continuation == nil || r.store.rev.Continuation.Next.Actor != "AGENT" || r.store.rev.CodelistSummaries[0].Public.Reason != "INCOMPATIBLE") {
		t.Fatal("lost public refusal")
	}
	if len(readers) != 2 || readers[0] != "VALUE_MAP_V2" || readers[1] != "VALUE_MAP_V2" || !slices.Equal(r.store.rev.UnrecognizedVocabulary(), []string{name}) {
		t.Fatal("wait or refusal", readers, r.store.rev.UnrecognizedVocabulary())
	}
	again := *r.cmd
	again.CommandKey, again.ExpectedRevision = uuid.NewString(), r.store.draft.Revision
	if _, err := r.step(&again); err != nil {
		t.Fatal("next plan", err)
	}
	run("VERIFYING")
	if len(readers) != 3 || readers[2] != textReader || r.proposals != 1 || r.store.rev.HasProposals() || len(r.store.rev.VocabularyMisses) != 1 {
		t.Fatal("no text variant", readers)
	}
}

func TestEveryRefusedColumn(t *testing.T) {
	d, items, reading := vocabularyReview(t, 3, -2)
	first, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	known, err := first.boundProposals(d.Start.CSV)
	if err != nil || len(known) != 2 {
		t.Fatal("control", known, err)
	}
	p := d.Start.CSV.Pin
	page := func(change func(body, refusal csvObject)) []int {
		refusal := csvObject{"revision": first.Revision, "basisHash": first.BasisHash, "columns": []int{2, 3}}
		body := csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "vocabularyRefusal": refusal}
		if change != nil {
			change(body, refusal)
		}
		raw, _ := json.Marshal(body)
		return first.refusedColumns(p, known, raw)
	}
	if got := page(nil); !slices.Equal(got, []int{2, 3}) {
		t.Fatal(got)
	}
	for name, change := range map[string]func(body, refusal csvObject){
		"absent":         func(body, _ csvObject) { delete(body, "vocabularyRefusal") },
		"other practice": func(body, _ csvObject) { body["onboardingVersionId"] = uuid.NewString() },
		"other file":     func(body, _ csvObject) { body["profileHash"] = "sha256:" + Digest("other") },
		"other revision": func(_, v csvObject) { v["revision"] = first.Revision + 1 },
		"other proposal": func(_, v csvObject) { v["basisHash"] = "sha256:" + Digest("other") },
		"repeated":       func(_, v csvObject) { v["columns"] = []int{2, 2} },
		"unordered":      func(_, v csvObject) { v["columns"] = []int{3, 2} },
		"negative":       func(_, v csvObject) { v["columns"] = []int{-1, 3} },
		"outside":        func(_, v csvObject) { v["columns"] = []int{3, 4} },
		"no vocabulary":  func(_, v csvObject) { v["columns"] = []int{1, 3} },
		"text":           func(_, v csvObject) { v["columns"] = []string{"2"} },
	} {
		if got := page(change); len(got) != 0 {
			t.Error(name, got)
		}
	}
	// One refusal, one new plan without either vocabulary.
	prev := vocabularyAbstained(t, first, items[2].Name, "INCOMPATIBLE")
	prev.UnrecognizedColumns = []int{2, 3}
	if got := prev.UnrecognizedVocabulary(); !slices.Equal(got, []string{items[2].Name, items[3].Name}) {
		t.Fatal("names", got)
	}
	next, err := BuildCSV(d, items, reading, prev)
	if err != nil || next.HasProposals() || len(next.UnrecognizedColumns) != 0 || len(next.VocabularyMisses) != 2 {
		t.Fatal("next plan", next.VocabularyMisses, next.UnrecognizedColumns, err)
	}
	// The column of the answer may be inconclusive while another one is not.
	prev = vocabularyAbstained(t, first, items[2].Name, "CODELIST_ABSTENTION")
	prev.UnrecognizedColumns = []int{3}
	if got := prev.UnrecognizedVocabulary(); !slices.Equal(got, []string{items[3].Name}) {
		t.Fatal("inconclusive column named", got)
	}
}

// The refusal names one column. The practice names them all, and when it does
// not answer the work goes on with that column alone.
func TestRefusedColumnsDelivery(t *testing.T) {
	for answer, misses := range map[string]int{"both": 2, "busy": 1, "previous": 1} {
		t.Run(answer, func(t *testing.T) {
			r := vocabularyRun(t, 3, -2)
			first, reads, refused := r.store.items[2].Name, 0, false
			bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
			send := bridge.execute
			bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(req.Arguments)
				switch {
				case req.RowOperation == orchestration.RowPropose && r.store.rev.HasProposals() && !refused:
					refused = true
					body := `{"code":"CODELIST_ABSTAIN","next":{"action":"BLOCKED","actor":"AGENT","alternatives":[],"contract":"ouf.next-step.v1","reasonCode":"CODELIST_ABSTAIN","userMessage":"Rivedi la proposta e richiedi una nuova verifica."},"codelistSummaries":[` + abstained(first, "INCOMPATIBLE") + `]}`
					return orchestration.GatewayResponse{Status: 422, Body: json.RawMessage(body), Problem: &orchestration.Problem{Status: 422, Code: "CODELIST_ABSTAIN"}}, nil
				case req.CapabilityID == csvRead && refused && args["onboardingVersionId"] != nil && r.store.rev.State == CSVUncertain:
					reads++
					if answer == "busy" {
						return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE"}}, nil
					}
					p, rev := r.store.draft.Start.CSV.Pin, *r.store.rev
					if answer == "previous" {
						rev.BasisHash = "sha256:" + Digest("previous")
					}
					return liveResponse(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash,
						"vocabularyRefusal": csvObject{"revision": rev.Revision, "basisHash": rev.BasisHash, "columns": []int{2, 3}}}), nil
				}
				return send(req)
			}
			if _, err := r.step(r.cmd); err != nil {
				t.Fatal(err)
			}
			for n := 0; r.store.rev == nil || r.store.rev.State != CSVRefused; n++ {
				if step, err := r.step(nil); err != nil || n > 60 {
					t.Fatal(n, step.State, err)
				}
			}
			if reads != 1 || len(r.store.rev.UnrecognizedVocabulary()) != misses {
				t.Fatal("refusal", reads, r.store.rev.UnrecognizedVocabulary())
			}
			again := *r.cmd
			again.CommandKey, again.ExpectedRevision = uuid.NewString(), r.store.draft.Revision
			if _, err := r.step(&again); err != nil {
				t.Fatal("next plan", err)
			}
			for n := 0; r.store.rev.CommandKey != again.CommandKey; n++ {
				if step, err := r.step(nil); err != nil || n > 60 {
					t.Fatal(n, step.State, err)
				}
			}
			if rev := r.store.rev; len(rev.VocabularyMisses) != misses || rev.HasProposals() != (misses == 1) {
				t.Fatal("next proposal", rev.VocabularyMisses)
			}
		})
	}
}

func TestInvalidVocabularyRead780(t *testing.T) {
	r := vocabularyRun(t, 3, -2)
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.CapabilityID == csvRead && req.RowOperation == 0 && r.store.rev != nil && r.store.rev.Delivery == CSVReceived {
			p, rev := r.store.draft.Start.CSV.Pin, r.store.rev
			return liveResponse(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "version": rev.OwnerVersion, "lockVersion": rev.OwnerVersion, "basisHash": rev.BasisHash, "revision": rev.Revision, "state": "BLOCKED", "meaningReview": CSVMeaningProgress{4, 0, false}, "receiptRef": uuid.NewString(), "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		}
		if req.RowOperation == orchestration.RowPropose && r.proposals > 0 {
			return liveResponse(csvObject{"practiceRef": r.store.draft.Start.CSV.Pin.PracticeRef, "state": "VERIFYING", "version": r.store.rev.OwnerVersion + 1, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		}
		if req.RowOperation == orchestration.RowRead {
			return orchestration.GatewayResponse{Status: 502, Body: []byte(`{"code":"CODELIST_RESPONSE_INVALID","summaryOrdinal":1}`)}, nil
		}
		return send(req)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal(err)
	}
	for range 60 {
		if rev := r.store.rev; rev != nil {
			if rev.State == "BLOCKED" {
				if !slices.Equal(rev.UnrecognizedColumns, []int{3}) || !rev.Due.IsZero() || rev.ReviewURL != "" {
					t.Fatal("wrong isolation", rev.UnrecognizedColumns)
				}
				again := *r.cmd
				again.CommandKey, again.ExpectedRevision = uuid.NewString(), r.store.draft.Revision
				if _, err := r.step(&again); err != nil {
					t.Fatal("next plan", err)
				}
				for n := 0; r.store.rev.CommandKey != again.CommandKey; n++ {
					if _, err := r.step(nil); err != nil || n > 60 {
						t.Fatal("no progress", n, err, r.store.rev.State)
					}
				}
				if got := r.store.rev; len(got.VocabularyMisses) != 1 || !got.HasProposals() {
					t.Fatal("lost other proposal")
				}
				return
			}
			rev.Due = time.Time{}
		}
		if _, err := r.step(nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("no local isolation")
}

func TestVocabularyLimits780(t *testing.T) {
	d, items, reading := vocabularyReview(t, 3, -2)
	first, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, reason := range []string{"ORIGINAL_LIMIT", "DISTINCT_LIMIT", "EVIDENCE_LIMIT", "PAGE_LIMIT", "DATE_NOT_RECOGNIZED", "CODELIST_COVERAGE"} {
		refusal := vocabularyAbstained(t, first, items[3].Name, reason)
		next, err := BuildCSV(d, items, reading, refusal)
		if err != nil || len(next.VocabularyMisses) != 1 || !next.proposedFields()[items[2].Name] || next.proposedFields()[items[3].Name] {
			t.Error(reason, err)
		}
	}
}
