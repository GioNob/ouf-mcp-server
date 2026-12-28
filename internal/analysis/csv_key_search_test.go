package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// keyRun is a table whose first searches have ended. The owner proposes, for
// each title, the listed paths. A fault answers one search of the key instead.
type keyRun struct {
	pipelineStore
	c       Coordinator
	i       orchestration.Identity
	t       *testing.T
	asked   []string
	paths   map[string][][]string
	refused map[string]bool // Properties that Semantic does not confirm.
	fault   func() (orchestration.GatewayResponse, error)
	catalog string // The publication of now, when it is not the one of the draft.
	step    func(CSVReading) error
	advance func() bool
	ctx     func() context.Context
}

func newKeyRun(t *testing.T, count int, paths map[string][][]string) *keyRun {
	t.Helper()
	return newColumnRun(t, count, paths, nil)
}

func newColumnRun(t *testing.T, count int, paths map[string][][]string, generic map[string]string) *keyRun {
	t.Helper()
	c, store, i, ctx, b := columnRun(t, count)
	store.draft.Start.CSV.MeaningReview = true
	store.draft.Start.CSV.Pin.AccessPolicyRef = testPolicy
	r := &keyRun{pipelineStore: store, c: c, i: i, t: t, paths: paths, refused: map[string]bool{}}
	set := store.draft.Start.CSV.Pin.Catalog.PublicationSetID
	active := map[string]PublishedMatch{}
	pub := func(iri string) PublishedMatch {
		if _, ok := active[iri]; !ok {
			active[iri] = PublishedMatch{SemanticID: iri, RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: set}
		}
		return active[iri]
	}
	for _, list := range paths {
		for _, path := range list {
			for _, iri := range path {
				pub(iri)
			}
		}
	}
	root := store.draft.RowClass.ClassRef
	for _, id := range generic {
		pub(id)
	}
	class := PublishedMatch{SemanticID: root, RevisionID: uuid.NewString(), SemanticVersion: "1", PublicationSetID: set}
	active[root] = class
	store.draft.RowClass.Candidates = []TableClassCandidate{{ClassRef: root, Publication: &class, Published: publicationJSON(class), Definition: json.RawMessage(`{"text":"Oggetto della riga"}`)}}
	b.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		if req.RowOperation == orchestration.RowPin {
			pin := store.draft.Start.CSV.Pin
			if r.catalog != "" {
				pin.Catalog.PublicationSetID = r.catalog
			}
			return liveResponse(pin), nil
		}
		if req.CapabilityID == "ouf.semantic.search" {
			args := previewObject(req.Arguments)
			q, _ := args["q"].(string)
			if id := generic[q]; id != "" && args["domain"] == root {
				return liveResponse([]csvCatalogTerm{testCSVTermDetail(active[id], "PROPERTY", q)}), nil
			}
			return liveResponse([]csvCatalogTerm{}), nil
		}
		if req.CapabilityID != "ouf.semantic.search.batch" {
			var in TableAssessInput
			if err := json.Unmarshal(req.Arguments, &in); err != nil {
				return orchestration.GatewayResponse{}, err
			}
			path := in.Target.Path
			last := path[len(path)-1]
			a := liveAssessment(root, last, active)
			for k, link := range path[:len(path)-1] {
				h := liveAssessment("urn:test:Place"+string(rune('A'+k)), link, active)
				h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
				a.Terms = slices.Insert(a.Terms, len(a.Terms)-1, h.Terms[1], h.Terms[0])
			}
			// A linked hit alone does not establish a direct domain.
			known := false
			for _, id := range generic {
				known = known || len(path) == 1 && last == id
			}
			for _, paths := range r.paths {
				known = known || slices.ContainsFunc(paths, func(p []string) bool { return slices.Equal(p, path) })
			}
			if r.refused[last] || !known {
				a.Verdict = "INCOMPATIBLE"
			}
			return liveResponse(a), nil
		}
		var q columnRequest
		if err := json.Unmarshal(req.Arguments, &q); err != nil {
			return orchestration.GatewayResponse{}, err
		}
		rows := make([]columnResult, len(q.Intents))
		for n, in := range q.Intents {
			r.asked = append(r.asked, in.Title)
			rows[n] = columnResult{ID: in.ID, Complete: true, State: "NONE", Hits: []columnHit{}}
			for k, path := range r.paths[in.Title] {
				p := pub(path[len(path)-1])
				rows[n].State = "PROPOSALS"
				label, reasons := "Proposta", []string{"PROPERTY_LABEL", "TYPE_COMPATIBLE"}
				if generic != nil {
					switch p.SemanticID {
					case generic["nome"]:
						label, reasons = "nome", []string{"CLASS_LABEL", "GENERIC_NAME"}
					case "urn:atlas:identifier":
						label, reasons = "identificativo generico", []string{"CLASS_LABEL", "GENERIC_IDENTIFIER"}
					}
					if len(path) > 1 {
						label = "calcolo → sorgente → fornitore → " + label
					}
				}
				rows[n].Hits = append(rows[n].Hits, columnHit{SemanticID: p.SemanticID, Revision: p.RevisionID, Version: "1", Path: path, Score: 100 - k, Label: label, Reasons: reasons, Reader: textReader})
			}
		}
		if r.fault != nil {
			return r.fault()
		}
		return columnReply(q, rows), nil
	}
	r.ctx = func() context.Context { return ctx }
	r.advance = func() bool {
		t.Helper()
		if _, err := c.AdvanceCSVSearch(ctx, i, "sum", store.draft); err != nil {
			t.Fatal(err)
		}
		r.restart()
		return store.draft.RowClass.Pipeline.planPending(store.items)
	}
	r.step = func(reading CSVReading) error {
		t.Helper()
		cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: store.draft.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
		_, err := c.CSVStep(ctx, i, store.draft.Start, cmd)
		r.restart()
		return err
	}
	r.search()
	r.asked = nil
	return r
}

func (r *keyRun) restart() {
	r.draft.RowClass.Pipeline = restartPipeline(r.t, r.draft.RowClass.Pipeline)
}

func (r *keyRun) search() {
	r.t.Helper()
	for range 40 {
		if !r.advance() {
			return
		}
	}
	r.t.Fatal("search without an end", r.asked)
}

func (r *keyRun) reading(columns ...int) CSVReading {
	out := CSVReading{Grain: "Una riga per oggetto", Reason: "La chiave distingue le righe."}
	for _, n := range columns {
		out.Key = append(out.Key, r.items[n].Name)
	}
	return out
}

// offers is what the card would show for a plan.
func (r *keyRun) offers(reading CSVReading) ([]meaningColumn, error) {
	plan, err := r.draft.prepareMeanings(r.items, reading, nil, true)
	return plan.offers.Columns, err
}

func offeredIRI(col meaningColumn) string {
	if len(col.Options) == 0 {
		return ""
	}
	iri, _ := propertyTarget(previewObject(col.Options[0].Leaf))["propertyIri"].(string)
	return iri
}

const (
	keyCode  = "urn:test:code"
	keyOther = "urn:test:number"
	keyValue = "urn:test:name"
	keyLink  = "urn:test:in"
)

// The key has no proposal: OUF searches it once more by what it is for, before
// the card, and the agent does not lose any attempt.
func TestKeyWithoutProposalsIsSearchedOnce(t *testing.T) {
	for name, first := range map[string][][]string{
		"nothing found":        nil,
		"only a linked object": {{keyLink, keyValue}}, // A key describes the row itself.
	} {
		t.Run(name, func(t *testing.T) {
			r := newKeyRun(t, 4, map[string][][]string{"c3": first, keyIntent: {{keyCode}}})
			others := Digest([]any{r.draft.RowClass.Pipeline.Columns[0], r.items[0], r.draft.RowClass.Pipeline.Columns[1], r.items[1]})
			work := Digest(r.items[3].Search)
			if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
				t.Fatal("the key is not searched", err)
			}
			if !r.draft.RowClass.Pipeline.planPending(r.items) || len(r.asked) != 0 {
				t.Fatal("the command searched", r.asked)
			}
			r.search()
			if !slices.Equal(r.asked, []string{keyIntent}) {
				t.Fatal(r.asked)
			}
			if s := r.draft.RowClass.Pipeline.Columns[3]; s.Asked != 0 || Digest(r.items[3].Search) != work {
				t.Fatal("the attempts of the agent were consumed", s.Asked, r.items[3].Search)
			}
			if Digest([]any{r.draft.RowClass.Pipeline.Columns[0], r.items[0], r.draft.RowClass.Pipeline.Columns[1], r.items[1]}) != others {
				t.Fatal("other columns changed")
			}
			columns, err := r.offers(r.reading(3))
			if err != nil || offeredIRI(columns[3]) != keyCode {
				t.Fatal("the key has no proposal", err)
			}
			// The person reads which words found it, not that the title did.
			o := columns[3].Options[0]
			if !strings.HasPrefix(o.Definition, "Trovato cercando «"+keyIntent+"».") || !slices.Equal(o.Reasons, []string{"TYPE_COMPATIBLE"}) {
				t.Fatal(o.Definition, o.Reasons)
			}
			var key *CSVKeyPropertyError
			if err := r.step(r.reading(3)); errors.Is(err, ErrCSVKeySearch) || errors.As(err, &key) {
				t.Fatal("the plan does not go on", err)
			}
			if len(r.asked) != 1 {
				t.Fatal("searched again", r.asked)
			}
		})
	}
}

// Nothing is found: the refusal of before comes back, and no search repeats.
func TestKeySearchIsNeverRepeated(t *testing.T) {
	for name, found := range map[string][][]string{"nothing": nil, "refused": {{keyCode}}} {
		t.Run(name, func(t *testing.T) {
			r := newKeyRun(t, 4, map[string][][]string{keyIntent: found})
			r.refused[keyCode] = true
			if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
				t.Fatal(err)
			}
			r.search()
			for range 3 {
				var key *CSVKeyPropertyError
				if err := r.step(r.reading(3)); !errors.As(err, &key) || key.Ordinal != 3 || key.Cause != nil {
					t.Fatal("no answer for the agent", err)
				} else if key.Intent == "" || key.Intent == keyIntent {
					t.Fatal("the agent is told to repeat the search", key.Intent)
				}
				r.search()
			}
			if len(r.asked) != 1 || r.items[3].Disposition.Kind != "OPEN" || r.items[3].Disposition.ReasonCode == CSVLocalMiss {
				t.Fatal(r.asked, r.items[3].Disposition)
			}
			// Other words from the agent prevail, and do not open another one.
			r.paths["matricola"] = nil
			answerWords(t, r.pipelineStore, map[int]string{3: "matricola"})
			r.search()
			var key *CSVKeyPropertyError
			if err := r.step(r.reading(3)); !errors.As(err, &key) || !slices.Equal(r.asked, []string{keyIntent, "matricola"}) {
				t.Fatal(err, r.asked)
			}
		})
	}
}

// The agent may still ask for the same words: the answer is already known.
func TestKeySearchAnswersTheSameWords(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{"c3": {{keyLink, keyValue}}, keyIntent: {{keyCode}}})
	if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	r.search()
	if out := answerWords(t, r.pipelineStore, map[int]string{3: keyIntent}); out[0].Status != "RECORDED" {
		t.Fatal(out)
	}
	r.search()
	if len(r.asked) != 1 {
		t.Fatal("searched again", r.asked)
	}
	for _, key := range []int{3, 0} {
		columns, _ := r.offers(r.reading(key))
		if len(columns[3].Options) != 1 || offeredIRI(columns[3]) != keyCode {
			t.Fatal(key, columns[3])
		}
	}
}

// Every column of the key is searched, and two of them never share a property.
func TestCompoundKeyIsSearchedByColumn(t *testing.T) {
	r := newKeyRun(t, 5, map[string][][]string{"c4": {{keyValue}}, keyIntent: {{keyCode}, {keyOther}}})
	if err := r.step(r.reading(0, 3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	r.search()
	if !slices.Equal(r.asked, []string{keyIntent, keyIntent}) {
		t.Fatal(r.asked)
	}
	columns, err := r.offers(r.reading(0, 3))
	if err != nil || offeredIRI(columns[0]) != keyCode || offeredIRI(columns[3]) != keyOther || len(columns[0].Options) != 1 || len(columns[3].Options) != 1 {
		t.Fatal(err, columns)
	}
	// Only the column without proposals is searched when the other has one.
	r.asked = nil
	if err := r.step(r.reading(1, 4)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	r.search()
	if columns, err = r.offers(r.reading(1, 4)); err != nil || len(r.asked) != 1 || offeredIRI(columns[4]) != keyValue || offeredIRI(columns[1]) != keyCode {
		t.Fatal(err, r.asked)
	}
	// Outside the key, a column shows only what its own title had found.
	if len(columns[0].Options)+len(columns[3].Options) != 0 {
		t.Fatal("a value received the proposals of a key")
	}
}

// A restart in the middle and the faults of the owner are waits.
func TestKeySearchWaitsAndResumes(t *testing.T) {
	answers := map[string]orchestration.GatewayResponse{
		"429": {Status: 429, RetryAfter: "1800", Problem: &orchestration.Problem{Status: 429, Code: "RATE_LIMITED"}},
		"500": {Status: 500, Problem: &orchestration.Problem{Status: 500}},
		"503": {Status: 503, RetryAfter: "not a number", Problem: &orchestration.Problem{Status: 503}},
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
			r.fault = func() (orchestration.GatewayResponse, error) { return answer, nil }
			if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
				t.Fatal(err)
			}
			for n := range 4 {
				if !r.advance() {
					t.Fatal("closed by a fault")
				}
				p := r.draft.RowClass.Pipeline
				if p.Retry.Stop != "" || !p.Retry.Due.After(time.Now()) || len(r.asked) != n+1 {
					t.Fatal("no wait", p.Retry, r.asked)
				}
				// Nothing is asked before the time, and no plan passes meanwhile.
				if r.advance(); len(r.asked) != n+1 {
					t.Fatal("early search")
				}
				if err := r.step(r.reading(3)); !errors.Is(err, ErrConflict) {
					t.Fatal(err)
				}
				r.draft.RowClass.Pipeline.Retry.Due = time.Time{}
			}
			r.fault, r.asked = nil, nil
			r.search()
			columns, err := r.offers(r.reading(3))
			if err != nil || len(r.asked) != 1 || offeredIRI(columns[3]) != keyCode {
				t.Fatal("not resumed", err, r.asked)
			}
		})
	}
}

// A new catalog may hold what the previous one missed.
func TestKeySearchIsOncePerCatalog(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{})
	if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	r.search()
	r.draft.RowClass = TableRowClass{ClassRef: r.draft.RowClass.ClassRef}
	r.search()
	r.asked = nil
	if err := r.step(r.reading(3)); !errors.Is(err, ErrCSVKeySearch) {
		t.Fatal(err)
	}
	if r.search(); !slices.Equal(r.asked, []string{keyIntent}) {
		t.Fatal(r.asked)
	}
}

// What the person left out stays out, and a title that already says it is an
// identifier has nothing more to ask.
func TestKeySearchLeavesDecidedColumns(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{keyIntent: {{keyCode}}})
	r.items[3].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Esclusa"}
	delete(r.draft.RowClass.Pipeline.Columns, 3)
	if err := r.step(r.reading(3)); err == nil || errors.Is(err, ErrCSVKeySearch) {
		t.Fatal("excluded column searched", err)
	}
	r.items[0].Search.Intent = "Identificativo"
	if err := r.step(r.reading(0)); err == nil || errors.Is(err, ErrCSVKeySearch) {
		t.Fatal("same words", err)
	}
	if r.draft.RowClass.Pipeline.Pending() {
		t.Fatal("search left open")
	}
}

// A correction sends back one part of the key: the others keep the property
// that the card already shows, and the searched part cannot take it.
func TestKeyPartsKeepTheirProperty(t *testing.T) {
	r := newKeyRun(t, 4, map[string][][]string{"c3": {{keyCode}, {keyOther}}})
	for owner, want := range map[int]string{0: keyOther, 3: keyCode} {
		choices, _, err := r.draft.meaningChoices(r.items[3], true, map[string]int{keyCode: owner})
		if err != nil || len(choices) != 1 || choices[0].Preferred.TermRef != want {
			t.Fatal(owner, choices, err)
		}
	}
	choices, _, err := r.draft.meaningChoices(r.items[3], true, map[string]int{keyOther: 3})
	if err != nil || choices[0].Preferred.TermRef != keyOther {
		t.Fatal(choices, err)
	}
	columns, err := r.offers(r.reading(3))
	if err != nil {
		t.Fatal(err)
	}
	card := &CSVRevision{MeaningOffers: &CSVMeaningOffers{Columns: columns}}
	if kept := (&CSVReviewScope{ordinals: map[int]bool{0: true}}).keptKeys(card); len(kept) != 1 || kept[keyCode] != 3 {
		t.Fatal(kept)
	}
	if kept := (&CSVReviewScope{ordinals: map[int]bool{3: true}}).keptKeys(card); len(kept) != 0 {
		t.Fatal(kept)
	}
}
