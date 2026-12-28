package kernel

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/uuid"
)

// wordingFixture is a draft whose meaning search has ended. Columns named in
// found have a proposal, the others have none.
func wordingFixture(t *testing.T, names []string, found ...int) (*workflowServer, context.Context, func() nextstep.Object, *csvStore) {
	t.Helper()
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "true")
	s, ctx, i, store := csvSearchFixture(t)
	s.summaryLimits.BatchMaxResultBytes = analysis.BatchMaxResultBytes
	b := store.draft.Start.CSV
	b.MeaningReview, b.ColumnMeaningRule = true, "D187-v1"
	hits := map[int]bool{}
	for _, n := range found {
		hits[n] = true
	}
	columns := map[string]any{}
	for n, name := range names {
		item := analysis.TableReviewItem{Ordinal: n, Name: name, Search: analysis.TableWorkState{PublishedSearch: true, SearchedIntents: []string{name}},
			Disposition: analysis.TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE", Reason: "Nessuna corrispondenza trovata"}}
		s := map[string]any{"Intent": name, "Stage": 8, "Reached": 4, "Batch": map[string]any{"ID": fmt.Sprint(n)}}
		if hits[n] {
			s["Fits"] = []any{map[string]any{"Label": "Trovata"}}
			item.Disposition = analysis.TableDisposition{Kind: "CANDIDATE", ReasonCode: analysis.CSVMeaningRequired}
		}
		columns[fmt.Sprint(n)] = s
		store.items = append(store.items, item)
	}
	raw, _ := json.Marshal(map[string]any{"Root": "urn:class", "Version": b.Pin.SearchVersion(), "Stage": 8, "Columns": columns})
	if err := json.Unmarshal(raw, &store.draft.RowClass.Pipeline); err != nil {
		t.Fatal(err)
	}
	store.draft.RowClass.Candidates = []analysis.TableClassCandidate{{ClassRef: "urn:class", Definition: json.RawMessage(`{"text":"Struttura ricettiva"}`)}}
	read := func() nextstep.Object {
		t.Helper()
		result := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, i, store.draft.AnalysisID, tableDraftView, "")
		body := result.StructuredContent.(nextstep.Object)
		body["next"] = result.Meta[batchNextMeta]
		result.Meta = nil
		result = s.finalizeBatch("source.analysis.read", result)
		wire, _ := json.Marshal(result)
		if result.IsError || len(wire) > s.batchPageBytes() {
			t.Fatal(len(wire), string(wire))
		}
		return checkNext(t, nextContract(t), result)
	}
	return s, ctx, read, store
}

func wordingOption(next nextstep.Object) (nextstep.Object, []any) {
	options, _ := next["alternatives"].([]any)
	for _, raw := range options {
		option := raw.(nextstep.Object)
		args, _ := option["arguments"].(nextstep.Object)
		if changes, ok := args["decisions"].([]any); ok {
			return option, changes
		}
	}
	return nil, nil
}

func TestCSVOtherWordsBeforeTheCard(t *testing.T) {
	s, _, read, _ := wordingFixture(t, []string{"codice", "posti_letto", "data_apertura"}, 0)
	next := read()
	option, changes := wordingOption(next)
	if option == nil || option["action"] != "CALL_TOOL" || option["tool"] != "source.analysis.decide" || len(changes) != 2 {
		t.Fatal("the chatbot is not asked for other words", next)
	}
	for n, want := range []string{"posti_letto", "data_apertura"} {
		change := changes[n].(nextstep.Object)
		if change["ordinal"] != float64(n+1) || change["action"] != "REFORMULATE" || change["intent"] != want {
			t.Fatal(change)
		}
		change["intent"] = "altre parole"
	}
	if !s.valid("source.analysis.decide", option["arguments"].(nextstep.Object)) {
		t.Fatal("offered command refused")
	}
	msg := option["userMessage"].(string)
	if utf8.RuneCountInString(msg) > 400 || !strings.Contains(msg, "senza chiedere") {
		t.Fatal(msg)
	}
	// There is always a way on without other words.
	options := next["alternatives"].([]any)
	plan := options[len(options)-1].(nextstep.Object)["arguments"].(nextstep.Object)
	if len(options) != 2 || plan["rowAction"] != "PROPOSE" || plan["commandKey"] == nil {
		t.Fatal(options)
	}
	raw, _ := json.MarshalIndent(next, "", " ")
	t.Log(string(raw))
}

func TestCSVOtherWordsNotNeeded(t *testing.T) {
	_, _, read, _ := wordingFixture(t, []string{"codice", "nome"}, 0, 1)
	if next := read(); next["reasonCode"] != "CSV_PLAN_REQUIRED" {
		t.Fatal("one more step", next)
	}
}

func TestCSVOtherWordsManyColumns(t *testing.T) {
	names := make([]string, 60)
	for n := range names {
		names[n] = fmt.Sprintf("colonna_numero_%02d", n)
	}
	s, _, read, _ := wordingFixture(t, names)
	next := read()
	option, changes := wordingOption(next)
	if len(changes) != 60 || !s.valid("source.analysis.decide", option["arguments"].(nextstep.Object)) {
		t.Fatal("columns in one command", len(changes))
	}
	if msg := next["userMessage"].(string); utf8.RuneCountInString(msg) > 400 || !strings.Contains(msg, "altre 57") {
		t.Fatal(msg)
	}
	// A narrow page asks for fewer columns, never for none.
	s.summaryLimits.BatchMaxResultBytes = 4096
	if _, changes = wordingOption(read()); len(changes) < 8 || len(changes) >= 60 {
		t.Fatal("narrow page", len(changes))
	}
}

type wideReceipt struct {
	*csvStore
	outcomes []analysis.TableChangeOutcome
}

func (s wideReceipt) ApplyTableCommand(_ context.Context, _ analysis.Scope, id, _, _ string, cmd analysis.TableCommand, _ time.Time) (analysis.TableReceipt, error) {
	if len(cmd.Changes) != len(s.outcomes) {
		return analysis.TableReceipt{}, analysis.ErrInvalid
	}
	s.draft.Revision++
	return analysis.TableReceipt{AnalysisID: id, ReviewID: s.draft.ReviewID, Revision: s.draft.Revision, Phase: "DRAFT", Outcomes: s.outcomes}, nil
}

// A recorded command always has an answer, even when no word is usable.
func TestCSVOtherWordsWideReceipt(t *testing.T) {
	names := make([]string, 60)
	for n := range names {
		names[n] = fmt.Sprintf("colonna_numero_%02d", n)
	}
	s, ctx, read, store := wordingFixture(t, names)
	ref := uuid.NewString()
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: ref, AnalysisID: store.draft.AnalysisID})
	store.start.CSV = store.draft.Start.CSV
	store.start.Mandate = analysis.BatchMandate{StartRef: ref, Ref: view.Ref, State: view.State, Version: view.Version, Generation: view.Generation, Binding: view.MandateBinding}
	option, _ := wordingOption(read())
	args := option["arguments"].(nextstep.Object)
	store.draft.Start = store.start
	ctx = analysis.WithBatchMandateGateway(ctx, pathMandate{store: store})
	raw, _ := json.Marshal(args)
	if !validBatchDecisionEnvelope(args, raw) {
		t.Fatal("wide command")
	}
	wide := wideReceipt{csvStore: store}
	for n := range names {
		wide.outcomes = append(wide.outcomes, analysis.TableChangeOutcome{Ordinal: n, Status: "REJECTED", ReasonCode: "CSV_SEARCH_REPEATED", SearchedIntents: []string{names[n]}})
	}
	i := ctx.Value(identityKey{}).(requestIdentity).Identity
	for _, limit := range []int{4096, analysis.BatchMaxResultBytes} {
		s.summaryLimits.BatchMaxResultBytes = limit
		result := s.tableDecide(ctx, analysis.Coordinator{Store: wide}, i, store.start, args, raw)
		body := result.StructuredContent.(nextstep.Object)
		if all, _ := body["decisions"].([]analysis.TableChangeOutcome); limit > 4096 && len(all) != 60 || limit == 4096 && all != nil {
			t.Fatal(limit, len(all))
		}
		body["next"] = result.Meta[batchNextMeta]
		result.Meta = nil
		result = s.finalizeBatch("source.analysis.decide", result)
		wire, _ := json.Marshal(result)
		if result.IsError || len(wire) > limit || checkNext(t, nextContract(t), result)["tool"] != "source.analysis.read" {
			t.Fatal(len(wire), string(wire))
		}
	}
	// The wider limit is for other words only, and only in a meaning review.
	changes := args["decisions"].([]any)
	first := changes[0]
	changes[0] = nextstep.Object{"ordinal": 0.0, "action": "EXCLUDE", "reason": "No"}
	raw, _ = json.Marshal(args)
	if validBatchDecisionEnvelope(args, raw) {
		t.Fatal("mixed command")
	}
	changes[0] = first
	raw, _ = json.Marshal(args)
	t.Setenv("OUF_MCP_CSV_MEANING_REVIEW_ENABLED", "false")
	if validBatchDecisionEnvelope(args, raw) {
		t.Fatal("ordinary review")
	}
}

// The chat hears why a proposal cannot be used and what comes next, both
// before the last search and before the card.
func TestCSVRefusedProposalIsExplained(t *testing.T) {
	const cause = "Nella colonna «data_apertura» non posso usare la proposta trovata: «Data di apertura» usa un tipo di dato che OUF non sa ancora verificare."
	_, _, read, store := wordingFixture(t, []string{"codice", "data_apertura", "altra"}, 0, 2)
	s := store.draft.RowClass.Pipeline.Columns[1]
	s.Refused = &analysis.ColumnRefusal{Label: "Data di apertura", Code: "DATATYPE_RANGE_UNSUPPORTED"}
	store.items[1].Disposition.Reason = s.Refused.Text()
	next := read()
	if msg := guidedBody(t, next["userMessage"].(string)); next["reasonCode"] != nextstep.CSVOtherWords || !strings.HasSuffix(next["userMessage"].(string), "Adesso: aspetta, ti scrivo io qui") || msg != cause+" Cerco ancora con altre parole, poi preparo la scheda. Non devi fare nulla." {
		t.Fatal(next["reasonCode"], msg)
	}
	s.Asked = 1
	if next = read(); next["reasonCode"] != nextstep.CSVOtherWords {
		t.Fatal("no second round", next["reasonCode"])
	}
	s.Asked = 2
	next = read()
	if msg := guidedBody(t, next["userMessage"].(string)); next["reasonCode"] != "CSV_PLAN_REQUIRED" || msg != cause+" Preparo la scheda: lì decidi tu che cosa farne. Nella pagina protetta, prima di approvare, puoi escludere le righe che non sono dati, per esempio un totale." {
		t.Fatal(next["reasonCode"], msg)
	}
	long := strings.Repeat("Proprietà ", 40)
	names := make([]string, 60)
	for n := range names {
		names[n] = strings.Repeat("colonna", 5) + fmt.Sprint(n)
	}
	_, _, read, store = wordingFixture(t, names)
	for n, s := range store.draft.RowClass.Pipeline.Columns {
		s.Refused = &analysis.ColumnRefusal{Label: string([]rune(long)[:80]), Code: "RANGE_TYPE_INCOMPATIBLE"}
		store.items[n].Disposition.Reason = s.Refused.Text()
	}
	if msg := read()["userMessage"].(string); utf8.RuneCountInString(msg) > 400 || !strings.Contains(msg, "altre 59 colonne") {
		t.Fatal(utf8.RuneCountInString(msg), msg)
	}
}

// A plan whose key is searched once more gets a wait, never an error: the
// agent reads the draft and OUF goes on with the plan.
func TestCSVKeySearchIsAWait(t *testing.T) {
	s, ctx, _, store := wordingFixture(t, []string{"codice", "nome"}, 1)
	p := store.draft.RowClass.Pipeline
	p.Stage, p.Columns[0].Stage = 4, 4
	p.Retry.Due, p.Retry.Deadline = time.Now(), time.Now().Add(time.Hour)
	id := ctx.Value(identityKey{}).(requestIdentity).Identity
	result := s.csvKeySearch(ctx, analysis.Coordinator{Store: store}, id, store.draft.AnalysisID)
	body := result.StructuredContent.(nextstep.Object)
	body["next"] = result.Meta[batchNextMeta]
	result.Meta = nil
	result = s.finalizeBatch("source.analysis.decide", result)
	next := checkNext(t, nextContract(t), result)
	args, _ := next["arguments"].(nextstep.Object)
	if result.IsError || next["reasonCode"] != analysis.CSVMeaningLookup || next["tool"] != "source.analysis.read" || args["view"] != tableDraftView {
		t.Fatal(next)
	}
	// The search ends between the command and its repetition.
	p.Stage, p.Columns[0].Stage = 8, 8
	result = s.csvKeySearch(ctx, analysis.Coordinator{Store: store}, id, store.draft.AnalysisID)
	next, _ = result.Meta[batchNextMeta].(nextstep.Object)
	if next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" {
		t.Fatal(next)
	}
}

// savedMeanings keeps the draft as the store does.
type savedMeanings struct{ *csvStore }

func (s savedMeanings) SaveCSVMeanings(_ context.Context, _ analysis.Scope, _ string, d analysis.TableDraft, _ []int) error {
	if d.Revision != s.draft.Revision {
		return analysis.ErrConflict
	}
	s.draft.RowClass = d.RowClass
	s.draft.Revision++
	return nil
}

func (s savedMeanings) DropCSVPlan(_ context.Context, _ analysis.Scope, _ string, plan analysis.CSVPlanRef) error {
	if s.draft.HasCSVPlan(plan) {
		s.draft.DropCSVPlan()
	}
	return nil
}

// While the key is searched the agent hears that nothing has to be sent again.
// The read that finds the search ended answers as the plan itself would, once.
func TestCSVKeyPlanIsResumedByTheRead(t *testing.T) {
	s, ctx, _, base := wordingFixture(t, []string{"codice", "nome"}, 1)
	m := analysis.BatchMandate{StartRef: uuid.NewString(), Ref: uuid.NewString(), Generation: 1, Version: 1, State: "ACTIVE"}
	record, _ := json.Marshal(struct {
		analysis.BatchMandateView
		StartRef string
	}{analysis.BatchMandateView{Ref: m.Ref, Generation: 1, Version: 1, AnalysisID: base.draft.AnalysisID, State: "ACTIVE", ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli()}, m.StartRef})
	m.Binding = base64.RawURLEncoding.EncodeToString(record) + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	base.draft.Start.Mandate = m
	store := savedMeanings{base}
	id := ctx.Value(identityKey{}).(requestIdentity).Identity
	raw, _ := json.Marshal(map[string]any{"Command": map[string]any{"analysisId": base.draft.AnalysisID, "rowAction": "PROPOSE", "commandKey": uuid.NewString(), "expectedRevision": base.draft.Revision - 1,
		"csvPlan": map[string]any{"grain": "Una riga per oggetto", "key": []string{"assente"}, "reason": "Chiave"}}, "Received": "a", "Intent": "b", "Columns": []int{0}, "Revision": base.draft.Revision})
	p := base.draft.RowClass.Pipeline
	if err := json.Unmarshal([]byte(`{"Plan":`+string(raw)+`}`), p); err != nil || p.Plan == nil {
		t.Fatal("fixture", err)
	}
	waiting := *p
	waiting.Stage, waiting.Retry.Due, waiting.Retry.Deadline = 4, time.Now(), time.Now().Add(time.Hour)
	d := base.draft
	d.RowClass.Pipeline = &waiting
	if msg, _ := s.engine(ctx).CSVMeaningDecision(d)["userMessage"].(string); !strings.Contains(msg, "non serve ripresentarlo") {
		t.Fatal(msg)
	}
	read := func() (nextstep.Object, nextstep.Object) {
		t.Helper()
		result := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, id, base.draft.AnalysisID, tableDraftView, "")
		next, _ := result.Meta[batchNextMeta].(nextstep.Object)
		return result.StructuredContent.(nextstep.Object), next
	}
	revision := base.draft.Revision
	// The caller has gone: nobody heard the answer, and the plan stays.
	closed, cancel := context.WithCancel(ctx)
	cancel()
	s.readTableMCP(closed, analysis.Coordinator{Store: store}, id, base.draft.AnalysisID, tableDraftView, "")
	if base.draft.RowClass.Pipeline.Plan == nil {
		t.Fatal("the plan was lost with its answer")
	}
	first, _ := read()
	if base.draft.RowClass.Pipeline.Plan != nil || base.draft.Revision != revision || first["columns"] != nil || first["items"] != nil {
		t.Fatal("the plan was not resumed", base.draft.Revision, first)
	}
	if second, next := read(); base.draft.Revision != revision || next["reasonCode"] != nextstep.CSVOtherWords && next["reasonCode"] != "CSV_PLAN_REQUIRED" {
		t.Fatal("resumed twice", second, next)
	}
}
