package nextstep

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

func csvTestEngine(t *testing.T) Engine {
	t.Helper()
	for _, k := range []string{analysis.FileUnitBatchSetting, manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting} {
		t.Setenv(k, "true")
	}
	return Engine{Valid: batchTestEngine(t).Valid, CommandKey: func(string, Object, Object, Object) string { return uuid.NewString() }}
}

func TestCSVCorrectionNextOffersResolvedColumnWithoutOperator(t *testing.T) {
	e := csvTestEngine(t)
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 7, Phase: "DRAFT",
		RowClass: analysis.TableRowClass{ClassRef: "urn:test:Cosa"}, CSVState: "CHANGES_REQUESTED",
		CSVReviewColumns: []analysis.CSVColumnRef{{Ordinal: 5, Name: "nome"}}}
	check := func(next Object) {
		t.Helper()
		if next["actor"] == "OPERATOR" {
			t.Fatal("rinvio all’operatore", next)
		}
		for _, option := range next["alternatives"].([]Object) {
			args, _ := option["arguments"].(Object)
			decisions, _ := args["decisions"].([]Object)
			if len(decisions) > 0 && decisions[0]["action"] == "REFORMULATE" && decisions[0]["ordinal"] == 5 {
				return
			}
		}
		t.Fatal("manca la ricerca per la colonna segnalata", next)
	}
	check(e.CSVDecision(d))
	d.Terms = &analysis.CSVTerms{Stage: "CHANGE", Reason: analysis.CSVTermUnverifiable, Index: 5}
	d.Items = []analysis.TableItem{{Ordinal: 5, Name: "nome", RemainingAttempts: 2, Disposition: analysis.TableDisposition{Kind: "PUBLISHED"}}}
	check(e.CSVTermAlternatives(d))
}

func TestCSVMissingKeyOption(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE"}
	j.Command.Reading.Key = []string{"denominazione", "ordine"}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 3, Terms: j, Items: []analysis.TableItem{{Name: "ordine", Ordinal: 1, RemainingAttempts: 1}}}
	check := func(action string) {
		t.Helper()
		step := e.CSVTermAlternatives(d)
		var local, search bool
		for _, option := range step["alternatives"].([]Object) {
			args := option["arguments"].(Object)
			if changes, ok := args["decisions"].([]Object); ok {
				search = changes[0]["action"] == "REFORMULATE"
			}
			if args["rowAction"] != nil {
				local = true
				if args["rowAction"] != action || args["expectedRevision"] != d.Revision || action == "PROPOSE" && args["csvPlan"] != j.PlanOption {
					t.Fatal(step)
				}
			}
		}
		if !search || local != (action != "") || strings.Contains(step["userMessage"].(string), "senza pubblicarli") != local {
			t.Fatal(step)
		}
	}
	check("")
	plan := j.Command.Reading
	plan.Grain, plan.Reason = "Riga", "Identità"
	plan.Fields = map[string]analysis.CSVField{"ordine": {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
	j.PlanOption = &plan
	check("PROPOSE")
	valid := e.Valid
	e.Valid = func(tool string, args Object) bool { return args["csvPlan"] == nil && valid(tool, args) }
	check(manifest.CSVProposeLocal)
	t.Setenv(manifest.CSVLocalKeySetting, "false")
	check("")
}

func TestCSVOneDecisionForMissingProperties(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE", Command: analysis.CSVCommand{Reading: analysis.CSVReading{Key: []string{"codice"}}}}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 3, Terms: j}
	for n := range 10 {
		d.Items = append(d.Items, analysis.TableItem{Ordinal: n, Name: fmt.Sprintf("colonna con un nome molto lungo %d", n), RemainingAttempts: 3})
	}
	step := e.CSVTermAlternatives(d)
	options := step["alternatives"].([]Object)
	decisions := options[0]["arguments"].(Object)["decisions"].([]Object)
	if len(options) > 4 {
		t.Fatal(step)
	}
	// The message names all and only the columns of the confirmation.
	for _, size := range []int{1, 25, 60, 300, 2000} {
		for _, key := range []string{"codice", "colonna 0 " + strings.Repeat("x", size)} {
			j.Command.Reading.Key = []string{key}
			d := d
			d.Items = nil
			for n := range 10 {
				d.Items = append(d.Items, analysis.TableItem{Ordinal: n, Name: fmt.Sprintf("colonna %d ", n) + strings.Repeat("x", size), RemainingAttempts: 3})
			}
			step := e.CSVTermAlternatives(d)
			msg := step["userMessage"].(string)
			out := map[int]bool{}
			for _, c := range step["alternatives"].([]Object)[0]["arguments"].(Object)["decisions"].([]Object) {
				out[c["ordinal"].(int)] = true
			}
			open := 10
			if key != "codice" {
				open--
			}
			if len(out) == 0 || size == 1 && len(out) != analysis.BatchMaxItems || utf8.RuneCountInString(msg) > 400 || !strings.Contains(msg, fmt.Sprintf("adatta: %d.", open)) || !strings.Contains(msg, fmt.Sprintf("decidere %d.", open-len(out))) {
				t.Fatal(size, len(out), utf8.RuneCountInString(msg), msg)
			}
			list := msg[strings.Index(msg, "lasciare fuori"):]
			for n, item := range d.Items {
				if named := strings.Contains(list, "«"+item.Name+"»") || strings.Contains(list, fmt.Sprintf("(colonna %d)", n+1)); named != out[n] {
					t.Fatal(size, "column", n, "named", named, "excluded", out[n], msg)
				}
			}
		}
	}
	for n, c := range decisions {
		if c["ordinal"] != n || c["action"] != "EXCLUDE" || c["reason"] == "" {
			t.Fatal("silent exclusion", c)
		}
	}
	if args := options[1]["arguments"].(Object)["decisions"].([]Object); args[0]["action"] != "REFORMULATE" {
		t.Fatal("search promised but not offered", options[1])
	}
}

func TestCSVPlanCorrections(t *testing.T) {
	e := csvTestEngine(t)
	cmd := analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 3}
	step := e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVKeyExcluded, Excluded: true, Column: "codice", Ordinal: 4, ReviewID: uuid.NewString(), Intent: "identificativo"}, true)
	c := step["alternatives"].([]Object)[0]["arguments"].(Object)["decisions"].([]Object)[0]
	if step["reasonCode"] != "CSV_KEY_EXCLUDED" || c["action"] != "REFORMULATE" || c["ordinal"] != 4 || !strings.Contains(step["userMessage"].(string), "«codice»") {
		t.Fatal(step)
	}
	step = e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrRecordPropertyRequired, Excluded: true, Column: "codice", Ordinal: 4, ReviewID: uuid.NewString(), Intent: "identificativo"}, false)
	option := step["alternatives"].([]Object)[0]
	if option["tool"] != "source.analysis.decide" || !strings.Contains(step["userMessage"].(string), "descriva") {
		t.Fatal("missing property search", step)
	}
	step = e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVPropertyRepeated, ReviewID: uuid.NewString(), Repeated: []analysis.CSVColumnRef{{Ordinal: 2, Name: "tel"}, {Ordinal: 5, Name: "fax"}}}, true)
	options := step["alternatives"].([]Object)
	if step["reasonCode"] != "CSV_PROPERTY_REPEATED" || len(options) != 2 || !strings.Contains(step["userMessage"].(string), "«tel», «fax»") {
		t.Fatal(step)
	}
	for n, action := range []string{"EXCLUDE", "REFORMULATE"} {
		if c := options[n]["arguments"].(Object)["decisions"].([]Object)[0]; c["action"] != action || c["ordinal"] != 5 || c["intent"] != nil {
			t.Fatal(c)
		}
	}
	for _, cause := range []error{analysis.ErrCSVPropertyType, analysis.ErrCSVPropertyRule, analysis.ErrCSVPropertyAccess} {
		step = e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: cause, ReviewID: uuid.NewString(), Repeated: []analysis.CSVColumnRef{{Name: "titolo", Node: "record"}, {Name: "serie", Node: "raccolta", Ordinal: 1}}}, false)
		msg := step["userMessage"].(string)
		if step["reasonCode"] != cause.Error() || !strings.Contains(msg, "riga") || !strings.Contains(msg, "raccolta") || !strings.Contains(msg, CSVCorrection(cause.Error())) {
			t.Error(step)
		}
	}
}

// A linked object without a usable key: the same plan with separate objects.
func TestCSVLinkedObjectDecisions(t *testing.T) {
	e := csvTestEngine(t)
	cmd := analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 3}
	plan := &analysis.CSVReading{Grain: "Riga", Reason: "Codice", Key: []string{"codice"}}
	key := &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVNodeKey, NodeColumns: []analysis.CSVColumnRef{{Ordinal: 2, Name: strings.Repeat("via", 40)}, {Ordinal: 3, Name: strings.Repeat("civico", 40)}}, NodePlan: plan}
	for _, omit := range []bool{false, true} {
		key.OmitOther = omit
		step := e.CSVKeyDecision(cmd, key, omit)
		options := step["alternatives"].([]Object)
		args := options[0]["arguments"].(Object)
		if msg := step["userMessage"].(string); step["reasonCode"] != "CSV_NODE_KEY_NOT_UNIQUE" || len(options) != 1 || !strings.Contains(msg, "«viavia") || utf8.RuneCountInString(msg) > 400 {
			t.Fatal(utf8.RuneCountInString(msg), step)
		}
		if args["rowAction"] != "PROPOSE" || args["commandKey"] == nil || (args["csvPlan"] == nil) != omit || omit != (options[0]["action"] == "WAIT_FOR_HUMAN") {
			t.Fatal(options)
		}
	}

	key.Cause = analysis.ErrCSVNodeEvidence
	for _, omit := range []bool{false, true} {
		key.OmitOther = omit
		step := e.CSVKeyDecision(cmd, key, omit)
		option := step["alternatives"].([]Object)[0]
		args := option["arguments"].(Object)
		if step["reasonCode"] != "CSV_NODE_EVIDENCE_INVALID" || !strings.Contains(step["userMessage"].(string), "evidenceRefs") || args["commandKey"] == nil || (args["csvPlan"] == nil) != omit || !strings.Contains(option["userMessage"].(string), "file") {
			t.Fatal(step)
		}
	}

	// A column without a property can also describe another object.
	d := analysis.TableDraft{AnalysisID: cmd.AnalysisID, ReviewID: uuid.NewString(), Revision: 3, Terms: &analysis.CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE"}, Items: []analysis.TableItem{{Ordinal: 2, Name: "via"}}}
	step := e.CSVTermAlternatives(d)
	options := step["alternatives"].([]Object)
	example := options[len(options)-1]["userMessage"].(string)
	if !strings.Contains(step["userMessage"].(string), "«via»") || !strings.Contains(step["userMessage"].(string), "oggetto collegato") || !strings.Contains(example, "quale oggetto descrive la colonna") || strings.Contains(example, "csvPlan") || utf8.RuneCountInString(example) > 400 {
		t.Fatal(utf8.RuneCountInString(example), step)
	}
	for _, option := range options {
		if option["tool"] == "semantic.discovery.request" || option["tool"] == "semantic.propose" {
			t.Fatal("ricerca staccata dalla pratica CSV", step)
		}
	}

	// Several proven properties: the person chooses, also after the expiry.
	fit := func(term string) analysis.TableCandidate {
		return analysis.TableCandidate{TermRef: term, TableAssessment: analysis.TableAssessment{Verdict: "FIT", AssessRef: uuid.NewString(), ExpiresAt: time.Now().Add(-time.Hour)}}
	}
	fits := []analysis.TableCandidate{fit("urn:uno"), fit("urn:due")}
	d.Terms = &analysis.CSVTerms{Stage: "CHANGE", Reason: analysis.CSVLinkedChoice, Index: 2, Fits: fits, Search: &analysis.TableWorkState{}}
	d.Items[0].Disposition.Alternatives = fits
	step = e.CSVTermAlternatives(d)
	options = step["alternatives"].([]Object)
	if len(options) != 3 {
		t.Fatal(step)
	}
	for n, f := range fits {
		if c := options[n]["arguments"].(Object)["decisions"].([]Object)[0]; c["action"] != "ADOPT" || c["assessRef"] != f.AssessRef || c["ordinal"] != 2 {
			t.Fatal(c)
		}
	}
}

func TestCSVLinkedNoticeBeforeTheCard(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://example.test")
	e := csvTestEngine(t)
	e.Issue = func(r manifest.Rule, _, _ Object) Object { return Object{"action": r.Action} }
	end := time.Now().Add(time.Hour)
	for _, nodes := range []string{"", "[]", `[{"id":"n1"}]`} {
		reading := analysis.CSVReading{}
		basis := `{"plan":{}}`
		if nodes != "" {
			reading.Nodes, basis = json.RawMessage(nodes), `{"plan":{"nodes":`+nodes+`}}`
		}
		review := analysis.CSVRevision{State: "IN_REVIEW", Basis: json.RawMessage(basis), ReviewURL: "https://example.test/ths/practice", ReviewEnd: end}
		terms := analysis.CSVRevision{State: "CSV_TERMS", Terms: &analysis.CSVTerms{Stage: "REVIEW", BatchNumber: 1, ChallengeEnd: end, Command: analysis.CSVCommand{Reading: reading}}}
		for _, r := range []analysis.CSVRevision{review, terms} {
			_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, end)
			msg, _ := step["userMessage"].(string)
			if msg == "" || strings.Contains(msg, "resta riservato") != strings.Contains(nodes, "n1") || utf8.RuneCountInString(msg) > 400 {
				t.Fatal(nodes, r.State, step)
			}
			t.Run("public-choice", func(t *testing.T) {
				for _, key := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVPublicLinksSetting} {
					t.Setenv(key, "true")
				}
				_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, end)
				text, _ := step["userMessage"].(string)
				if strings.Contains(text, "rendere pubblici i collegamenti") != reading.HasLinked() || strings.Contains(text, "resta riservato") {
					t.Fatal("approval guidance")
				}
			})
		}
	}
}

func TestCSVStoppedProposalOffersResume(t *testing.T) {
	e := csvTestEngine(t)
	r := analysis.CSVRevision{State: "HELD", StoppedAt: "VERIFYING", Reasons: []string{orchestration.AttemptBudgetCode}, CommandKey: uuid.NewString(), DraftRevision: 6, Reading: &analysis.CSVReading{Grain: "Riga", Key: []string{"id"}, Reason: "Identità"}}
	_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	args := step["alternatives"].([]Object)[0]["arguments"].(Object)
	if step["actor"] != "AGENT" || args["commandKey"] != r.RecoveryKey() || args["expectedRevision"] != int64(6) || args["rowAction"] != "PROPOSE" {
		t.Fatal(step)
	}
	r.Reasons = []string{"GROUP_OVERLAP"}
	if _, step = e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour)); step["actor"] != "HUMAN_THS" {
		t.Fatal("unsafe resume", step)
	}
}

func TestCSVTermsResumeSameRevision(t *testing.T) {
	e := csvTestEngine(t)
	id := strings.Repeat("a", 64)
	end := time.Now().Add(time.Hour)
	j := &analysis.CSVTerms{Stage: "ASSESS", ColumnsReady: 1, ColumnsLeft: 2}
	r := analysis.CSVRevision{Revision: 64, State: "CSV_TERMS", Terms: j}
	seen := map[string]bool{}
	for serial := int64(1); serial <= 6; serial++ {
		j.Serial = serial
		station, step := e.CSVNext(id, analysis.CSVPin{}, r, end)
		args, _ := step["arguments"].(Object)
		msg, _ := step["userMessage"].(string)
		if station != "TERMS" || step["action"] != "CALL_TOOL" || step["reasonCode"] != "ANALYSIS_CONTINUE" ||
			step["tool"] != "source.analysis.read" || args["view"] != "ROW_MODEL" || args["analysisId"] != id || msg == "" || seen[msg] {
			t.Fatal(step)
		}
		seen[msg] = true
		_, replay := e.CSVNext(id, analysis.CSVPin{}, r, end)
		if replay["userMessage"] != msg {
			t.Fatal("unchanged checkpoint reported progress")
		}
	}
}

func TestCSVLinkPoll(t *testing.T) {
	e := csvTestEngine(t)
	e.Signer, _ = NewSigner(make([]byte, 32))
	e.Binding = []byte("fixture")
	id := strings.Repeat("a", 64)
	j := &analysis.CSVTerms{Stage: "PIN", CatalogDiscovery: true, Serial: 1, ColumnsLeft: 2, Background: true}
	r := analysis.CSVRevision{State: "CSV_TERMS", Terms: j}
	_, step := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	if step["action"] != "POLL" || step["tool"] != "ouf.wait" || !strings.Contains(step["userMessage"].(string), "salvato 1") {
		t.Fatal(step)
	}
	j.Serial++
	_, next := e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	if next["userMessage"] == step["userMessage"] {
		t.Fatal(next)
	}
	j.Background = false
	_, next = e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	if next["action"] != "CALL_TOOL" || next["tool"] != "source.analysis.read" {
		t.Fatal(next)
	}
	j.Stage, j.Reason = "CHANGE", analysis.CSVSearchIncomplete
	_, next = e.CSVNext(id, analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	if next["action"] == "POLL" || next["tool"] == "ouf.wait" {
		t.Fatal(next)
	}
}

func TestCSVLinkDenied(t *testing.T) {
	e := csvTestEngine(t)
	j := &analysis.CSVTerms{Stage: "HELD", Reason: "MANDATE_REVOKED", Command: analysis.CSVCommand{CommandKey: uuid.NewString()}}
	r := analysis.CSVRevision{State: "HELD", Terms: j, Reasons: []string{j.Reason}}
	_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, time.Now().Add(time.Hour))
	if step["action"] != "BLOCKED" || step["reasonCode"] != j.Reason || !strings.Contains(step["userMessage"].(string), "mandato") {
		t.Fatal(step)
	}
}

func TestCSVProgressCounts(t *testing.T) {
	e := csvTestEngine(t)
	for _, tc := range []struct {
		j    analysis.CSVTerms
		want string
	}{
		{analysis.CSVTerms{Stage: "ASSESS", ColumnsReady: 3, ColumnsLeft: 9}, "Colonne verificate 3, ancora da verificare 9. La pratica non è ferma"},
		{analysis.CSVTerms{Stage: "ADD", Limit: 100, Added: 2, Missing: make([]analysis.CSVTermUse, 5)}, "Termini preparati 2 su 5. La pratica non è ferma"},
	} {
		_, step := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, analysis.CSVRevision{State: "CSV_TERMS", Terms: &tc.j}, time.Now().Add(time.Hour))
		if step["action"] != "CALL_TOOL" || !strings.Contains(step["userMessage"].(string), tc.want) {
			t.Error(step)
		}
	}
}

// An empty search by type must not claim that the objects do not exist. The
// message is the same for everybody, whatever the person can see.
func TestCSVEmptySearchSaysWhatIsKnown(t *testing.T) {
	s, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	c, ok := analysis.Find(s, "urban.object.search")
	if !ok {
		t.Fatal("missing capability")
	}
	search := func() Object {
		e := Engine{Valid: batchTestEngine(t).Valid}
		return e.Evaluate(c, s.NextPolicies[c.NextPolicy], Object{"type": "urn:specimen:Sede"}, Object{"outcome": "NO_OBJECTS", "items": []any{}, "partial": false}, false)
	}
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting} {
		t.Setenv(k, "")
	}
	if got := search(); got["userMessage"] != "Nessun oggetto di questo tipo per i filtri indicati." {
		t.Fatal("changed with the option off", got)
	}
	csvTestEngine(t)
	got := search()
	msg := got["userMessage"].(string)
	if got["action"] != "DONE" || got["reasonCode"] != "NO_OBJECTS" || got["outcome"] != "SUCCEEDED" || got["tool"] != nil || !strings.HasPrefix(msg, "Nessun oggetto consultabile con questa ricerca.") || !strings.Contains(msg, "conteggio") || strings.Contains(msg, "urn:") {
		t.Fatal(got)
	}
}

// A rejected plan is not kept. When it is too wide, name only the other key.
func TestCSVOtherKeyWithoutThePlan(t *testing.T) {
	e := csvTestEngine(t)
	cmd := analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 3}
	key := &analysis.CSVKeyPropertyError{Column: "nome", OtherPlan: &analysis.CSVReading{Grain: "Riga", Reason: "Identità", Key: []string{"codice"}}, OmitOther: true, Search: analysis.CSVSearchSummary{HasProperty: true}}
	step := e.CSVKeyDecision(cmd, key, true)
	o := step["alternatives"].([]Object)[0]
	if args := o["arguments"].(Object); o["action"] != "WAIT_FOR_HUMAN" || args["csvPlan"] != nil || args["commandKey"] == "" || !strings.Contains(o["userMessage"].(string), "«codice»") {
		t.Fatal(step)
	}
}

// Two minutes after the confirmation the load has simply not finished. The
// message gives the known facts and never sends the person to an operator.
func TestCSVConfirmedWait(t *testing.T) {
	now := time.Date(2026, 12, 16, 13, 7, 0, 0, time.UTC)
	e := csvTestEngine(t)
	e.Now, e.Binding, e.PollIntervalSeconds = func() time.Time { return now }, []byte("person"), 5
	e.Signer, _ = NewSigner(make([]byte, 32))
	for _, state := range []string{"APPROVED", "RESERVED", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED"} {
		r := analysis.CSVRevision{State: state, Started: now.Add(-time.Hour), Confirmed: now.Add(-2 * time.Minute), Due: now.Add(5 * time.Second)}
		_, next := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, now.Add(time.Hour))
		msg := fmt.Sprint(next["userMessage"])
		if next["action"] != "POLL" || strings.Contains(msg, "14:05 del 16/12.") != (state == "APPROVED") || strings.Contains(msg, "di solito") != (state == "APPROVED") || strings.Contains(msg, "decine") || !strings.Contains(msg, "Continuo") || strings.Contains(msg, "operatore") || strings.Contains(msg, "avvio") {
			t.Error(state, next)
		}
	}
	if csvConfirmed(analysis.CSVRevision{State: "HELD"}) != "" || csvConfirmed(analysis.CSVRevision{State: "IN_REVIEW"}) != "" {
		t.Error("only a confirmed load is waiting")
	}
}

func TestCSV265Exhausted(t *testing.T) {
	e := csvTestEngine(t)
	items := []analysis.TableReviewItem{{Name: "a"}, {Name: "b", Ordinal: 1}}
	for n := range items {
		items[n].Disposition = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:p"}}
		items[n].Search.Reformulations = analysis.MaxColumnReformulations
	}
	d := analysis.TableDraft{Items: []analysis.TableItem{{Name: "b", Ordinal: 1, Disposition: items[1].Disposition}}}
	d.FilterCSVProperties(items, nil)
	step := e.CSVKeyDecision(analysis.CSVCommand{AnalysisID: strings.Repeat("a", 64), ExpectedRevision: 3}, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVPropertyRepeated, ReviewID: uuid.NewString(), Repeated: d.CSVRepeated, ClassSearch: true}, false)
	opts := step["alternatives"].([]Object)
	if len(opts) != 1 || opts[0]["arguments"].(Object)["decisions"].([]Object)[0]["action"] != "EXCLUDE" {
		t.Fatal(step)
	}
	change := opts[0]["arguments"].(Object)["decisions"].([]Object)[0]
	n := change["ordinal"].(int)
	items[n].Disposition = analysis.TableDisposition{Kind: change["action"].(string), Reason: change["reason"].(string)}
	d = analysis.TableDraft{Items: []analysis.TableItem{{Name: items[n].Name, Ordinal: n, Disposition: items[n].Disposition}}}
	d.FilterCSVProperties(items, nil)
	if d.CSVRepeated != nil || items[n].Disposition.Reason == "" {
		t.Fatal("exclusion did not resolve conflict")
	}
}

func TestCSV265Wait(t *testing.T) {
	e := csvTestEngine(t)
	now := time.Now()
	e.Now, e.Binding, e.PollIntervalSeconds = func() time.Time { return now }, []byte("person"), 5
	e.Signer, _ = NewSigner(make([]byte, 32))
	r := analysis.CSVRevision{State: analysis.CSVPrepared, Reasons: []string{orchestration.ErrCSVConfiguration.Error()}, Due: now.Add(time.Minute)}
	station, next := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, now.Add(time.Hour))
	msg := fmt.Sprint(next["userMessage"])
	if station != "VERIFY" || next["action"] != "POLL" || !strings.Contains(msg, "gestisce il servizio") || !strings.Contains(msg, "da sola") {
		t.Fatal(next)
	}
}

func TestCSV265GroupChat(t *testing.T) {
	c := analysis.TableCandidate{TableAssessment: analysis.TableAssessment{Group: &analysis.TableGroup{}, Verdict: "FIT", AssessRef: "urn:group"}}
	d := analysis.TableDraft{AnalysisID: strings.Repeat("a", 64), ReviewID: uuid.NewString(), Revision: 1, Terms: &analysis.CSVTerms{Reason: analysis.CSVLinkedChoice}, Items: []analysis.TableItem{{Name: "lat", Disposition: analysis.TableDisposition{Alternatives: []analysis.TableCandidate{c}}}}}
	step := csvTestEngine(t).CSVTermAlternatives(d)
	if strings.Contains(fmt.Sprint(step), "ADOPT") || !strings.Contains(fmt.Sprint(step), "EXCLUDE") {
		t.Fatal(step)
	}
}

func TestOwnerPermissionMessages(t *testing.T) {
	e := csvTestEngine(t)
	for _, code := range []string{"ING_ACQUISITION_NOT_AUTHORIZED", "OWNER_AUTHORIZATION_DENIED"} {
		got := e.failure(manifest.Capability{}, manifest.Policy{}, nil, Object{"authorizationPhase": "OWNER", "reasonCode": code})
		if got["userMessage"] != ownerPermissionMessage {
			t.Error(code, got)
		}
	}
	p := &analysis.CSVPipeline{Stage: 4, Retry: analysis.CSVMeaningRetry{Stop: "SEM_READ_RECEIPT_OR_POLICY_DENIED"}}
	if got := e.CSVMeaningDecision(analysis.TableDraft{RowClass: analysis.TableRowClass{Pipeline: p}}); got["userMessage"] != ownerPermissionMessage {
		t.Error(got)
	}
	_, got := e.CSVNext("", analysis.CSVPin{}, analysis.CSVRevision{State: "CHANGES_REQUESTED", TargetHeld: true, TargetStop: "INCOMPATIBLE", Reasons: []string{"ROW_DENIED"}}, time.Now())
	if got["userMessage"] != ownerPermissionMessage {
		t.Error(got)
	}
}
