package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func csvSearchFixture(t *testing.T) (*workflowServer, context.Context, orchestration.Identity, *csvStore) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(analysis.FileUnitBatchSetting, "true")
	snapshot, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snapshot, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range snapshot.ToolEligible() {
		if cap.ToolName == "source.analysis.read" || cap.ToolName == "source.analysis.decide" {
			registerAnalysisTool(s, cap, snapshot, nil)
		}
	}
	s.summaryLimits.BatchMaxResultBytes = 4096
	id := strings.Repeat("a", 64)
	i := orchestration.Identity{ServicePrincipalID: "client", PrincipalID: "person", TenantID: "tenant", ActorType: "HUMAN", Delegation: "test"}
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: i})
	start := analysis.BatchStart{ID: id, CSV: &analysis.CSVBinding{}, Mandate: analysis.BatchMandate{State: "PENDING"}}
	store := &csvStore{batchSDKStore: &batchSDKStore{scope: analysis.IdentityScope(i), start: start}, draft: analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 33, Phase: "DRAFT", RowClass: analysis.TableRowClass{ClassRef: "urn:class"}, Start: start, Created: time.Now()}}
	return s, ctx, i, store
}

func testWideLocal(t *testing.T, ctx context.Context, i orchestration.Identity, store *csvStore, c analysis.Coordinator, cmd analysis.CSVCommand) {
	t.Helper()
	s, _, _, _ := csvSearchFixture(t)
	ctx = context.WithValue(ctx, identityKey{}, requestIdentity{Identity: i})
	store.items[0].Disposition, store.items[2].Disposition = store.items[2].Disposition, store.items[0].Disposition
	long := strings.Repeat("&", 240)
	cmd.Reading.Reason = long
	cmd.Reading.Fields = map[string]analysis.CSVField{}
	for n := range store.items {
		item := &store.items[n]
		item.Search = analysis.TableWorkState{PublishedSearch: true, Reformulations: analysis.MaxColumnReformulations}
		cmd.Reading.Fields[item.Name] = analysis.CSVField{Reason: long}
	}
	_, err := c.CSVStep(ctx, i, store.draft.Start, &cmd)
	key, ok := err.(*analysis.CSVKeyPropertyError)
	if !ok || key.LocalPlan == nil || key.OtherPlan != nil || len(key.Search.Open) > 0 {
		t.Fatal("fixture", err)
	}
	want, err := analysis.BuildCSV(store.draft, store.items, *key.LocalPlan, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := s.csvStation(ctx, c, i, store.draft.Start, &cmd, nil)
	body := r.StructuredContent.(nextstep.Object)
	next := r.Meta[batchNextMeta].(nextstep.Object)
	if !r.IsError || store.head != nil || !batchFits(body, next, 4096) || next["action"] != "BLOCKED" {
		t.Fatal("unbounded or automatic")
	}
	body["next"] = next
	r.Meta = nil
	r = s.finalizeBatch("source.analysis.decide", r)
	raw, err := json.Marshal(r)
	var wire nextstep.Object
	encoded, _ := json.Marshal(ownerObject(r)["next"])
	if err != nil || len(raw) > 4096 || json.Unmarshal(encoded, &wire) != nil || nextContract(t).Validate(wire) != nil {
		t.Fatal("invalid confirmation response", err, len(raw))
	}
	opt := wire["alternatives"].([]any)[0].(nextstep.Object)
	args, _ := opt["arguments"].(nextstep.Object)
	if opt["action"] != "WAIT_FOR_HUMAN" || opt["tool"] != "source.analysis.decide" || args["rowAction"] != "PROPOSE_LOCAL" || args["csvPlan"] != nil || args["commandKey"] == cmd.CommandKey {
		t.Fatal("lost verified choice", opt)
	}
	send := func(plan analysis.CSVReading) *mcp.CallToolResult {
		args["csvPlan"] = plan
		raw, _ := json.Marshal(args)
		var input nextstep.Object
		if json.Unmarshal(raw, &input) != nil || !s.valid("source.analysis.decide", input) {
			t.Fatal("invalid confirmation")
		}
		return s.decideAnalysisBatch(ctx, c, i, input, raw)
	}
	changed := cmd.Reading
	changed.Reason = "different"
	if !send(changed).IsError || store.head != nil {
		t.Fatal("changed reading accepted")
	}
	if got := send(cmd.Reading); got.IsError || store.head == nil || store.head.BasisHash != want.BasisHash {
		t.Fatal("confirmation failed", got.StructuredContent)
	}
	if got := send(cmd.Reading); got.IsError || store.head.Revision != want.Revision || store.head.Dispatches != 1 {
		t.Fatal("confirmation replayed", got.StructuredContent)
	}
}

func TestCSVSearchPages(t *testing.T) {
	s, ctx, i, store := csvSearchFixture(t)
	id := store.draft.AnalysisID
	for n := range 1024 {
		item := analysis.TableReviewItem{Ordinal: n, Name: fmt.Sprintf("colonna_%d", n), Disposition: analysis.TableDisposition{Kind: "OPEN"}, Search: analysis.TableWorkState{Reformulations: 7}}
		if n == 0 {
			item.Disposition = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:property", SemanticVersion: "1", RevisionID: uuid.NewString()}}
		}
		if n >= 1 && n <= 8 {
			item.Search.Reformulations = 0
		}
		if n == 1023 {
			item.Search.SearchedIntents = []string{strings.Repeat("<", 256), strings.Repeat("&", 256)}
		}
		store.items = append(store.items, item)
	}
	contract := nextContract(t)
	seen := 0
	cursor := ""
	for pages := 0; pages < 1024; pages++ {
		result := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, i, id, tableDraftView, cursor)
		body := result.StructuredContent.(nextstep.Object)
		body["next"] = result.Meta[batchNextMeta]
		result.Meta = nil
		result = s.finalizeBatch("source.analysis.read", result)
		wire, err := json.Marshal(result)
		if err != nil || result.IsError || len(wire) > 4096 {
			t.Fatal(seen, len(wire), err, string(wire))
		}
		next := checkNext(t, contract, result)
		draft := ownerObject(result)["tableDraft"].(nextstep.Object)
		for _, v := range draft["items"].([]any) {
			if fmt.Sprint(v.(nextstep.Object)["ordinal"]) != fmt.Sprint(seen) {
				t.Fatal("skipped column", seen)
			}
			seen++
		}
		if seen == 1024 {
			if draft["proposalKey"] == nil || next["reasonCode"] != "CSV_PLAN_REQUIRED" {
				t.Fatal(next)
			}
			for _, v := range next["alternatives"].([]any) {
				o := v.(nextstep.Object)
				if o["intentHint"] == nil {
					continue
				}
				changes := o["arguments"].(nextstep.Object)["decisions"].([]any)
				if len(changes) != 8 || changes[0].(nextstep.Object)["ordinal"] != float64(1) {
					t.Fatal(changes)
				}
				return
			}
			t.Fatal("lost early search options", next)
		}
		if next["tool"] != "source.analysis.read" {
			t.Fatal(seen, next)
		}
		cursor = next["arguments"].(nextstep.Object)["cursor"].(string)
	}
	t.Fatal("page loop")
}

func TestCSVSearchPageCombinations(t *testing.T) {
	contract := nextContract(t)
	for _, setting := range []struct{ local, missing string }{{"false", "false"}, {"true", "false"}, {"false", "true"}, {"true", "true"}} {
		local, missing := setting.local, setting.missing == "true"
		t.Setenv(manifest.CSVLocalKeySetting, local)
		t.Setenv(manifest.CSVMissingTermsSetting, setting.missing)
		s, ctx, i, store := csvSearchFixture(t)
		store.draft.CatalogHash = strings.Repeat("c", 64)
		store.draft.ProfileRef = &analysis.UnitProfileRef{ProfileID: uuid.NewString(), Version: 1, UnitRef: "table:0", SchemaHash: "sha256:" + strings.Repeat("d", 64)}
		store.draft.AllowedActions = []string{"patch", "submit"}
		store.draft.RowClass.ClassRef = "urn:fixture:prisma:Row"
		store.draft.Start.CSV.Pin.AccessPolicyRef = "urn:ouf:csv:access:v1"
		// An exhausted class can remain visible in the draft but cannot
		// displace the final decision, even at the reference length limit.
		if local == "true" {
			ref := "urn:" + strings.Repeat("x", 2044)
			store.draft.RowClass.TriedClasses = []string{ref}
			store.draft.RowClass.Candidates = []analysis.TableClassCandidate{{ClassRef: ref, Publication: &analysis.PublishedMatch{SemanticID: ref, SemanticVersion: "1", RevisionID: uuid.NewString()}}}
		}
		id := store.draft.AnalysisID
		pub := &analysis.PublishedMatch{SemanticID: "urn:fixture:property", SemanticVersion: "1", RevisionID: uuid.NewString()}
		recovered := &analysis.TableCandidate{TermRef: pub.SemanticID}
		recovered.Codelist = &analysis.TableCodelist{Property: pub}
		states := []analysis.TableDisposition{
			{Kind: "OPEN"}, {Kind: "CANDIDATE"}, {Kind: "CANDIDATE", Preferred: recovered},
			{Kind: "PUBLISHED", Publication: pub}, {Kind: "EXCLUDE", Reason: "Esclusa"},
		}
		for _, limit := range []int{4096, 8192} {
			s.summaryLimits.BatchMaxResultBytes = limit
			for _, exhausted := range []bool{true, false} {
				for a, first := range states {
					for b, last := range states {
						t.Run(fmt.Sprintf("%s/missing=%t/%d/exhausted=%t/%d-%d", local, missing, limit, exhausted, a, b), func(t *testing.T) {
							store.items = nil
							for n := range 7 {
								name := string(rune('A'+n)) + strings.Repeat("&", 23)
								disp := first
								if n == 6 {
									disp = last
									name = strings.Repeat("<&>\"\\", 30)
									if a == 0 && b == 0 {
										name = strings.Repeat("x", 150)
									}
								}
								if disp.Publication != nil {
									p := *disp.Publication
									p.SemanticID += fmt.Sprint(n)
									disp.Publication = &p
								}
								item := analysis.TableReviewItem{Ordinal: n, Name: name, Disposition: disp}
								if exhausted {
									item.Search.Reformulations = analysis.MaxColumnReformulations
								}
								store.items = append(store.items, item)
							}
							cursor := ""
							for page := 0; page < len(store.items); page++ {
								r := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, i, id, tableDraftView, cursor)
								body := r.StructuredContent.(nextstep.Object)
								body["next"] = r.Meta[batchNextMeta]
								r.Meta = nil
								r = s.finalizeBatch("source.analysis.read", r)
								raw, err := json.Marshal(r)
								if err != nil || r.IsError || len(raw) > limit {
									t.Fatalf("page %d: %v error=%t bytes=%d", page, err, r.IsError, len(raw))
								}
								next := checkNext(t, contract, r)
								if next["tool"] == "source.analysis.read" {
									args := next["arguments"].(nextstep.Object)
									if !s.valid("source.analysis.read", args) {
										t.Fatal(args)
									}
									cursor = args["cursor"].(string)
									continue
								}
								draft := ownerObject(r)["tableDraft"].(nextstep.Object)
								if a == 2 || a == 3 || b == 2 || b == 3 {
									if next["reasonCode"] != "CSV_PLAN_REQUIRED" || draft["proposalKey"] == nil {
										t.Fatal("lost publication", next["reasonCode"])
									}
									options := next["alternatives"].([]any)
									args, _ := options[len(options)-1].(nextstep.Object)["arguments"].(nextstep.Object)
									if offered := args["rowClassChoice"] != nil; offered && !missing || !offered && missing && limit == 8192 {
										t.Fatal("class search", next)
									}
									key := store.items[0].Name
									if a != 2 && a != 3 {
										key = store.items[6].Name
									}
									args = nextstep.Object{"analysisId": id, "expectedRevision": store.draft.Revision, "commandKey": draft["proposalKey"], "rowAction": "PROPOSE", "csvPlan": analysis.CSVReading{Grain: "unit", Reason: "Chiave", Key: []string{key}}}
									if !s.valid("source.analysis.decide", args) {
										t.Fatal("proposal cannot be completed")
									}
									args["rowAction"] = "PROPOSE_LOCAL"
									if s.valid("source.analysis.decide", args) != (local == "true") {
										t.Fatal("local action switch")
									}
									return
								}
								if next["reasonCode"] != "CSV_RECORD_PROPERTY_REQUIRED" || draft["proposalKey"] != nil {
									t.Fatal("false proposal", next["reasonCode"])
								}
								opt := next["alternatives"].([]any)[0].(nextstep.Object)
								if size, _ := json.Marshal(next["userMessage"]); len(size) > 400 {
									t.Fatalf("escaped message %d bytes", len(size))
								}
								if !exhausted && (a <= 1 || b <= 1) {
									args := opt["arguments"].(nextstep.Object)
									if opt["action"] != "WAIT_FOR_HUMAN" {
										t.Fatal("incomplete search", opt)
									}
									for _, change := range args["decisions"].([]any) {
										change.(nextstep.Object)["intent"] = "nuova ricerca"
									}
									if opt["intentHint"] == nil || !s.valid("source.analysis.decide", args) {
										t.Fatal(opt)
									}
								} else if missing {
									if args := opt["arguments"].(nextstep.Object); args["rowClassChoice"] == nil || !s.valid("source.analysis.decide", args) {
										t.Fatal("lost class search", next)
									}
								} else if opt["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(next["userMessage"].(string), "pubblicare") {
									t.Fatal(next)
								}
								return
							}
							t.Fatal("cursor loop")
						})
					}
				}
			}
		}
	}
}

type reviewConflictStore struct {
	*csvStore
	cause error
}

func (s reviewConflictStore) CSVSnapshot(context.Context, analysis.Scope, string, string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	return s.draft, nil, nil, fmt.Errorf("%w: %w", analysis.ErrConflict, s.cause)
}

func TestReviewCommandsFromDraft(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, i, store := csvSearchFixture(t)
	d := store.draft
	d.Start.CSV.MeaningReview = true
	d.CSVState = "CHANGES_REQUESTED"
	d.CSVPlan = &analysis.CSVReading{Grain: "privato", Reason: "privato", Key: []string{"sigla_parcheggio"}}
	d.Revision = 67
	d.CSVReviewColumns = []analysis.CSVColumnRef{{Ordinal: 5, Name: "tariffa"}}
	next := s.engine(ctx).CSVDecision(d)
	opts := next["alternatives"].([]nextstep.Object)
	args := opts[1]["arguments"].(nextstep.Object)
	if len(args) != 4 || args["rowAction"] != "CONTINUE_REVIEW" || args["expectedRevision"] != int64(67) || !s.valid("source.analysis.decide", args) {
		t.Fatal(next)
	}
	raw, _ := json.Marshal(args)
	for cause, word := range map[error]string{analysis.ErrCSVReviewKey: "chiave", analysis.ErrCSVReviewChanged: "revisione", analysis.ErrCSVProposalUnchanged: "invariata"} {
		c := analysis.Coordinator{Manifest: s.manifest, Store: reviewConflictStore{store, cause}}
		var cmd analysis.CSVCommand
		if err := json.Unmarshal(raw, &cmd); err != nil {
			t.Fatal(err)
		}
		res := s.csvStation(ctx, c, i, d.Start, &cmd, nil)
		step, _ := res.Meta[batchNextMeta].(nextstep.Object)
		if !res.IsError || ownerObject(res)["code"] != "ANALYSIS_REVISION_CONFLICT" || step["tool"] != "source.analysis.read" || !strings.Contains(fmt.Sprint(step["userMessage"]), word) || !s.valid("source.analysis.read", step["arguments"].(nextstep.Object)) {
			t.Fatal(ownerObject(res), step)
		}
	}
	args["csvPlan"] = d.CSVPlan
	if s.valid("source.analysis.decide", args) {
		t.Fatal("mixed command")
	}
	search := opts[0]["arguments"].(nextstep.Object)
	search["decisions"].([]nextstep.Object)[0]["intent"] = "costo orario"
	if !s.valid("source.analysis.decide", search) {
		t.Fatal(search)
	}
}

func TestCSVReviewCompactPage(t *testing.T) {
	s, ctx, i, store := csvSearchFixture(t)
	store.head = &analysis.CSVRevision{State: "CHANGES_REQUESTED"}
	var leaves []analysis.RowLeaf
	for n := range 8 {
		name := fmt.Sprintf("%d%s", n, strings.Repeat("&", 24))
		item := analysis.TableReviewItem{Ordinal: n, Name: name, Disposition: analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Uso interno"}}
		leaf := analysis.RowLeaf{Field: name, Action: "EXCLUDE"}
		if n == 0 {
			// A catalog match can coexist with an explicit local key.
			item.Disposition = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &analysis.PublishedMatch{SemanticID: "urn:fixture:Codice", SemanticVersion: "1", RevisionID: uuid.NewString()}}
			leaf.Action = "INCLUDE"
			leaf.Target = nextstep.Object{"role": "LOCAL_KEY"}
		}
		leaves = append(leaves, leaf)
		store.items = append(store.items, item)
		store.head.Feedback = append(store.head.Feedback, analysis.CSVFeedback{Section: "FIELD", Target: name, Comment: "Verifica."})
	}
	store.head.Basis, _ = json.Marshal(nextstep.Object{"plan": nextstep.Object{"leaves": leaves}})
	cursor := ""
	for range len(store.items) {
		res := s.readTableMCP(ctx, analysis.Coordinator{Store: store}, i, store.draft.AnalysisID, tableDraftView, cursor)
		body := res.StructuredContent.(nextstep.Object)
		next := res.Meta[batchNextMeta].(nextstep.Object)
		if res.IsError || !batchFits(body, next, 4096) {
			t.Fatal(body, next)
		}
		if next["reasonCode"] == "CSV_REVIEW_COLUMNS" {
			opts := next["alternatives"].([]nextstep.Object)
			if len(opts) != 2 || len(opts[0]["arguments"].(nextstep.Object)["decisions"].([]nextstep.Object)) != 8 || opts[1]["arguments"].(nextstep.Object)["rowAction"] != "PROPOSE" {
				t.Fatal(next)
			}
			return
		}
		cursor = next["arguments"].(nextstep.Object)["cursor"].(string)
	}
	t.Fatal("missing review options")
}

func TestCSVCorrectionSchemas(t *testing.T) {
	t.Setenv(manifest.CSVLocalKeySetting, "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, _, store := csvSearchFixture(t)
	d := store.draft
	e := s.engine(ctx)
	// Catch rejected candidates too: a filtered command would otherwise disappear silently.
	e.Valid = func(tool string, args nextstep.Object) bool {
		ok := s.valid(tool, args)
		if !ok {
			t.Errorf("rejected candidate %s %v", tool, args)
		}
		return ok
	}
	plan := analysis.CSVReading{Grain: "Riga", Reason: "Identità", Key: []string{"id"}}
	cmd := analysis.CSVCommand{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, Reading: plan, Action: "PROPOSE", CommandKey: uuid.NewString()}
	check := func(step nextstep.Object, minOptions int) {
		t.Helper()
		opts, _ := step["alternatives"].([]nextstep.Object)
		if len(opts) < minOptions {
			t.Errorf("missing options %v", step)
		}
		for _, o := range opts {
			tool, _ := o["tool"].(string)
			args, _ := o["arguments"].(nextstep.Object)
			if o["action"] == "WAIT_FOR_HUMAN" && args["rowAction"] != nil && args["csvPlan"] == nil {
				args["csvPlan"] = plan
			}
			// Complete only the inputs explicitly requested by the template.
			changes, _ := args["decisions"].([]nextstep.Object)
			for _, change := range changes {
				if o["action"] == "WAIT_FOR_HUMAN" && o["reasonCode"] == analysis.CSVMeaningRequired {
					change["reason"] = "Scelta della persona"
					if change["action"] == "ADOPT" {
						change["assessRef"] = "urn:fit"
					}
				}
				if change["action"] == "REFORMULATE" && o["action"] == "WAIT_FOR_HUMAN" {
					change["intent"] = "riferimento"
				}
			}
			if !s.valid(tool, args) {
				t.Errorf("invalid %v", o)
			}
		}
	}
	local := plan
	local.Fields = map[string]analysis.CSVField{"id": {Target: json.RawMessage(`{"node":"record","role":"LOCAL_KEY","direction":"FORWARD"}`)}}
	key := analysis.CSVKeyPropertyError{Excluded: true, Cause: analysis.ErrCSVKeyExcluded, Column: "id", ReviewID: d.ReviewID, LocalPlan: &local, Intent: "identificativo", OtherPlan: &plan}
	for _, compact := range []bool{false, true} {
		key.OmitOther = compact
		step := e.CSVKeyDecision(cmd, &key, compact)
		check(step, 3)
		if opts, _ := step["alternatives"].([]nextstep.Object); len(opts) >= 2 {
			a := opts[1]["arguments"].(nextstep.Object)
			changes, _ := a["decisions"].([]nextstep.Object)
			if len(changes) != 1 || changes[0]["action"] != "REFORMULATE" {
				t.Error(step)
			}
		}
	}
	key.LocalPlan, key.OtherPlan, key.Intent = nil, nil, ""
	check(e.CSVKeyDecision(cmd, &key, false), 1)
	key.CanSearch = true
	check(e.CSVKeyDecision(cmd, &key, false), 1)
	check(e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{ReviewID: d.ReviewID, LocalPlan: &local, Intent: "codice", ClassSearch: true, OtherClass: "urn:class:other"}, false), 4)
	cols := []analysis.CSVColumnRef{{Ordinal: 0, Name: "id"}, {Ordinal: 1, Name: "altro"}}
	check(e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{ReviewID: d.ReviewID, Cause: analysis.ErrCSVPropertyRepeated, Repeated: cols}, false), 2)
	for _, omit := range []bool{false, true} {
		check(e.CSVKeyDecision(cmd, &analysis.CSVKeyPropertyError{Cause: analysis.ErrCSVNodeKey, NodePlan: &plan, NodeColumns: cols, OmitOther: omit}, omit), 1)
	}
	d.Items = []analysis.TableItem{{Name: "id", RemainingAttempts: 2, Disposition: analysis.TableDisposition{ReasonCode: analysis.CSVMeaningRequired, MeaningOptions: []analysis.CSVMeaningOption{{AssessRef: "urn:fit", Label: "Codice"}}}}}
	check(e.CSVMeaningDecision(d), 3)
	d.Items = nil
	d.CSVReviewColumns = cols
	d.ProposalKey = uuid.NewString()
	// Without a publishable property the server would refuse the plan.
	check(e.CSVDecision(d), 1)
	d.CSVPrevious.HasProperty = true
	review := e.CSVDecision(d)
	check(review, 2)
	if opts := review["alternatives"].([]nextstep.Object); len(opts) == 2 {
		args := opts[1]["arguments"].(nextstep.Object)
		if args["commandKey"] != d.ProposalKey || args["expectedRevision"] != d.Revision || args["rowAction"] != "PROPOSE" {
			t.Fatal("unbound review proposal", args)
		}
	}
	d.CSVReviewColumns = nil
	d.CSVPrevious.HasProperty = true
	d.CSVPrevious.Open = []int{1}
	check(e.CSVDecision(d), 2)
	d.CSVPlan = &plan
	check(e.CSVDecision(d), 1)
}

func TestCSVStoredExamples(t *testing.T) {
	enableCodelist255(t)
	s, ctx, i, store := csvSearchFixture(t)
	for _, label := range []string{"OPEN", "ANONYMOUS", "RESTRICTED", "PERSONAL", ""} {
		item := analysis.TableItem{AccessLabel: label, Examples: []json.RawMessage{json.RawMessage(`"sample"`)}}
		got := projectTableItem(analysis.TableDraft{}, item)
		if got.Examples == nil || len(got.Examples) != 0 {
			t.Errorf("unexpected preview visibility for %q", label)
		}
		item.Disposition.Kind = "EXCLUDE"
		if len(projectTableItem(analysis.TableDraft{}, item).Examples) != 0 {
			t.Error("excluded preview")
		}
	}
	for _, kind := range []string{"OPEN", "EXCLUDE", "PUBLISHED"} {
		d := store.draft
		d.Items = []analysis.TableItem{{AccessLabel: "OPEN", Name: "id", Examples: []json.RawMessage{json.RawMessage(`"private"`)}, Disposition: analysis.TableDisposition{Kind: kind}}}
		c := analysis.Coordinator{Store: tableReadFixture{draft: d}}
		draft := s.readTableMCP(ctx, c, i, d.AnalysisID, tableDraftView, "")
		detail := s.readTableDetail(ctx, c, i, d.AnalysisID, 0, "")
		raw, _ := json.Marshal(draft.StructuredContent)
		fragment := detail.StructuredContent.(nextstep.Object)["tableDetail"].(nextstep.Object)["text"].(string)
		for view, body := range map[string]string{tableDraftView: string(raw), tableDetailView: fragment} {
			if strings.Contains(body, "private") || !strings.Contains(body, `"examples":[]`) {
				t.Errorf("%s %s did not suppress saved examples", view, kind)
			}
		}
	}
}

func checkCSVReviewOffers(t *testing.T, prev analysis.CSVRevision, step nextstep.Object) {
	t.Helper()
	options, _ := step["alternatives"].([]nextstep.Object)
	if len(options) == 0 {
		t.Fatal("no way forward", step)
	}
	for _, opt := range options {
		var command struct {
			Choice  *analysis.TableClassChoice `json:"rowClassChoice"`
			Changes []analysis.TableChange     `json:"decisions"`
		}
		raw, _ := json.Marshal(opt["arguments"])
		if err := json.Unmarshal(raw, &command); err != nil {
			t.Fatal(err)
		}
		if !prev.AllowsTableChanges(command.Choice, command.Changes) {
			t.Error("outside review", opt)
		}
	}
}

func TestCSVReviewOffers(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, _, store := csvSearchFixture(t)
	e := s.engine(ctx)
	prev := analysis.CSVRevision{State: "CHANGES_REQUESTED", Basis: json.RawMessage(`{"plan":{"leaves":[{"field":"A"},{"field":"B","target":{"role":"LOCAL_KEY"}}]}}`), Feedback: []analysis.CSVFeedback{{Section: "FIELD", Target: "A"}}}
	items := []analysis.TableReviewItem{{Name: "A", Disposition: analysis.TableDisposition{Kind: "EXCLUDE", Reason: "Scelta"}}, {Name: "B", Ordinal: 1, Disposition: analysis.TableDisposition{Kind: "OPEN"}}}
	d := store.draft
	d.CSVState = prev.State
	d.Terms = &analysis.CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE", Index: 1, Command: analysis.CSVCommand{ExpectedRevision: d.Revision}}
	d = d.CSVCorrection(items, &prev)
	check := func(name string, step nextstep.Object) {
		t.Run(name, func(t *testing.T) {
			checkCSVReviewOffers(t, prev, step)
			if step["actor"] != "HUMAN_THS" || !strings.Contains(fmt.Sprint(step["userMessage"]), "«B»") {
				t.Error("missing actionable THS note for B", step)
			}
		})
	}
	check("missing", e.CSVTermAlternatives(d))
	d.Terms.Reason = analysis.CSVSearchIncomplete
	check("incomplete", e.CSVTermAlternatives(d))
	d.Terms.Reason = analysis.CSVLinkedChoice
	d.Terms.Fits = []analysis.TableCandidate{{Verdict: "FIT", AssessRef: "urn:fit", TermRef: "urn:term"}}
	d.Items[0].Disposition.Alternatives = d.Terms.Fits
	check("fit", e.CSVTermAlternatives(d))
	check("catalog", e.CSVCatalogChoicePage(d.AnalysisID, d.ReviewID, d.Revision, *d.Terms, []analysis.CSVCatalogChoice{{AssessRef: "urn:fit", Selection: "scelta", Meaning: "Nome"}}, 0))
	d.Terms = nil
	d = d.WithCSVReviewCorrection(items, prev)
	check("local", e.CSVColumnRefused(d, 1, analysis.ErrCSVLocalTerm.Error()))
	d.Items[0].Disposition.ReasonCode = analysis.CSVMeaningRequired
	d.Items[0].Disposition.MeaningOptions = []analysis.CSVMeaningOption{{TermRef: "urn:term", Label: "Nome"}}
	check("meaning", e.CSVMeaningDecision(d))
	check("draft", e.CSVDecision(d))
	checkCSVReviewOffers(t, prev, e.CSVClassRefused(d, analysis.ErrCSVClassReason.Error()))

	// Retain the complete proposal and the authorized search. Test the
	// same producer with and without a separate note on the row class.
	d.Items = nil
	d.CSVPrevious.HasProperty = true
	for _, grain := range []bool{false, true} {
		if grain {
			prev.Feedback = append(prev.Feedback, analysis.CSVFeedback{Section: "SEMANTIC", Target: "grain"})
		}
		d.ReviewScope = prev.TableScope()
		d.CSVReviewColumns = []analysis.CSVColumnRef{{Name: "A"}}
		checkCSVReviewOffers(t, prev, e.CSVDecision(d))
		d.CSVReviewColumns = nil
		d.CSVPlan = &analysis.CSVReading{Grain: "Riga", Reason: "Identità", Key: []string{"B"}, Answer: "Confermo."}
		step := e.CSVDecision(d)
		checkCSVReviewOffers(t, prev, step)
		opts := step["alternatives"].([]nextstep.Object)
		if opts[0]["arguments"].(nextstep.Object)["csvPlan"] == nil || (len(opts) == 2) != grain {
			t.Fatal("proposal or class search lost", step)
		}
	}
}

func testCSVKeyOffers(t *testing.T, s *workflowServer, ctx context.Context, c analysis.Coordinator, i orchestration.Identity, store *csvStore, cmd analysis.CSVCommand) {
	item := &store.items[1]
	saved, head := *item, store.head
	defer func() { *item, store.head = saved, head }()
	for _, kind := range []string{"EXCLUDE", "OPEN", "CANDIDATE"} {
		for _, used := range []int{0, 3, analysis.MaxColumnReformulations} {
			for _, target := range []string{item.Name, store.items[0].Name} {
				t.Run(fmt.Sprintf("%s/%d/%s", kind, used, target), func(t *testing.T) {
					*item = saved
					item.Disposition.Kind = kind
					item.Search.Reformulations = used
					if used >= 3 {
						item.Search.SearchedIntents = []string{"identificativo", "codice identificativo", "identifier"}
					}
					prev := *head
					prev.Feedback = []analysis.CSVFeedback{{Section: "FIELD", Target: target, Comment: "Verifica."}}
					store.head = &prev
					_, err := c.CSVStep(ctx, i, store.draft.Start, &cmd)
					key, ok := err.(*analysis.CSVKeyPropertyError)
					if !ok {
						t.Fatal(err)
					}
					step := s.engine(ctx).CSVKeyDecision(cmd, key, false)
					checkCSVReviewOffers(t, prev, step)
					if kind == "OPEN" && used == 0 {
						repeated := *key
						repeated.Cause = analysis.ErrCSVPropertyRepeated
						repeated.Repeated = []analysis.CSVColumnRef{{Ordinal: 0, Name: store.items[0].Name}, {Ordinal: 1, Name: item.Name}}
						offer := s.engine(ctx).CSVKeyDecision(cmd, &repeated, false)
						checkCSVReviewOffers(t, prev, offer)
						if opts := offer["alternatives"].([]nextstep.Object); len(opts) != 1 || opts[0]["tool"] != "source.analysis.decide" {
							t.Error("expected only the allowed exclusion", offer)
						}
					}
					found := false
					for _, opt := range step["alternatives"].([]nextstep.Object) {
						args, _ := opt["arguments"].(nextstep.Object)
						if opt["action"] == "CALL_TOOL" && !s.valid(opt["tool"].(string), args) {
							t.Error("invalid call", opt)
						}
						var command struct {
							Choice  *analysis.TableClassChoice `json:"rowClassChoice"`
							Changes []analysis.TableChange     `json:"decisions"`
						}
						raw, _ := json.Marshal(args)
						if err := json.Unmarshal(raw, &command); err != nil {
							t.Fatal(err)
						}
						if args["decisions"] != nil {
							found = true
							if len(command.Changes) == 0 {
								t.Fatal("missing decisions")
							}
							for _, change := range command.Changes {
								if change.Ordinal == nil || *change.Ordinal != item.Ordinal || change.Action != "REFORMULATE" {
									t.Fatal("wrong search target", change)
								}
								outcome := analysis.TableChangeOutcome{Status: "RECORDED"}
								item.Search.CSVReformulate(item.Name, change.Intent, time.Now(), &outcome)
								if opt["action"] == "CALL_TOOL" && outcome.Status != "RECORDED" {
									t.Error("unavailable intent", change)
								}
							}
						}
					}
					if found != (target == item.Name && used < analysis.MaxColumnReformulations) {
						t.Error("unexpected search availability", found)
					}
				})
			}
		}
	}
}

func TestRepeatedReadConflict(t *testing.T) {
	s, ctx, i, store := csvSearchFixture(t)
	c := analysis.Coordinator{Manifest: s.manifest, Store: reviewConflictStore{store, analysis.ErrCSVReviewKey}}
	for n := 1; n <= 5; n++ {
		if n == 3 {
			store.draft.Revision++
		}
		res := s.csvStation(ctx, c, i, store.draft.Start, nil, nil)
		step, _ := res.Meta[batchNextMeta].(nextstep.Object)
		if n < 5 && step["tool"] != "source.analysis.read" || n == 5 && (step["action"] != "BLOCKED" || step["tool"] != nil || !strings.Contains(fmt.Sprint(step["userMessage"]), "amministratore")) {
			t.Fatal(n, step)
		}
	}
}
