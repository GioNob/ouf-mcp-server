package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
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

type termPages struct {
	tableReadFixture
	chosen *analysis.TableDisposition
}

func (s termPages) ApplyTableCommand(_ context.Context, _ analysis.Scope, id, _, _ string, cmd analysis.TableCommand, now time.Time) (analysis.TableReceipt, error) {
	if id != s.draft.AnalysisID || cmd.Revision != s.draft.Revision || len(cmd.Changes) != 1 || cmd.Changes[0].Action != "ADOPT" {
		return analysis.TableReceipt{}, analysis.ErrConflict
	}
	change := cmd.Changes[0]
	item := s.draft.Items[*change.Ordinal]
	disp, ok := s.draft.Terms.SelectFIT(analysis.TableWorkState{Assessments: item.Disposition.Alternatives}, item.Ordinal, change.AssessRef, now)
	if !ok {
		return analysis.TableReceipt{}, analysis.ErrInvalid
	}
	*s.chosen = disp
	return analysis.TableReceipt{AnalysisID: id, ReviewID: s.draft.ReviewID, Revision: cmd.Revision + 1, Phase: "DRAFT"}, nil
}

func (s termPages) CSVSnapshot(context.Context, analysis.Scope, string, string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	var items []analysis.TableReviewItem
	for _, item := range s.draft.Items {
		items = append(items, analysis.TableReviewItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition, Search: analysis.TableWorkState{Started: time.Now(), Assessments: item.Disposition.Alternatives}})
	}
	return s.draft, items, nil, nil
}
func (s termPages) SaveCSV(context.Context, analysis.Scope, string, analysis.TableDraft, *analysis.CSVRevision, analysis.CSVRevision) error {
	panic("unexpected write")
}
func (s termPages) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, review, sum string, after, limit int, rev int64) (analysis.TableDraft, error) {
	d, e := s.tableReadFixture.ReadTableDraft(ctx, scope, id, review, sum, after, limit, rev)
	d.Items = d.Items[after+1 : min(len(d.Items), after+1+limit)]
	return d, e
}

func TestCSVLiveRefusalThroughDraftPages(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, analysis.FileUnitBatchSetting} {
		t.Setenv(k, "true")
	}
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	s, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snap, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, cap := range snap.ToolEligible() {
		if cap.ToolName == "source.analysis.decide" || cap.ToolName == "source.analysis.read" {
			registerAnalysisTool(s, cap, snap, nil)
		}
	}
	id := strings.Repeat("a", 64)
	i := orchestration.Identity{ServicePrincipalID: "client", PrincipalID: "human", TenantID: "tenant", ActorType: "HUMAN"}
	ctx := context.WithValue(t.Context(), identityKey{}, requestIdentity{Identity: i})
	j := &analysis.CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", Command: analysis.CSVCommand{ExpectedRevision: 9}}
	d := analysis.TableDraft{AnalysisID: id, ReviewID: uuid.NewString(), Revision: 9, Phase: "DRAFT", Terms: j, RowClass: analysis.TableRowClass{ClassRef: "urn:row"}, Start: analysis.BatchStart{CSV: &analysis.CSVBinding{}, Mandate: analysis.BatchMandate{State: "PENDING"}}, Counts: analysis.TableCounts{Total: 11}}
	ref := uuid.NewString()
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: ref, AnalysisID: id})
	d.Start.ID = id
	d.Start.Mandate = analysis.BatchMandate{StartRef: ref, Ref: view.Ref, State: view.State, Version: view.Version, Generation: view.Generation, Binding: view.MandateBinding}
	ctx = analysis.WithBatchMandateGateway(ctx, pathMandate{store: &csvStore{batchSDKStore: &batchSDKStore{start: d.Start}}})
	for n := range 11 {
		a := analysis.TableCandidate{TermRef: "urn:other", TableAssessment: analysis.TableAssessment{AssessRef: uuid.NewString(), Verdict: "FIT", ExpiresAt: time.Now().Add(time.Hour)}}
		d.Items = append(d.Items, analysis.TableItem{Name: fmt.Sprintf("field%d", n), Ordinal: n, RemainingAttempts: 3, Disposition: analysis.TableDisposition{Kind: "CANDIDATE", Alternatives: []analysis.TableCandidate{a}}})
	}
	for n := range 11 {
		j.Index = n
		j.Missing = []analysis.CSVTermUse{{CSVTerm: analysis.CSVTerm{Role: "COLUMN", SemanticID: "urn:old"}, Ordinal: n, Outcome: "REJECTED"}}
		j.Command.Reading.Key = nil
		fallback := "EXCLUDE"
		if n%2 == 0 {
			j.Command.Reading.Key = []string{d.Items[n].Name}
			fallback = "REFORMULATE"
		}
		cursor := ""
		for page := 0; ; page++ {
			if page > 11 {
				t.Fatal("cursor loop")
			}
			var chosen analysis.TableDisposition
			c := analysis.Coordinator{Store: termPages{tableReadFixture{draft: d}, &chosen}}
			r := s.readTableMCP(ctx, c, i, id, tableDraftView, cursor)
			if r.IsError {
				t.Fatal(ownerObject(r))
			}
			next := r.Meta[batchNextMeta].(nextstep.Object)
			if next["tool"] == "source.analysis.read" {
				cursor = next["arguments"].(nextstep.Object)["cursor"].(string)
				continue
			}
			options, _ := next["alternatives"].([]nextstep.Object)
			found := map[any]bool{}
			for _, option := range options {
				args, _ := option["arguments"].(nextstep.Object)
				if changes, ok := args["decisions"].([]nextstep.Object); ok {
					v := changes[0]
					if option["intentHint"] != nil {
						// The agent adds its own words to the offered search.
						filled := maps.Clone(v)
						filled["intent"] = "altre parole"
						args = maps.Clone(args)
						args["decisions"] = []nextstep.Object{filled}
					}
					if v["ordinal"] != n || !s.valid("source.analysis.decide", args) || v["action"] == "ADOPT" && v["assessRef"] != d.Items[n].Disposition.Alternatives[0].AssessRef {
						t.Fatal("unexecutable", args)
					}
					found[v["action"]] = true
					if v["action"] == "ADOPT" {
						raw, _ := json.Marshal(args)
						res := s.tableDecide(ctx, c, i, d.Start, args, raw)
						if res.IsError || chosen.Preferred == nil || chosen.Preferred.TermRef != "urn:other" {
							t.Fatal("MCP correction rejected", ownerObject(res))
						}
					}
				}
			}
			if page == 0 || !found["ADOPT"] || !found[fallback] || !found["REFORMULATE"] || found["EXCLUDE"] != (fallback == "EXCLUDE") {
				t.Errorf("ordinal %d last page %d: %v", n, page, next)
			}
			break
		}
	}
	// A class rejection has no column fallback. After a successful class
	// replacement, any property still rejected must remain reachable.
	j.Missing = []analysis.CSVTermUse{{CSVTerm: analysis.CSVTerm{SemanticID: "urn:row", Role: "ROW_CLASS"}, Outcome: "REJECTED"}, {CSVTerm: analysis.CSVTerm{Role: "COLUMN", SemanticID: "urn:old"}, Ordinal: 10, Outcome: "REJECTED"}}
	d.RowClass.Candidates = []analysis.TableClassCandidate{{ClassRef: "urn:new", Definition: json.RawMessage(`{"text":"Nuova classe della riga."}`), Published: json.RawMessage("null")}}
	options := s.tableNext(ctx, d)["alternatives"].([]nextstep.Object)
	if len(options) != 2 || options[0]["arguments"].(nextstep.Object)["rowClassChoice"].(nextstep.Object)["classRef"] != "urn:new" {
		t.Fatal("class alternatives", options)
	}
	d.Revision++
	d.RowClass.ClassRef = "urn:new"
	_, all, _, _ := (termPages{tableReadFixture{draft: d}, nil}).CSVSnapshot(ctx, analysis.IdentityScope(i), id, "")
	all[10].Disposition.Preferred = &analysis.TableCandidate{TermRef: "urn:old"}
	if current := d.CSVCorrection(all, nil); current.Terms == nil || current.Terms.Index != 10 || len(current.Items) != 1 {
		t.Fatal("lost second refusal")
	}
	j.Reason, j.Unproven, j.Command.CommandKey, j.Command.ExpectedRevision = "CSV_TERM_PROOF_REQUIRED", "urn:group", uuid.NewString(), d.Revision
	j.PlanOption = &analysis.CSVReading{Grain: "Una riga per elemento", Reason: "Identità osservata", Groups: []analysis.CSVGroup{{ID: "all", Action: "INCLUDE", Scope: "LOT", ClassIRI: "urn:new", Key: []string{"field0"}, When: []analysis.CSVCondition{}, Reason: "Identità osservata"}}}
	step := s.tableNext(ctx, d)
	options = step["alternatives"].([]nextstep.Object)
	args := options[0]["arguments"].(nextstep.Object)
	if len(options) != 2 || options[1]["arguments"].(nextstep.Object)["rowClassChoice"] == nil || args["rowAction"] != "PROPOSE" || args["expectedRevision"] != d.Revision || args["commandKey"] == j.Command.CommandKey || !s.valid("source.analysis.decide", args) {
		t.Fatal("plan correction", options)
	}
	// Exhaustion exposes a schema-valid, explicit choice even when the
	// ordinary automatic poll deadline has passed.
	j.Stage, j.Reason, j.Command.Reading = "HELD", orchestration.AttemptBudgetCode, *j.PlanOption
	j.Intent = analysis.Digest(j.Command)
	rev := analysis.CSVRevision{State: "HELD", Terms: j, Revision: d.Revision, Reasons: []string{j.Reason}}
	_, step = s.engine(ctx).CSVNext(id, analysis.CSVPin{}, rev, time.Now().Add(-time.Hour))
	options, ok := step["alternatives"].([]nextstep.Object)
	if step["action"] != "BLOCKED" || !ok || len(options) != 1 || options[0]["arguments"] == nil {
		t.Fatal("missing explicit recovery", step)
	}
	args = options[0]["arguments"].(nextstep.Object)
	if !s.valid("source.analysis.decide", args) || args["commandKey"] != j.RecoveryKey() || args["commandKey"] == j.Command.CommandKey || analysis.Digest(args["csvPlan"]) != analysis.Digest(j.Command.Reading) {
		t.Fatal("invalid recovery", args)
	}
	j.Reason = "ANALYSIS_REVISION_CONFLICT"
	_, step = s.engine(ctx).CSVNext(id, analysis.CSVPin{}, rev, time.Now().Add(time.Hour))
	// Any other stop has the same explicit way out. The resume reads the
	// owner's outcome first, so a foreign practice stops again without effects.
	choices, _ := step["alternatives"].([]nextstep.Object)
	if len(choices) != 1 || choices[0]["tool"] != "source.analysis.decide" || choices[0]["arguments"].(nextstep.Object)["commandKey"] != j.RecoveryKey() || !strings.Contains(step["userMessage"].(string), "nuova analisi") {
		t.Fatal("stopped without a way out", step)
	}

}

type classRefusal struct {
	*csvStore
	err error
}

func (s classRefusal) ApplyTableCommand(context.Context, analysis.Scope, string, string, string, analysis.TableCommand, time.Time) (analysis.TableReceipt, error) {
	if s.err == nil {
		return analysis.TableReceipt{Revision: s.draft.Revision, Phase: "DRAFT", Outcomes: []analysis.TableChangeOutcome{{Ordinal: 1, Status: "REJECTED", ReasonCode: "TABLE_ASSESSMENT_REQUIRED"}}}, nil
	}
	return analysis.TableReceipt{}, s.err
}

func TestCSVClassRefusalKeepsTheSearch(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	s, ctx, i, store := csvSearchFixture(t)
	ref := uuid.NewString()
	view := testActiveMandate(analysis.BatchMandateIssue{Ref: ref, AnalysisID: store.draft.AnalysisID})
	store.start.Mandate = analysis.BatchMandate{StartRef: ref, Ref: view.Ref, State: view.State, Version: view.Version, Generation: view.Generation, Binding: view.MandateBinding}
	store.draft.Start = store.start
	ctx = analysis.WithBatchMandateGateway(ctx, pathMandate{store: store})
	args := nextstep.Object{"analysisId": store.draft.AnalysisID, "batchId": store.draft.ReviewID, "expectedRevision": store.draft.Revision, "commandKey": uuid.NewString(), "rowClassChoice": nextstep.Object{"action": "SELECT", "classRef": "urn:other"}}
	raw, _ := json.Marshal(args)
	for _, phase := range []string{"CLASS_CHOICE", "DRAFT"} {
		store.draft.Phase = phase
		for _, refusal := range []error{analysis.ErrCSVClassNotOffered, analysis.ErrCSVClassReason, analysis.ErrCSVClassRepeated} {
			r := s.tableDecide(ctx, analysis.Coordinator{Store: classRefusal{store, refusal}}, i, store.draft.Start, args, raw)
			if !r.IsError || ownerObject(r)["code"] != refusal.Error() || ownerObject(r)["analysisId"] != store.draft.AnalysisID {
				t.Fatal(phase, ownerObject(r))
			}
			var next nextstep.Object
			wire, _ := json.Marshal(r.Meta[batchNextMeta])
			if json.Unmarshal(wire, &next) != nil || nextContract(t).Validate(next) != nil {
				t.Fatal(phase, string(wire))
			}
			options := next["alternatives"].([]any)
			first := options[0].(nextstep.Object)["arguments"].(nextstep.Object)
			if len(options) != 2 || first["rowClassChoice"].(nextstep.Object)["action"] != "ABSTAIN" || first["expectedRevision"] != float64(store.draft.Revision) || !s.valid("source.analysis.decide", first) || options[1].(nextstep.Object)["tool"] != "source.analysis.read" {
				t.Fatal(phase, next)
			}
		}
	}
	delete(args, "rowClassChoice")
	args["decisions"] = []nextstep.Object{{"ordinal": 1, "action": "ADOPT", "assessRef": "urn:group"}}
	raw, _ = json.Marshal(args)
	r := s.tableDecide(ctx, analysis.Coordinator{Store: classRefusal{store, nil}}, i, store.start, args, raw)
	wire, _ := json.Marshal(r.Meta[batchNextMeta])
	var next nextstep.Object
	if json.Unmarshal(wire, &next) != nil || nextContract(t).Validate(next) != nil || !strings.Contains(string(wire), `"action":"EXCLUDE"`) || !strings.Contains(string(wire), `"ordinal":1`) {
		t.Fatal(string(wire))
	}
	// The advertised text explains reason without altering the manifest that
	// the Gateway catalogue and the saved practices are bound to.
	tool := s.tools["source.analysis.decide"]
	if strings.Contains(string(tool.capability.InputSchema), "160 byte") || !strings.Contains(tool.capability.Description(), "160 byte") {
		t.Fatal("tool guidance")
	}
}
