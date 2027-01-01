package nextstep

import (
	"cmp"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type ownerProducerCase struct {
	reason string // Of a poll that does not follow an analysis.
	target string
	run    func(Engine) Object
	poll   bool
}

func TestBatchStatusWaitFitsEveryConfiguredWindow(t *testing.T) {
	created := time.Unix(1800000000, 0).UTC()
	now := created
	e := signedEngine(t, Engine{Now: func() time.Time { return now }, Valid: func(string, Object) bool { return true }})
	for _, cadence := range []int{orchestration.PollIntervalSeconds, 45} {
		e.PollIntervalSeconds = cadence
		for maximum := 1; maximum <= DefaultWaitMaxSeconds; maximum++ {
			e.WaitMaxSeconds = maximum
			window := time.Duration(maximum) * time.Second
			start := created.Add(3 * window)
			now = start.Add(100 * time.Millisecond)
			ref := pollTarget(t, e, e.BatchStatusNext("analysis", AnalysisRunning, created))
			due, dueErr := time.Parse(time.RFC3339Nano, ref.NotBefore)
			end, endErr := time.Parse(time.RFC3339Nano, ref.Deadline)
			if dueErr != nil || endErr != nil || !due.After(now) || !due.Before(end) || !end.Equal(start.Add(window)) {
				t.Fatalf("cadence %ds, maximum %ds: unusable STATUS wait %+v", cadence, maximum, ref)
			}
			interval := time.Duration(cadence) * time.Second
			if interval < window && !due.Equal(start.Add(interval)) {
				t.Fatalf("cadence %ds, maximum %ds: shortened a cadence that fits", cadence, maximum)
			}
			if next := e.Signer.Postpone(e.Binding, ref, end, end); next["action"] != "BLOCKED" || next["reasonCode"] != "WAIT_DEADLINE_EXPIRED" {
				t.Fatalf("cadence %ds, maximum %ds: renewed STATUS wait at expiry", cadence, maximum)
			}
		}
	}
}

// Each fixture enters the production function at its public boundary. The
// source walk below independently discovers which functions need fixtures.
var ownerProducers = map[string][]ownerProducerCase{}

func registerOwnerProducer(fn any, cases ...ownerProducerCase) {
	pc := reflect.ValueOf(fn).Pointer()
	producer := runtime.FuncForPC(pc)
	file, _ := producer.FileLine(pc)
	parts := strings.Split(producer.Name(), ".")
	site := filepath.Base(file) + "/" + parts[len(parts)-1]
	ownerProducers[site] = append(ownerProducers[site], cases...)
}

func init() {
	registerOwnerProducer(Engine.MinePage, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.MinePage(Object{"view": "MINE", "afterAnalysisId": "file"})
	}})
	registerOwnerProducer(Engine.ResumeLocalRead, ownerProducerCase{target: "source.analysis.read", poll: true, reason: "TRANSIENT_OWNER_WAIT", run: func(e Engine) Object {
		return e.ResumeLocalRead(WaitRef{LocalRetry: true, Read: "source.analysis.read", Args: Object{"analysisId": "file", "view": "ROW_MODEL"}, Reason: "TRANSIENT_OWNER_WAIT", NotBefore: e.clock().UTC().Format(time.RFC3339Nano), Terminal: []string{"SUCCEEDED", "FAILED"}})
	}})
	registerOwnerProducer(Engine.CSVDeclared,
		ownerProducerCase{target: "source.onboarding.read", run: func(e Engine) Object {
			raw, err := os.ReadFile("../testdata/chatbot/csv-open.json")
			c, ok := orchestration.ReadCSVContinuation(raw)
			if err != nil || !ok || c == nil {
				return nil
			}
			return e.CSVDeclared(nil, fileprivacy.Decode(raw), c)
		}},
		ownerProducerCase{target: "source.onboarding.read", poll: true, run: func(e Engine) Object {
			raw, err := os.ReadFile("../testdata/chatbot/csv-meaning-change.json")
			c, ok := orchestration.ReadCSVContinuation(raw)
			if err != nil || !ok || c == nil {
				return nil
			}
			c.Next.Reason = AnalysisRunning
			c.Next.PollAfterSeconds = orchestration.PollIntervalSeconds
			return e.CSVDeclared(nil, fileprivacy.Decode(raw), c)
		}})
	registerOwnerProducer(Engine.csvHuman, ownerProducerCase{target: "source.analysis.read", poll: true, run: func(e Engine) Object {
		c := &orchestration.CSVContinuation{State: "IN_REVIEW", WorkflowState: "IN_REVIEW", ChallengeStatus: "EXPIRED", AllowedActions: []string{"HUMAN_RECHECK"}, Next: orchestration.CSVDirective{Action: "BLOCKED", Actor: "HUMAN_THS", Reason: orchestration.CSVTermRecheck}}
		return e.csvHuman(c, Object{}, "source.analysis.read", Object{"analysisId": "analysis", "view": "ROW_MODEL"}, e.clock().Add(time.Hour))
	}})
	registerOwnerProducer(Engine.csvTermsNext, ownerProducerCase{target: "source.analysis.read", poll: true, run: func(e Engine) Object {
		return e.csvTermsNext("analysis", analysis.CSVRevision{Terms: &analysis.CSVTerms{Stage: "PIN"}, Due: e.clock().Add(time.Second)}, e.clock().Add(time.Hour))
	}})
	registerOwnerProducer(Engine.CSVLinkWait, ownerProducerCase{target: "urban.object.search", poll: true, reason: "TRANSIENT_OWNER_WAIT", run: func(e Engine) Object {
		return e.CSVLinkWait("urban.object.search", Object{"practiceRef": "practice"}, analysis.CSVSummary{Passing: true})
	}})
	registerOwnerProducer(Engine.CSVReopen, ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object {
		return e.CSVReopen(analysis.BatchStart{Profile: analysis.Profile{ProfileID: "profile", UnitRef: "table:0"}})
	}})
	registerOwnerProducer(Engine.CSVSentRead, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.CSVSentRead(analysis.BatchStart{ID: "analysis"})
	}})
	registerOwnerProducer(Engine.CSVSentWait, ownerProducerCase{target: "source.analysis.read", poll: true, run: func(e Engine) Object {
		return e.CSVSentWait("analysis", e.clock().Add(time.Second), e.clock().Add(time.Hour))
	}})
	registerOwnerProducer(Engine.CSVLinkCount, ownerProducerCase{target: "urban.object.related_search", run: func(e Engine) Object {
		return e.CSVLinkCount(Object{"sourceId": "source", "canonicalType": "type", "practiceRef": "practice", "publicationRef": "publication"}, Object{"userMessage": "Verifica."})
	}})
	registerOwnerProducer(Engine.CSVNext, ownerProducerCase{target: "urban.object.search", run: func(e Engine) Object {
		_, next := e.CSVNext("analysis", analysis.CSVPin{SourceID: "source", PracticeRef: "practice"}, analysis.CSVRevision{State: "VISIBLE", PublicationRef: "publication", CanonicalType: "type"}, e.clock().Add(time.Hour))
		return next
	}}, ownerProducerCase{target: "source.analysis.read", poll: true, run: func(e Engine) Object {
		_, next := e.CSVNext("analysis", analysis.CSVPin{}, analysis.CSVRevision{State: "RUNNING"}, e.clock().Add(time.Hour))
		return next
	}})
	registerOwnerProducer(Engine.CSVPracticeNext, ownerProducerCase{target: "source.onboarding.read", poll: true, run: func(e Engine) Object {
		return e.CSVPracticeNext(Object{}, Object{"sourceId": "source", "onboardingVersionId": "practice", "expiresAt": "2020-01-01T00:00:00Z"}, analysis.CSVPracticeState{Recheck: true}, nil)
	}})
	registerOwnerProducer(Engine.CSVPublished, ownerProducerCase{target: "urban.object.search", run: func(e Engine) Object {
		return e.CSVPublished(Object{"state": "VISIBLE", "workflowState": "ACTIVE", "sourceId": "source", "canonicalType": "type", "publicationRef": "publication", "onboardingVersionId": "practice"}, apiDone("CSV_VISIBLE", "Pubblicata.", "SUCCEEDED"))
	}})
	registerOwnerProducer(Engine.CSVPracticeRetry, ownerProducerCase{target: "source.onboarding.read", poll: true, reason: "TRANSIENT_OWNER_WAIT", run: func(e Engine) Object {
		return e.CSVPracticeRetry("source", "practice")
	}})
	registerOwnerProducer(Engine.practicePoll, ownerProducerCase{target: "source.onboarding.read", poll: true, reason: "TRANSIENT_OWNER_WAIT", run: func(e Engine) Object {
		return e.CSVPlanWait(Object{"sourceId": "source", "onboardingVersionId": "practice"}, Object{}, analysis.CSVPracticeState{Published: true})
	}})
	registerOwnerProducer(Engine.CSVAssetPage, ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object { return e.CSVAssetPage("asset") }})
	registerOwnerProducer(Engine.CSVReview, ownerProducerCase{target: "source.onboarding.review.prepare", run: func(e Engine) Object {
		e.CommandKey = func(string, Object, Object, Object) string { return "key" }
		return e.CSVReview("analysis", analysis.CSVPin{SourceID: "source", PracticeRef: "practice"}, 3, 0)
	}})
	registerOwnerProducer(Engine.RowNext, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.RowNext("analysis", analysis.RowProgress{Current: analysis.RowReceipt{Station: "COMPARE", Revision: 1}}, time.Time{})
	}}, ownerProducerCase{target: "source.analysis.decide", run: func(e Engine) Object {
		e.CommandKey = func(string, Object, Object, Object) string { return "key" }
		return e.RowNext("analysis", analysis.RowProgress{Current: analysis.RowReceipt{Station: "VERIFY", Revision: 1}}, time.Time{})
	}})
	registerOwnerProducer(Engine.Evaluate, ownerProducerCase{target: "source.analysis.step", run: func(e Engine) Object {
		p := manifest.Policy{Rules: []manifest.Rule{{Action: "CALL_TOOL", Tool: "source.analysis.step",
			Reason: "ANALYSIS_CONTINUE", Args: map[string]string{"taskId": "#readyTask", "analysisId": "@analysisId"}}}}
		return e.Evaluate(manifest.Capability{ToolName: "source.analysis.read"}, p, Object{"analysisId": "analysis"},
			Object{"tasks": []any{Object{"taskId": "task", "state": "READY"}}}, false)
	}})
	registerOwnerProducer(Engine.Evaluate, ownerProducerCase{target: "source.analysis.step", run: func(e Engine) Object {
		e.AnalysisSuccessor = &analysis.TaskResume{ID: "successor", State: "READY"}
		e.CommandKey = func(string, Object, Object, Object) string { return "key" }
		return e.Evaluate(manifest.Capability{ToolName: "source.analysis.step"}, manifest.Policy{},
			Object{"analysisId": "analysis", "taskId": "predecessor"}, Object{"state": "SUCCEEDED"}, false)
	}})
	registerOwnerProducer(Engine.Evaluate, ownerProducerCase{target: apiCollections, run: func(e Engine) Object {
		return e.Evaluate(manifest.Capability{ToolName: apiRead}, manifest.Policy{}, Object{"view": "OPEN"},
			Object{"schema": apiConversation, "state": "BINDING_AVAILABLE", "practiceRef": "practice", "bindingRef": "gateway://sources/fixture"}, false)
	}})
	registerOwnerProducer(Engine.BatchNext, ownerProducerCase{target: "source.analysis.plan", run: func(e Engine) Object {
		e.CommandKey = func(string, Object, Object, Object) string { return "key" }
		return e.BatchNext("source.file.preview", Object{"mode": analysis.BatchMode},
			Object{"assetId": "asset", "profileId": "profile", "schemaHash": "hash"}, false)
	}})
	registerOwnerProducer(Engine.BatchStatusNext,
		ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
			return e.BatchStatusNext("analysis", "ANALYSIS_CONTINUE", time.Time{})
		}},
		ownerProducerCase{target: "source.analysis.read", poll: true, run: func(e Engine) Object {
			return e.BatchStatusNext("analysis", AnalysisRunning, time.Time{})
		}})
	registerOwnerProducer(Engine.batchCall, ownerProducerCase{target: "semantic.proposal.read", run: func(e Engine) Object {
		return e.BatchReviewContext(strings.Repeat("a", 64))
	}})
	registerOwnerProducer(Engine.PracticeProposalPage, ownerProducerCase{target: "semantic.proposal.read", run: func(e Engine) Object {
		return e.PracticeProposalPage(strings.Repeat("a", 64), analysis.PracticeProposalReads)
	}})
	registerOwnerProducer(Engine.BatchPageNext, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.BatchPageNext(Object{"analysisId": "analysis", "view": "BATCH"}, false)
	}})
	registerOwnerProducer(Engine.TableAssessNext, ownerProducerCase{target: "semantic.discovery.assess", run: func(e Engine) Object {
		return e.TableAssessNext(Object{"analysisId": strings.Repeat("a", 64)})
	}})
	registerOwnerProducer(Engine.CSVOpening, ownerProducerCase{target: "source.analysis.plan", run: func(e Engine) Object {
		return e.CSVOpening(Object{"commandKey": "same-key"}, orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Schedule, Clock: func() time.Time { return time.Unix(0, 0) }, SavedDue: time.Unix(1, 0).UTC()}))
	}})
	registerOwnerProducer(Engine.CSVRestart, ownerProducerCase{target: "source.analysis.plan", run: func(e Engine) Object {
		return e.CSVRestart(Object{"commandKey": "old"}, analysis.CSVVersionRefusal{Code: analysis.CSVOpeningOver, Restart: "new"})
	}})
	registerOwnerProducer(Engine.BatchDecisionReadNext, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.BatchDecisionReadNext("analysis", "ANALYSIS_CONTINUE")
	}})
	registerOwnerProducer(Engine.AnalysisSuccessorFallback, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.AnalysisSuccessorFallback("analysis")
	}})
	registerOwnerProducer(Engine.SummaryNext,
		ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
			return e.SummaryNext("analysis", "SUMMARY", "cursor", analysis.Summary{})
		}},
		ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
			return e.SummaryNext("analysis", "STATUS", "", analysis.Summary{})
		}},
		ownerProducerCase{target: "semantic.discovery.candidates", run: func(e Engine) Object {
			return e.SummaryNext("analysis", "STATUS", "", analysis.Summary{Hint: analysis.Hint{
				DecisionRequired: true, Tool: "semantic.discovery.candidates", RequestID: "request"}})
		}})
	registerOwnerProducer(Engine.ExpiredSummary, ownerProducerCase{target: "source.analysis.read", run: func(e Engine) Object {
		return e.ExpiredSummary("analysis")
	}})
	registerOwnerProducer(Engine.PreviewColumn, ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object {
		return e.PreviewColumn(analysis.Hint{Ordinal: 2})
	}})
	registerOwnerProducer(Engine.unitSelection,
		ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object {
			return e.unitSelection(nil, Object{"profileId": "profile", "units": []any{Object{"unitRef": "sheet:1", "status": "READY"}}},
				manifest.Rule{Reason: "SOURCE_UNIT_SELECTION_REQUIRED"})
		}},
		ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object {
			return e.unitSelection(nil, Object{"profileId": "profile", "hasMore": true, "nextOffset": 1}, manifest.Rule{})
		}},
		ownerProducerCase{target: "source.file.preview", run: func(e Engine) Object {
			return e.unitSelection(Object{"offset": 1}, Object{"profileId": "profile", "unitSummary": Object{"readyUnits": 1}}, manifest.Rule{})
		}})
	registerOwnerProducer(Engine.PublicPractice, ownerProducerCase{target: "source.onboarding.review.prepare", run: func(e Engine) Object {
		raw, _ := os.ReadFile("../testdata/chatbot/csv-review-renew.json")
		obs := fileprivacy.Decode(raw)
		return e.PublicPractice(Object{"sourceId": obs["sourceId"], "onboardingVersionId": obs["onboardingVersionId"]}, obs, nil)
	}})
	registerOwnerProducer(WaitRef.Refresh, ownerProducerCase{target: "semantic.proposal.read", run: func(e Engine) Object {
		return (WaitRef{Read: "semantic.proposal.read", Args: Object{"commandKey": "key"}}).Refresh(e, nil)
	}})
	registerOwnerProducer(WaitRef.ResumeCommand, ownerProducerCase{target: "source.analysis.step", run: func(e Engine) Object {
		return (WaitRef{Reason: "ANALYSIS_CONTINUE", Read: "source.analysis.step", Args: Object{"taskId": "task"},
			NotBefore: time.Unix(1, 0).UTC().Format(time.RFC3339)}).ResumeCommand(e)
	}})
}

func checkOwnerProducer(t *testing.T, tc ownerProducerCase) {
	t.Helper()
	now := time.Unix(1800000000, 0).UTC()
	due := now.Add(72 * time.Second)
	e := signedEngine(t, Engine{Now: func() time.Time { return now }, Valid: func(string, Object) bool { return true },
		SavedObservation: func(tool string, _ Object) (orchestration.OwnerObservation, error) {
			if tool != tc.target {
				t.Fatalf("looked up %s, want %s", tool, tc.target)
			}
			if tc.poll {
				return orchestration.OwnerObservation{Due: due, Reason: "TRANSIENT_OWNER_WAIT"}, nil
			}
			return orchestration.OwnerObservation{Due: due}, nil
		}})
	ref := pollTarget(t, e, tc.run(e))
	if ref.Read != tc.target || ref.NotBefore != due.Format(time.RFC3339Nano) {
		t.Fatal("producer ignored persisted request clock", ref)
	}
	now = due
	next := tc.run(e)
	if tc.poll {
		resumed := pollTarget(t, e, next)
		floor := now.Add(time.Duration(orchestration.PollIntervalSeconds) * time.Second)
		if ref.Reason != cmp.Or(tc.reason, AnalysisRunning) || resumed.Reason != ref.Reason || resumed.Read != ref.Read ||
			resumed.NotBefore != floor.Format(time.RFC3339Nano) || !wireArgumentsEqual(ref.Args, resumed.Args) {
			t.Fatal("poll did not preserve the status selector and observe the polling floor", ref, resumed)
		}
		return
	}
	if next["tool"] != ref.Read || next["action"] != "CALL_TOOL" || !CheckedOwnerCall(next) ||
		!wireArgumentsEqual(ref.Args, next["arguments"]) {
		t.Fatal("expired clock did not release the original call", next, ref)
	}
	next["arguments"] = Object{"changed": true}
	if CheckedOwnerCall(next) {
		t.Fatal("witness accepted different arguments")
	}
}

// The engine's private rule builders feed Evaluate. Only manual alternatives
// and already signed waits can construct actions outside its emission boundary.
func TestOwnerContinuationConstructionBoundary(t *testing.T) {
	fset := token.NewFileSet()
	discovered := map[string]bool{}
	for _, dir := range []string{".", "../kernel"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range file.Decls {
				site := filepath.Base(path) + "/package"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					site = filepath.Base(path) + "/" + fn.Name.Name
				}
				ast.Inspect(decl, func(n ast.Node) bool {
					if sel, ok := n.(*ast.SelectorExpr); ok && (sel.Sel.Name == "ownerCall" || sel.Sel.Name == "ownerNext" || sel.Sel.Name == "ownerPoll") &&
						site != "engine.go/ownerCall" && site != "engine.go/ownerPoll" {
						discovered[site] = true
					}
					if bypassesOwnerTiming(site, n) {
						t.Errorf("%s: %s bypasses the owner timing boundary", fset.Position(n.Pos()), site)
					}
					return true
				})
			}
		}
	}
	for site := range discovered {
		if len(ownerProducers[site]) == 0 {
			t.Errorf("unregistered owner producer %s", site)
		}
		for _, tc := range ownerProducers[site] {
			t.Run(site+"/"+tc.target, func(t *testing.T) { checkOwnerProducer(t, tc) })
		}
	}
	for site := range ownerProducers {
		if !discovered[site] {
			t.Errorf("registered producer %s lost its timing boundary", site)
		}
	}
}

func bypassesOwnerTiming(site string, n ast.Node) bool {
	switch v := n.(type) {
	case *ast.ValueSpec:
		return containsCallAlias(v.Values)
	case *ast.AssignStmt:
		if containsCallAlias(v.Rhs) {
			return true
		}
		for _, lhs := range v.Lhs {
			if index, ok := lhs.(*ast.IndexExpr); ok {
				if key, ok := index.Index.(*ast.BasicLit); ok && key.Value == `"action"` {
					return true
				}
			}
		}
	case *ast.KeyValueExpr:
		key, _ := v.Key.(*ast.BasicLit)
		value, _ := v.Value.(*ast.BasicLit)
		if key == nil || key.Value != `"action"` || (value != nil && value.Value != `"CALL_TOOL"` && value.Value != `"POLL"`) {
			return false
		}
		switch site {
		case "engine.go/step":
			return false // The callers of this primitive are checked below.
		case "draft.go/alternative", "engine.go/Block", "engine.go/PermissionDenied", "engine.go/blockedRule", "waitref.go/Block":
			return false // Alternatives for an explicit decision.
		}
		return true
	case *ast.CallExpr:
		switch callee := v.Fun.(type) {
		case *ast.Ident:
			if callee.Name == "alternative" {
				switch site {
				case "csv_terms.go/CSVTermAlternatives", "csv_terms.go/CSVCatalogChoicePage", "csv.go/CSVDecision", "csv.go/CSVKeyDecision", "csv.go/csvLocalOption", "csv.go/withClassSearch", "csv.go/CSVClassRefused", "csv.go/CSVColumnRefused", "csv.go/csvNoProperty", "csv.go/csvResume", "csv_key_return.go/csvAnswer", "csv.go/csvPlanCorrection", "csv_meaning_review.go/meaningPlan", "csv.go/withOtherPlan", "csv_terms.go/csvMissingProperties", "csv_terms.go/csvReread", "batch.go/BatchDecisionNext", "discovery.go/discoveryDecisions", "discovery.go/discoveryChoice", "references.go/referenceDirections", "discovery.go/reformulationOption", "draft.go/draftCreateDecision", "draft.go/draftFailure",
					"draft.go/afterDraftRecoveryRead", "draft.go/installationLimitDecision", "engine.go/failure",
					"summary.go/SummaryNext", "summary.go/ReplanNext", "summary.go/permissionHold",
					"source_api.go/apiFailure", "source_api_conversation.go/apiPractices",
					"source_api_conversation.go/apiConversationResult", "source_api_conversation.go/apiNoticePage":
					return false
				}
				return true
			}
			if callee.Name != "call" && callee.Name != "step" {
				return false
			}
			switch site {
			case "engine.go/evaluate", "engine.go/failure", "engine.go/ownerCall", "engine.go/ownerPoll", "engine.go/call",
				"waitref.go/Issue", "waitref.go/pollNext", "waitref.go/Next",
				"source_api.go/apiCall", "source_api_conversation.go/apiPoll":
				return false
			}
			action, _ := v.Args[0].(*ast.BasicLit)
			return action == nil || action.Value == `"CALL_TOOL"` || action.Value == `"POLL"`
		case *ast.SelectorExpr:
			if callee.Sel.Name == "evaluate" || callee.Sel.Name == "failure" {
				return site != "engine.go/Evaluate" && site != "engine.go/evaluate" && site != "engine.go/failure"
			}
		}
	case *ast.ReturnStmt:
		for _, result := range v.Results {
			if call, ok := result.(*ast.CallExpr); ok {
				if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "alternative" {
					return true
				}
			}
		}
		if site == "engine.go/Evaluate" || site == "engine.go/ownerCall" || site == "engine.go/ownerPoll" {
			guarded := false
			ast.Inspect(v, func(child ast.Node) bool {
				if call, ok := child.(*ast.CallExpr); ok {
					sel, ok := call.Fun.(*ast.SelectorExpr)
					guarded = guarded || (ok && sel.Sel.Name == "ownerNext")
				}
				return true
			})
			return !guarded
		}
	}
	return false
}

func containsCallAlias(values []ast.Expr) bool {
	for _, value := range values {
		if id, ok := ast.Unparen(value).(*ast.Ident); ok && id.Name == "call" {
			return true
		}
	}
	return false
}

func TestOwnerGuardRejectsCallAlias(t *testing.T) {
	for _, bind := range []string{"f := call", "var f = (call)"} {
		file, err := parser.ParseFile(token.NewFileSet(), "alias.go", "package nextstep\nfunc bypass(){"+bind+"; f()}", 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		ast.Inspect(file, func(n ast.Node) bool {
			found = found || bypassesOwnerTiming("alias.go/bypass", n)
			return !found
		})
		if !found {
			t.Fatal("undetected constructor alias", bind)
		}
	}
}
