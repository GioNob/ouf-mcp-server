package orchestration

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The type system protects the shape of a decision. Check what it cannot
// express: bypassing the machine at a dispatch, receipt or budget boundary.
var separateProtocol = map[string]bool{
	// HTTP normalization, storage of owner route clocks, and rendering of
	// already classified codes. All still participate in the consumer census.
	"httpclient.Execute": true, "httpclient.tokenFor": true, "postgres.finishSummary": true,
	"postgres.ClaimAnalysisTask": true, "postgres.Reconcile": true, "nextstep.CSVNext": true, "nextstep.ownerNext": true,
	"analysis.batchOwnerCode": true, "analysis.batchOwnerFailure": true, "analysis.decisionEffect": true, "analysis.rowCall": true, "analysis.Step": true, "analysis.batchFinish": true,
	"kernel.callDiscoveryAdoption": true, "kernel.callSourceAPI": true, "kernel.permissionApplicationRejection": true, "kernel.classifyLink": true,
	"orchestration.ExchangeTransient": true, "orchestration.ObserveOwner": true, "orchestration.AdoptionRefusal": true, "orchestration.Schedule": true, "orchestration.SourceAPITransient": true, "orchestration.sourceAPIReceiptUncertain": true,
	"orchestration.DecideAttempt": true, "orchestration.decideAttempt": true, "orchestration.RateLimited": true, "orchestration.exhausted": true,
}
var attemptSignals = regexp.MustCompile(`^(408|429|502|503|504|StatusTooManyRequests|StatusServiceUnavailable|StatusBadGateway|StatusGatewayTimeout|StatusRequestTimeout|ErrIdempotencyOutcomeUnknown|MaxRetryAttempts|batchBudget|"(OWNER_TIMEOUT|TRANSIENT_OWNER_WAIT|RETRY_WINDOW_UNAVAILABLE|OWNER_OUTCOME_UNCERTAIN|CREDENTIAL_WAIT|ANALYSIS_CLOCK_UNVERIFIED|RETRY_BUDGET_EXHAUSTED)")$`)
var sinks = map[string]string{"FinishTableAdoption": "adoptTableAssessment", "readTableReceipt": "ResolveTableAdoption", "tableRetry": "tableWork", "semanticAttempt": "executeTableReview"}

// A caller can discard a wait without ever spelling Decision or Due. Count
// producer references (including method values), conversions and clocks, even
// inside closures and the legacy protocol exemptions above. A second use in
// an already reviewed function needs its own entry too.
var attemptNames = func() map[string]bool {
	names := map[string]bool{}
	for _, name := range strings.Fields(`
		Decision Due SavedDue ControlDue NotBefore WaitReason RetryAfter OwnerObservation
		BatchMandateError CSVOpeningWait DecisionFromError DecideAttempt decideAttempt
		attemptDecision Diagnosis HoldBinding PauseRoute RateLimited Uncertain BlockCode
		ObserveOwner OwnerDue SavedObservation ReadOwnerObservation ReadDiscoveryObservation
		readOwnerObservation readDiscoveryObservation scanOwnerObservation
		BatchDiscoveryReceipt BatchDecisionAttempt ReadTableDraft readTableHead tablePage
		ReadBatchStart batchStartForRead CSVSnapshot csvHead SaveCSV CSVObserve CSVStep
		BindFileReview checkCSV csvAuthority csvPin csvCall csvAttempt openCSV openCSVCommand
		deliverCSV openingFailure StartBatch finishReaderStart issueBatchMandate prepareBatchProfile readOwnedProfilePage
		VerifyTableMandate verifyTableMandate mandateDecision attemptFailure ownerDecision
		batchDecision delayEffect decisionEffect checkBatchMandate dispatchMandate mandateFailure
		ResolveTableAdoption AdoptTableAssessment ReconcileTableAdoption readTableReceipt
		AssessTableTarget VerifyTableReviewAvailability TableReviewCanResubmit VerifyTableMapping
		verifyTableMapping tableBatchPublications callTableReview executeTableReview semanticAttempt
		reviewRequestFor finishTablePause finishTableReviewFailure TableErrorCode tableMCPError
		rowCall dispatchRowMutation lookupRowReceipt recoverRow readRow proposeRow RowStep
		FinishBatchMandateControl ReserveBatchMandateReceipt RefundReceipt ReceiptAbsent
		RecordBatchMandatePause RecordBatchMandateObservation
		FinishTableReviewEffect FinishBatchWork FinishTableWork
		TableReadWait TableAttemptWait CSVOpening CSVNext BatchStatusNext
		readBatchStart batchClaimHead extendBatchRoutePause tableHeadSQL readOwnerDues
		readProfilePage PlanUnit SummaryAccess readRetryTime DiscoveryContinuation
		SourceAPIReadBudget SourceAPIIntent retryBudget attemptBudget Slow providerWait
		CSVRevision TableDraft BatchMandate BatchWorkResult TableWorkResult
		AttemptOutcome AdmissionDecision WaitRef SafeError csvTokenWait tokenFor
		ServerCheck savedReviewPage logRefusal
		ClaimTableReviewEffect ClaimBatchMandateControl ClaimPendingMandate ClaimTableWork
		ClaimBatchWork ClaimMandatedBatch ClaimBatchDecisionWork ReadTableAssessmentTarget
		ReadTableAdoptionCandidate TableConfirmationItems RecordTableAssessment
		tableNext tableAttemptWait tableBody csvStation rowStation
		callBatchDecision checkDeadline CanAdvance batchPending attachObservation
		Observation Observed RetryAfterSeconds batchReadFailure analysisReadError governedCallErrorResult
		readTableMCP readTableDetail recordAnalysisRead publishedHint admitPublishedStep summaryFailure
		BatchMandateControl BatchRead ClaimAnalysisTask ReadAnalysisSuccessor
		ClaimWaitRead NextMandatedBatch LookupBatchStartCommand SaveBatchMandateStart
		CSVKeyPropertyError TableReviewJob BatchStart BatchWork TableWork
		SaveBatchStart saveBatchStart ReadBatchPage readBatch ReadBatch claimMandateControl
		BuildCSV batchBlocked batchBlock batchCandidateResult batchEffectResult batchDiscoveryResult
		batchPublishedSplit batchReviewEffect tableRetry tableFailure tableWork tableAssessResult
		tablePublishedResults tableBlocked Denied
	`) {
		names[name] = true
	}
	return names
}()

var waitSQL = regexp.MustCompile(`(?i)\b(not_?before|mandate_not_before|due_at|control_due|semantic_due|pause_until|retry_at|owner_due|observation_due)\b`)

func attemptUses(node ast.Node) string {
	var declaration *ast.Ident
	if fn, ok := node.(*ast.FuncDecl); ok {
		declaration = fn.Name
	}
	var uses []string
	ast.Inspect(node, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			if x != declaration && attemptNames[x.Name] {
				uses = append(uses, x.Name)
			}
		case *ast.SelectorExpr:
			switch x.Sel.Name {
			case "execute", "published", "delay", "call":
				uses = append(uses, x.Sel.Name)
			}
			if x.Sel.Name == "Result" {
				if pkg, ok := x.X.(*ast.Ident); ok && pkg.Name == "orchestration" {
					uses = append(uses, "Result")
				}
			}
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok {
				switch sel.Sel.Name {
				case "Action", "Code", "State", "Reason", "Call", "Prepare", "Issue", "ReadStartReceipt", "Expire", "Read", "Dispatch", "Reserve", "Reconcile", "Postpone", "command", "post", "projectRow", "plan":
					uses = append(uses, sel.Sel.Name)
				case "Open":
					if recv, ok := sel.X.(*ast.SelectorExpr); ok && recv.Sel.Name == "signer" {
						uses = append(uses, "Open")
					}
				}
			}
		case *ast.BasicLit:
			if x.Kind == token.STRING {
				switch x.Value {
				case `"notBefore"`, `"transportNotBefore"`, `"ouf/ownerNotBefore"`, `"ouf/ownerObservation"`, `"Retry-After"`:
					uses = append(uses, x.Value)
				default:
					uses = append(uses, waitSQL.FindAllString(x.Value, -1)...)
				}
			}
		}
		return true
	})
	slices.Sort(uses)
	var counts []string
	for len(uses) > 0 {
		end := 1
		for end < len(uses) && uses[end] == uses[0] {
			end++
		}
		name := uses[0]
		if end > 1 {
			name = fmt.Sprintf("%s*%d", name, end)
		}
		counts = append(counts, name)
		uses = uses[end:]
	}
	return strings.Join(counts, " ")
}

func consumerID(f *ast.File, fn *ast.FuncDecl) string {
	name := f.Name.Name + "."
	if fn.Recv != nil {
		t := fn.Recv.List[0].Type
		if p, ok := t.(*ast.StarExpr); ok {
			t = p.X
		}
		if id, ok := t.(*ast.Ident); ok {
			name += id.Name + "."
		}
	}
	return name + fn.Name.Name
}

func attemptViolations(f *ast.File) []token.Pos {
	return inspectAttemptBoundary(f, nil)
}

func inspectAttemptBoundary(f *ast.File, audit func(string, string, token.Pos)) []token.Pos {
	var bad []token.Pos
	check := func(name string, node ast.Node) {
		got := attemptUses(node)
		if got != "" && got != reviewedConsumers[name] {
			bad = append(bad, node.Pos())
		}
		if audit != nil && got != "" {
			audit(name, got, node.Pos())
		}
	}
	for _, decl := range f.Decls {
		if group, ok := decl.(*ast.GenDecl); ok && (group.Tok == token.CONST || group.Tok == token.VAR) {
			for _, spec := range group.Specs {
				value := spec.(*ast.ValueSpec)
				check(f.Name.Name+"."+value.Names[0].Name, value)
			}
		}
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		check(consumerID(f, fn), fn)
		if separateProtocol[f.Name.Name+"."+fn.Name.Name] {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				target := x.Fun
				if sel, ok := target.(*ast.SelectorExpr); ok {
					target = sel.Sel
					if (sel.Sel.Name == "Before" || sel.Sel.Name == "After" || sel.Sel.Name == "Compare" || sel.Sel.Name == "Is") && hasAttemptSignal(x) {
						bad = append(bad, x.Pos())
					}
				}
				if id, ok := target.(*ast.Ident); ok {
					if only := sinks[id.Name]; only != "" && fn.Name.Name != only {
						bad = append(bad, x.Pos())
					}
				}
			case *ast.BasicLit:
				if x.Value == "\"RETRY_BUDGET_EXHAUSTED\"" {
					bad = append(bad, x.Pos())
				}
			case *ast.BinaryExpr:
				if x.Op != token.LAND && x.Op != token.LOR && x.Op != token.ADD && hasAttemptSignal(x) {
					bad = append(bad, x.Pos())
				}
			case *ast.CaseClause:
				for _, item := range x.List {
					if hasAttemptSignal(item) {
						bad = append(bad, item.Pos())
					}
				}

			}
			return true
		})
	}
	return bad
}

func hasAttemptSignal(n ast.Node) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		if found {
			return false
		}
		switch x := n.(type) {
		case *ast.Ident:
			found = attemptSignals.MatchString(x.Name)
		case *ast.BasicLit:
			found = attemptSignals.MatchString(x.Value)
		}
		return !found
	})
	return found
}

func TestAttemptDecisionBoundary(t *testing.T) {
	fset := token.NewFileSet()
	seen := map[string]bool{}
	audit := func(name, got string, pos token.Pos) {
		if seen[name] {
			t.Errorf("%v: duplicate consumer %s", fset.Position(pos), name)
		}
		seen[name] = true
		if want := reviewedConsumers[name]; want != got {
			t.Errorf("%v: classify %s, observed [%s], reviewed [%s]", fset.Position(pos), name, got, want)
		}
	}
	for _, root := range []string{"..", "../../cmd"} {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() && (entry.Name() == "testutil" || entry.Name() == "testdata") {
				return filepath.SkipDir
			}
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, pos := range inspectAttemptBoundary(f, audit) {
				t.Errorf("%v: local attempt decision or unclassified consumer", fset.Position(pos))
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for name := range reviewedConsumers {
		if !seen[name] {
			t.Errorf("stale consumer %s", name)
		}
	}
}

func TestAttemptConsumers(t *testing.T) {
	for _, sample := range []string{
		"_, err := c.CSVStep(ctx,i,s,nil); return err",
		"if err:=analysis.VerifyTableMandate(ctx,s);err!=nil{return denied}",
		"return saved.Due", "return r.Decision", "return d.Action()", "return m.ControlDue",
		"return store.CSVSnapshot(ctx,scope,id,sum)", "return svc.SavedObservation(ctx,i,cap,op,args)",
		"return worker.TableReviewCanResubmit(ctx,i,sum,d)",
		"var r analysis.CSVRevision;return r.State",
		"return func(){ _,_=c.CSVStep(ctx,i,s,nil) }",
		"return store.Query(ctx, \"select due_at from jobs\")",
		"return store.Query(ctx, \"select task->>'notBefore' from tasks\")",
		"return d.Denied()", "return d.Reason()", "return d.Code()", "return d.State()", "return g.ReadStartReceipt(ctx,in)",
		"_, _, err := w.execute(ctx,i,sum,job,limits); return err",
		"return store.ReadBatchPage(ctx,scope,id)", "var s analysis.BatchStart;return s.ID",
		"return w.published", "return w.delay", "return BuildCSV(d,items,r,prev)",
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "probe.go", "package kernel; func unclassified(){"+sample+"}", 0)
		if err != nil || len(attemptViolations(f)) == 0 {
			t.Errorf("unclassified consumer accepted: %s (%v)", sample, err)
		}
	}
	for _, extra := range []string{"", "orchestration.OwnerDue()", "_ = saved.Due"} {
		src := "package analysis; func readRetryTime(){ orchestration.OwnerDue(); " + extra + " }"
		f, err := parser.ParseFile(token.NewFileSet(), "probe.go", src, 0)
		if err != nil || (len(attemptViolations(f)) != 0) != (extra != "") {
			t.Errorf("reviewed caller, extra %q: %v", extra, err)
		}
	}
}

func TestAttemptBoundaryRejectsLocalClassifiers(t *testing.T) {
	for path, source := range map[string]string{
		"batch_worker.go":         "package analysis; func execute(){if r.Status==503{return}}",
		"profile_analysis.go":     "package kernel; func registerAnalysisTool(){switch status{case http.StatusTooManyRequests:return}}",
		"helper.go":               "package analysis; func budget(){if now.After(start.Add(batchBudget)){return}}",
		"service.go":              "package orchestration; func Call(){if 502==status{return}}",
		"table_review_effect.go":  "package analysis; func runTableReviewEffect(){if n>=MaxRetryAttempts{return}}",
		"batch_mandate_worker.go": "package analysis; func runMandateControl(){if !now.Before(start.Add(batchBudget)){return}}",
	} {
		f, err := parser.ParseFile(token.NewFileSet(), path, source, 0)
		if err != nil || len(attemptViolations(f)) == 0 {
			t.Errorf("%s: missed classifier (%v)", path, err)
		}
	}
}
