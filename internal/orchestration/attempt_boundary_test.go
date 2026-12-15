package orchestration

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The type system protects the shape of a decision. Check what it cannot
// express: bypassing the machine at a dispatch, receipt or budget boundary.
var separateProtocol = map[string]bool{
	"analysis.batchOwnerCode": true, "analysis.batchOwnerFailure": true, "analysis.decisionEffect": true, "analysis.rowCall": true, "analysis.Step": true, "analysis.batchFinish": true,
	"kernel.callDiscoveryAdoption": true, "kernel.callSourceAPI": true, "kernel.permissionApplicationRejection": true, "kernel.classifyLink": true,
	"orchestration.ObserveOwner": true, "orchestration.AdoptionRefusal": true, "orchestration.Schedule": true, "orchestration.SourceAPITransient": true, "orchestration.sourceAPIReceiptUncertain": true,
	"orchestration.DecideAttempt": true, "orchestration.decideAttempt": true, "orchestration.RateLimited": true, "orchestration.exhausted": true,
}
var attemptSignals = regexp.MustCompile(`^(408|429|502|503|504|StatusTooManyRequests|StatusServiceUnavailable|StatusBadGateway|StatusGatewayTimeout|StatusRequestTimeout|ErrIdempotencyOutcomeUnknown|MaxRetryAttempts|batchBudget|"(OWNER_TIMEOUT|TRANSIENT_OWNER_WAIT|RETRY_WINDOW_UNAVAILABLE|OWNER_OUTCOME_UNCERTAIN|CREDENTIAL_WAIT|ANALYSIS_CLOCK_UNVERIFIED|RETRY_BUDGET_EXHAUSTED)")$`)
var sinks = map[string]string{"FinishTableAdoption": "adoptTableAssessment", "readTableReceipt": "ResolveTableAdoption", "tableRetry": "tableWork", "semanticAttempt": "executeTableReview"}

func attemptViolations(f *ast.File) []token.Pos {
	var bad []token.Pos
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || separateProtocol[f.Name.Name+"."+fn.Name.Name] {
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
	for _, dir := range []string{"../analysis", "../kernel", "../recovery", "."} {
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range files {
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, pos := range attemptViolations(f) {
				t.Errorf("%v: local attempt decision", fset.Position(pos))
			}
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
