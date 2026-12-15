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

// A new classifier must fail even when added in a new helper file.
func TestAttemptDecisionBoundary(t *testing.T) {
	// Other protocols have independent decision tables. New production files
	// are covered by default, even when their names do not contain "csv".
	other := regexp.MustCompile("^(analysis/(batch_effect|batch_worker|published_step|service|summary)|kernel/(analysis_summary|discovery_adoption|kernel|profile_analysis|recovery_link|source_api|wait)|orchestration/(owner_due|service|source_api))\\.go$")
	events := regexp.MustCompile(`^(408|429|502|503|504|"(OWNER_TIMEOUT|TRANSIENT_OWNER_WAIT|RETRY_WINDOW_UNAVAILABLE|OWNER_OUTCOME_UNCERTAIN|CREDENTIAL_WAIT|ANALYSIS_CLOCK_UNVERIFIED)")$`)
	sinks := map[string]string{"FinishTableAdoption": "adoptTableAssessment", "readTableReceipt": "ResolveTableAdoption", "tableRetry": "tableWork", "semanticAttempt": "executeTableReview"}
	forbidden := regexp.MustCompile("(?i)^(mandateTransient|batchTransient|StatusTooManyRequests|StatusServiceUnavailable|StatusBadGateway|StatusRequestTimeout|ErrIdempotencyOutcomeUnknown)$")
	fset := token.NewFileSet()
	for _, dir := range []string{"../analysis", "../kernel", "."} {
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range files {
			name := entry.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || dir == "." && name == "attempt.go" {
				continue
			}
			f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			scoped := !other.MatchString(f.Name.Name + "/" + name)
			var caller string
			ast.Inspect(f, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.FuncDecl:
					caller = x.Name.Name
				case *ast.CallExpr:
					if sel, ok := x.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "TableAssessNext" {
						return false
					} // continuation label
					target := x.Fun
					if sel, ok := target.(*ast.SelectorExpr); ok {
						target = sel.Sel
					}
					if id, ok := target.(*ast.Ident); ok {
						if only, guarded := sinks[id.Name]; guarded && caller != only {
							t.Errorf("%v: %s outside %s", fset.Position(x.Pos()), id.Name, only)
						}
					}
					if fn, ok := x.Fun.(*ast.Ident); ok && fn.Name == "fail" && name == "analysis_table_draft.go" {
						return false
					} // HTTP response writer
				case *ast.Ident:
					if scoped && forbidden.MatchString(x.Name) {
						t.Errorf("%v: local attempt classification %s", fset.Position(x.Pos()), x.Name)
					}
				case *ast.BinaryExpr:
					// The v1 row protocol and the generic denial renderer also
					// compare HTTP status, independently of CSV attempts.
					if scoped && !(name == "row_owner.go" && caller == "rowCall") &&
						!(name == "acquisition_denial.go" && caller == "ownerDenialResult") {
						if sel, ok := x.X.(*ast.SelectorExpr); ok && sel.Sel.Name == "Status" {
							if lit, ok := x.Y.(*ast.BasicLit); ok && lit.Kind == token.INT && caller != "Unwrap" {
								t.Errorf("%v: local status decision", fset.Position(x.Pos()))
							}
						}
					}
				case *ast.CompositeLit:
					typ := x.Type
					if sel, ok := typ.(*ast.SelectorExpr); ok {
						typ = sel.Sel
					}
					if id, ok := typ.(*ast.Ident); ok && id.Name == "AttemptDecision" {
						t.Errorf("%v: decision outside table", fset.Position(x.Pos()))
					}
				case *ast.BasicLit:
					if scoped && events.MatchString(x.Value) {
						t.Errorf("%v: local classification %s", fset.Position(x.Pos()), x.Value)
					}
				}
				return true
			})
		}
	}
}
