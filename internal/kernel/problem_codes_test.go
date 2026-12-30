package kernel

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// With the switch off a code of the CSV versions stays as masked as before.
func TestCSVVersionCodesNeedTheSwitch(t *testing.T) {
	codes := []string{"CSV_AUTHORITY", "CSV_DRIFT", "CSV_BASE_CHANGED", "CSV_KEY_CHANGE", "CSV_ROLE", "CSV_PROFILE", "UDP_LOT_TOO_LARGE", "PUBLISHED_DATA_CHANGED", "BUDGET_EXHAUSTED", "CSV_OPENING_OVER", "CSV_OPENING_RESUMED"}
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting} {
		t.Setenv(k, "true")
	}
	for _, on := range []string{"", "true"} {
		t.Setenv(manifest.CSVVersionSetting, on)
		for _, code := range codes {
			want := code
			if on == "" {
				want = "OWNER_REQUEST_FAILED"
			}
			if got := chatProblemCode(code); got != want {
				t.Errorf("switch %q: %s shown as %s", on, code, got)
			}
		}
	}
}

// Inspect the consumers independently of the projection. A new comparison
// must fail by name until the code has been reviewed for disclosure.
func TestChatProblemCodes(t *testing.T) {
	for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVVersionSetting, manifest.ReferencesSetting} {
		t.Setenv(k, "true")
	}
	check := func(code string) {
		if code != "" && chatProblemCode(code) != code {
			t.Errorf("missing %s", code)
		}
	}
	m, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	rules := m.NextErrors
	for _, p := range m.NextPolicies {
		rules = append(rules, p.Rules...)
	}
	for _, r := range rules {
		for _, code := range strings.Split(r.When["code"], "|") {
			check(code)
		}
	}
	for _, code := range []string{"PRIVATE_CELL_255N", "SEM_REVIEW_BATCH_PRIVATE_CELL", "SECRET_WINDOW_BUDGET_EXHAUSTED", "CSV_PRIVATE", "a free value"} {
		if chatProblemCode(code) != "OWNER_REQUEST_FAILED" {
			t.Errorf("unrecognized %q passed", code)
		}
	}
	files := map[*ast.File]string{}
	values := map[string]string{}
	mapsByName := map[string]*ast.CompositeLit{}
	literal := func(x ast.Expr) string {
		if l, ok := x.(*ast.BasicLit); ok && l.Kind == token.STRING {
			s, _ := strconv.Unquote(l.Value)
			return s
		}
		return ""
	}
	for _, pkg := range []string{"kernel", "nextstep", "orchestration", "analysis"} {
		paths, err := filepath.Glob("../" + pkg + "/*.go")
		if err != nil || len(paths) == 0 {
			t.Fatal(pkg, err)
		}
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			if pkg != "analysis" {
				files[f] = pkg
			}
			for _, decl := range f.Decls {
				d, ok := decl.(*ast.GenDecl)
				if !ok {
					continue
				}
				for _, spec := range d.Specs {
					v, ok := spec.(*ast.ValueSpec)
					if !ok || len(v.Values) != 1 {
						continue
					}
					x := v.Values[0]
					if dict, ok := x.(*ast.CompositeLit); ok {
						mapsByName[pkg+"."+v.Names[0].Name] = dict
					}
					if call, ok := x.(*ast.CallExpr); ok && len(call.Args) == 1 {
						x = call.Args[0]
					}
					values[pkg+"."+v.Names[0].Name] = literal(x)
				}
			}
		}
	}
	isCode := func(x ast.Expr) bool {
		var name string
		switch v := x.(type) {
		case *ast.Ident:
			name = v.Name
		case *ast.SelectorExpr:
			name = v.Sel.Name
		case *ast.IndexExpr:
			name = literal(v.Index)
		case *ast.TypeAssertExpr:
			if idx, ok := v.X.(*ast.IndexExpr); ok {
				name = literal(idx.Index)
			}
		}
		return strings.EqualFold(name, "code") || strings.HasSuffix(name, "Code") || name == "error_code"
	}
	for f, pkg := range files {
		resolve := func(x ast.Expr) string {
			if call, ok := x.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" {
					x = sel.X
				}
			}
			switch v := x.(type) {
			case *ast.Ident:
				return values[pkg+"."+v.Name]
			case *ast.SelectorExpr:
				if p, ok := v.X.(*ast.Ident); ok {
					return values[p.Name+"."+v.Sel.Name]
				}
			}
			return literal(x)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.FuncDecl:
				return v.Name.Name != "chatProblemCode"
			case *ast.IndexExpr:
				if !isCode(v.Index) {
					break
				}
				var dict *ast.CompositeLit
				switch x := v.X.(type) {
				case *ast.CompositeLit:
					dict = x
				case *ast.Ident:
					dict = mapsByName[pkg+"."+x.Name]
				}
				if dict != nil {
					for _, pair := range dict.Elts {
						if kv, ok := pair.(*ast.KeyValueExpr); ok {
							check(resolve(kv.Key))
						}
					}
				}
			case *ast.RangeStmt:
				if list, ok := v.X.(*ast.CompositeLit); ok {
					if typ, ok := list.Type.(*ast.ArrayType); ok {
						if elem, ok := typ.Elt.(*ast.Ident); ok && elem.Name == "error" {
							for _, item := range list.Elts {
								check(resolve(item))
							}
						}
					}
				}
			case *ast.BinaryExpr:
				if v.Op == token.EQL || v.Op == token.NEQ {
					if isCode(v.X) {
						check(resolve(v.Y))
					}
					if isCode(v.Y) {
						check(resolve(v.X))
					}
				}
			case *ast.SwitchStmt:
				prefix := ""
				if !isCode(v.Tag) {
					call, ok := v.Tag.(*ast.CallExpr)
					if !ok || len(call.Args) != 2 || !isCode(call.Args[0]) {
						break
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "TrimPrefix" {
						break
					}
					prefix = literal(call.Args[1])
				}
				for _, stmt := range v.Body.List {
					for _, expr := range stmt.(*ast.CaseClause).List {
						if code := resolve(expr); code != "" {
							check(code)
							check(prefix + code)
						}
					}
				}
			}
			return true
		})
	}
}
