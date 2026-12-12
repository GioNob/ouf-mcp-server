package analysis

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func rowFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("../../contracts/ouf.row-model.v1", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestRowModelVectors(t *testing.T) {
	hash, err := rowHash(previewObject(rowFixture(t, "catalogo")))
	if err != nil {
		t.Fatal(err)
	}
	var catalog RowCatalog
	if err = json.Unmarshal(rowFixture(t, "catalogo"), &catalog); err != nil {
		t.Fatal(err)
	}
	catalog.Hash = hash
	var reasons map[string]struct{ Code string }
	if err = json.Unmarshal(rowFixture(t, "esempi/motivi"), &reasons); err != nil {
		t.Fatal(err)
	}
	for name, why := range reasons {
		_, err := ParseRowModel(rowFixture(t, "esempi/"+name[:len(name)-5]), catalog)
		if err == nil || why.Code != "" && err.Error() != why.Code || why.Code == "" && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want %s", name, err, why.Code)
		}
	}
	var p RowProgress
	for _, name := range []string{"csv", "csv-errore", "esclusione", "array", "array-errore", "prima", "rettifica", "attesa"} {
		var v struct {
			Model    json.RawMessage
			Expected struct {
				Export, Verification string
				Errors               []string
				Obligations          []struct{ Controllo string }
			}
		}
		if err = json.Unmarshal(rowFixture(t, "casi-riferimento/"+name), &v); err != nil {
			t.Fatal(err)
		}
		m, err := ParseRowModel(v.Model, catalog)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		status := v.Expected.Verification
		if v.Expected.Export != "" {
			status = v.Expected.Export
		}
		var failures, obligations, want []string
		for _, rule := range m.Result.Rules {
			if rule.Status == "DEFERRED" {
				obligations = append(obligations, rule.Obligation)
			}
			if rule.Status == "FAIL" {
				failures = append(failures, rule.Counterexample)
			}
		}
		for _, o := range v.Expected.Obligations {
			want = append(want, o.Controllo)
		}
		if status != m.Result.Status || !slices.Equal(failures, v.Expected.Errors) || !slices.Equal(obligations, want) {
			t.Fatalf("%s: wrong result", name)
		}
		if name != "csv-errore" && name != "array-errore" {
			example, err := ParseRowModel(rowFixture(t, "esempi/"+name), catalog)
			if err != nil || example.Result.Binding != m.Result.Binding {
				t.Fatalf("%s: %v", name, err)
			}
		}
		switch name {
		case "prima":
			p = m.progress()
		case "rettifica", "attesa":
			p.Current.Station = "THS"
			p.Current.ReadingHash = p.PlanHash
			if name == "rettifica" {
				recheck := m.Plan.Change.Recheck
				m.Plan.Change.Recheck = m.Plan.Change.Fields
				if _, err := p.reconcile(m); err == nil {
					t.Error("incomplete recheck accepted")
				}
				m.Plan.Change.Recheck = recheck
			}
			p, err = p.reconcile(m)
			if err != nil {
				t.Fatal(name, err)
			}
		}
	}
	if p.Current.Station != "ATTESA_LOTTO" {
		t.Fatal(p.Current)
	}
}

func TestRowModelCanonical(t *testing.T) {
	h, err := rowHash(previewObject([]byte(`{"z":[1,true,null],"è":"<&>"}`)))
	if err != nil || h != "sha256:cb1027a6388d9102fac977f5c41bae20c0272c273b3b3c48bfb4c271a69e54fd" {
		t.Fatal(h, err)
	}
	for _, n := range []json.Number{"1.0", "1e0", "9007199254740992", "-9007199254740992"} {
		if _, err = rowHash(n); err == nil {
			t.Fatal(n)
		}
	}
}
