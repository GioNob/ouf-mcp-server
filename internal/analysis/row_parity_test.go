package analysis

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// These are the Python labels in the frozen exports. They are never used to
// construct the Go projection, which starts from the owner's model only.
type pythonField struct {
	Ruolo, Iri, Lettore, Verdetto, DataAccessLabel string
	Valori                                         map[string]string
	Percorso                                       []struct {
		Proprieta, Classe string
		Inverso           bool
	}
}
type pythonCase struct {
	Input    json.RawMessage
	Model    json.RawMessage
	Expected struct {
		Verification, Export string
		Errors               []string
		Obligations          []struct{ Controllo string }
		Mapping              map[string]pythonField
	}
}

func comparePython(t *testing.T, c pythonCase, m *RowModel) (string, string) {
	t.Helper()
	e := c.Expected
	want := e.Verification
	if e.Export != "" {
		want = e.Export
	}
	var failed, pending, obligations []string
	for _, r := range m.Result.Rules {
		switch r.Status {
		case "FAIL":
			failed = append(failed, r.Counterexample)
		case "DEFERRED":
			pending = append(pending, r.Obligation)
		}
	}
	for _, o := range e.Obligations {
		obligations = append(obligations, o.Controllo)
	}
	if !slices.Equal(failed, e.Errors) || !slices.Equal(pending, obligations) {
		t.Errorf("rules %v %v vs %v %v", failed, pending, e.Errors, obligations)
	}
	var pins struct {
		Plan struct {
			ValueMaps []struct {
				ValueMapRef string
				Definition  struct {
					Entries []struct{ Code, Concept string }
				}
			}
			Leaves []struct{ ValueMapRef, Verdict string }
		}
	}
	if len(c.Input) == 0 || json.Unmarshal(c.Model, &pins) != nil {
		t.Fatal("missing input or model")
	}
	r := RowResult{Model: m, Progress: m.progress()}
	rows := r.Items(RowAction{View: "COMPARE"})
	seen := map[string]bool{}
	for i, item := range rows {
		f := item["field"].(string)
		w, found := e.Mapping[f]
		if !found || seen[f] {
			t.Fatalf("unexpected field %s", f)
		}
		seen[f] = true
		primary := item["primary"].(map[string]any)
		target := primary["target"].(map[string]any)
		iri, _ := target["propertyIri"].(string)
		role := map[any]string{"IDENTITY": "identita", "PROPERTY": "proprieta", "CONCEPT": "valore_vocabolario"}[target["role"]]
		reader := ""
		if role == "proprieta" {
			reader = map[any]string{"IDENTITY": "testo", "INTEGER_V1": "intero", "DATETIME_ISO_OFFSET_V1": "istante", "DECIMAL_DOT_V1": "decimale"}[primary["reader"]]
		}
		if primary["action"] == "EXCLUDE" {
			role = "escluso"
		}
		if n, ok := item["nativeList"].(map[string]any); ok {
			if n["kind"] == "LIST" {
				role, iri = "lista_locale", ""
			} else {
				role = "concetto_locale"
			}
		}
		verdict := pins.Plan.Leaves[i].Verdict
		if m.Contract == rowV2 {
			verdict = item["verdict"].(string)
		}
		if role != w.Ruolo || iri != w.Iri || reader != w.Lettore || verdict != w.Verdetto || item["dataAccessLabel"] != w.DataAccessLabel {
			t.Errorf("%s: %s %s %s %s vs %+v", f, role, iri, reader, verdict, w)
		}
		path := primary["path"].([]map[string]any)
		if len(path) != len(w.Percorso) {
			t.Fatalf("path %s", f)
		}
		for j, step := range path {
			wantStep := w.Percorso[j]
			if step["propertyIri"] != wantStep.Proprieta || step["classIri"] != wantStep.Classe || (step["direction"] == "INVERSE") != wantStep.Inverso {
				t.Errorf("path %s step %d", f, j)
			}
		}
		values := map[string]string{}
		for _, pin := range pins.Plan.ValueMaps {
			if pin.ValueMapRef == pins.Plan.Leaves[i].ValueMapRef {
				for _, entry := range pin.Definition.Entries {
					values[entry.Code] = entry.Concept
				}
			}
		}
		if !maps.Equal(values, w.Valori) {
			t.Errorf("value map %s", f)
		}
	}
	summary := func(status string, fields, errors, obligations int) string {
		return fmt.Sprintf("%s / %d / %d / %d", status, fields, errors, obligations)
	}
	return summary(want, len(e.Mapping), len(e.Errors), len(e.Obligations)), summary(m.Result.Status, len(rows), len(failed), len(pending))
}

func TestRowPythonParity(t *testing.T) {
	verifyRowHashes(t)
	var matrix strings.Builder
	matrix.WriteString("versione\tcaso\tatteso\tosservato\tscarto\n")
	for _, version := range []string{rowV1, rowV2} {
		read := rowFixture
		count := 8
		if version == rowV2 {
			read = rowV2Fixture
			count = 10
		}
		raw := read(t, "catalogo")
		var catalog RowCatalog
		if err := json.Unmarshal(raw, &catalog); err != nil {
			t.Fatal(err)
		}
		catalog.Hash, _ = rowHash(previewObject(raw))
		record := func(name, want, got string) {
			delta := "0"
			if want != got {
				delta = "DIFF"
				t.Errorf("%s %s: %s != %s", version, name, got, want)
			}
			fmt.Fprintf(&matrix, "%s\t%s\t%s\t%s\t%s\n", version, name, want, got, delta)
		}
		files, err := filepath.Glob("../../contracts/" + version + "/casi-riferimento/*.json")
		if err != nil || len(files) != count {
			t.Fatal(version, len(files), err)
		}
		for _, file := range files {
			name := strings.TrimSuffix(filepath.Base(file), ".json")
			var c pythonCase
			if err = json.Unmarshal(read(t, "casi-riferimento/"+name), &c); err != nil {
				t.Fatal(err)
			}
			m, err := parseRowModel(c.Model, catalog, version)
			if err != nil {
				t.Fatal(version, name, err)
			}
			want, got := comparePython(t, c, m)
			record(name, want, got)
		}
		var reasons map[string]struct{ Code, Error, Base string }
		if err = json.Unmarshal(read(t, "esempi/motivi"), &reasons); err != nil {
			t.Fatal(err)
		}
		examples, err := filepath.Glob("../../contracts/" + version + "/esempi/*.json")
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range examples {
			base := filepath.Base(file)
			if base == "motivi.json" {
				continue
			}
			name := strings.TrimSuffix(base, ".json")
			why, negative := reasons[base]
			want := "OK"
			if negative {
				want = why.Code
				if want == "" {
					want = why.Error
				}
				if want == "" {
					want = "SCHEMA"
				}
			}
			owner := name
			if negative {
				owner = why.Base
			}
			if strings.HasPrefix(owner, "bundle-") || strings.HasPrefix(owner, "esito") {
				task := "32/34 bundle"
				if strings.HasPrefix(owner, "esito") {
					task = "34/35 esito"
				}
				fmt.Fprintf(&matrix, "%s\tesempi/%s\t%s\tH verificata, %s\tN/D\n", version, name, want, task)
				continue
			}
			_, err := parseRowModel(read(t, "esempi/"+name), catalog, version)
			got := "OK"
			if errors.Is(err, ErrInvalid) {
				got = "SCHEMA"
			} else if err != nil {
				got = err.Error()
			}
			record("esempi/"+name, want, got)
		}
	}
	for _, lot := range []string{"lotto-sintetico", "lotto-duplicato"} {
		fmt.Fprintf(&matrix, "ouf.row-model.v2\t%s\tlotto\tH verificata, 34/35 RAW e visibilità\tN/D\n", lot)
	}
	v := previewObject(rowV2Fixture(t, "intento"))
	got, err := mutationHash("PROPOSE", v["propose"].(map[string]any))
	if err != nil {
		t.Fatal(err)
	}
	want := v["reconcile"].(map[string]any)["requestHash"].(string)
	if got != want {
		t.Fatal("intent digest")
	}
	fmt.Fprintf(&matrix, "ouf.row-model.v2\tintento\t%s\t%s\t0\n", want, got)
	if t.Failed() {
		return
	}
	path := "../../evidence/row-33/parity.tsv"
	if os.Getenv("MCP_TEST_ROW_MATRIX") == "1" {
		if err := os.WriteFile(path, []byte(matrix.String()), 0600); err != nil {
			t.Fatal(err)
		}
	}
	saved, err := os.ReadFile(path)
	if err != nil || strings.ReplaceAll(string(saved), "\r\n", "\n") != matrix.String() {
		t.Fatal("matrix differs", err)
	}
}
