package analysis

import (
	"bytes"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func rowV2Fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("../../contracts/ouf.row-model.v2/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRowModelV2Negotiation(t *testing.T) {
	v1, v2 := RowContracts{}, rowV2Contracts()
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "")
	if v2.Enabled() || !v1.Enabled() {
		t.Fatal("default profile")
	}
	t.Setenv(manifest.RowModelV2Setting, "true")
	if !v2.Enabled() || !v1.Enabled() || v1.contract() != rowV1 {
		t.Fatal("profile promotion")
	}
	v2.Bundle = ""
	if v2.Enabled() {
		t.Fatal("incomplete triple")
	}
	t.Setenv(manifest.RowModelSetting, "false")
	if rowV2Contracts().Enabled() {
		t.Fatal("base switch bypassed")
	}
}

func TestRowModelV2Receipts(t *testing.T) {
	v := previewObject(rowV2Fixture(t, "intento"))
	lookup := v["reconcile"].(map[string]any)
	hash, err := mutationHash("PROPOSE", v["propose"].(map[string]any))
	if err != nil || hash != lookup["requestHash"] {
		t.Fatal(hash, err)
	}
	for _, tc := range []struct {
		status string
		extra  map[string]any
		want   error
	}{
		{"UNKNOWN", nil, ErrUnavailable}, {"PENDING", nil, ErrUnavailable},
		{"UNKNOWN", map[string]any{"version": 1}, ErrProfile},
		{"REJECTED", map[string]any{"code": "DENIED"}, ErrConflict},
		{"REJECTED", map[string]any{"code": "IDEMPOTENCY_KEY_REUSE"}, ErrKeyReuse},
		{"REJECTED", nil, ErrProfile}, {"SUCCEEDED", nil, ErrProfile},
		{"SUCCEEDED", map[string]any{"practiceRef": v["propose"].(map[string]any)["practiceRef"], "state": "PROJECTED", "version": 3}, nil},
		{"PENDING", map[string]any{"requestHash": "wrong"}, ErrKeyReuse},
	} {
		body := map[string]any{"status": tc.status, "requestHash": hash}
		for k, x := range tc.extra {
			body[k] = x
		}
		raw, _ := json.Marshal(body)
		if _, err := ownerReceipt(raw, hash); err != tc.want {
			t.Fatal(tc.status, err)
		}
	}
}

func BenchmarkRowModelV2Compare(b *testing.B) {
	raw, err := os.ReadFile("../../contracts/ouf.row-model.v2/casi-riferimento/prima.json")
	var fixture struct{ Model json.RawMessage }
	var model RowModel
	if err != nil || json.Unmarshal(raw, &fixture) != nil || json.Unmarshal(fixture.Model, &model) != nil {
		b.Fatal(err)
	}
	var samples []time.Duration
	for b.Loop() {
		at := time.Now()
		m, err := parseRowModel(fixture.Model, model.Catalog, rowV2)
		if err != nil {
			b.Fatal(err)
		}
		result := RowResult{Model: m, Progress: m.progress()}
		if _, err = json.Marshal(result.Items(RowAction{View: "COMPARE"})); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(at))
	}
	slices.Sort(samples)
	b.ReportMetric(float64(samples[(len(samples)*99-1)/100].Microseconds()), "us/p99")
}

func TestRowModelV2Vectors(t *testing.T) {
	var hashes map[string]string
	if err := json.Unmarshal(rowV2Fixture(t, "impronte"), &hashes); err != nil || len(hashes) != 51 {
		t.Fatal(err)
	}
	for f, want := range hashes {
		raw := rowV2Fixture(t, f[:len(f)-5])
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var x any
		if !ValidEvidenceJSON(raw) || d.Decode(&x) != nil {
			t.Fatal(f)
		}
		if got, err := rowHash(x); err != nil || got != want {
			t.Fatal(f, got, err)
		}
	}
	if _, err := contracts.RowModelV2Schema(); err != nil {
		t.Fatal(err)
	}
	raw := rowV2Fixture(t, "catalogo")
	var catalog RowCatalog
	if err := json.Unmarshal(raw, &catalog); err != nil {
		t.Fatal(err)
	}
	catalog.Hash, _ = rowHash(previewObject(raw))
	var p RowProgress
	for _, name := range []string{"csv", "csv-errore", "esclusione", "array", "array-errore", "decimali", "liste", "prima", "rettifica", "attesa", "numero", "composizione"} {
		var v struct{ Model json.RawMessage }
		if name == "numero" || name == "composizione" {
			v.Model = rowV2Fixture(t, "esempi/"+name)
		} else if err := json.Unmarshal(rowV2Fixture(t, "casi-riferimento/"+name), &v); err != nil {
			t.Fatal(err)
		}
		m, err := parseRowModel(v.Model, catalog, rowV2)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if _, err := ParseRowModel(v.Model, catalog); err == nil {
			t.Fatal("v2 downgrade")
		}
		switch name {
		case "liste":
			for _, view := range []string{"SEARCH", "COMPARE"} {
				rows := (RowResult{Model: m}).Items(RowAction{View: view})
				if len(rows) != 3 || rows[1]["nativeList"].(map[string]any)["scope"] != "serie" || rows[2]["nativeList"].(map[string]any)["listField"] != "lista" || len(rows[1]["evidence"].([]map[string]any)) != 2 {
					t.Fatal(rows)
				}
				wire, _ := json.Marshal(rows)
				if bytes.Contains(wire, []byte("observed")) || bytes.Contains(wire, []byte("frequenciesHash")) {
					t.Fatal("CSV observations exposed")
				}
			}
		case "prima":
			if m.AlternativeHash(0) != previewObject(rowV2Fixture(t, "intento"))["propose"].(map[string]any)["readingHash"] {
				t.Fatal("reading hash")
			}
			p = m.progress()
			if p.Contracts != rowV2Contracts() {
				t.Fatal("lost triple")
			}
		case "rettifica", "attesa":
			p.Current.Station = "THS"
			p.Current.ReadingHash = p.PlanHash
			if name == "rettifica" {
				ch := m.Plan.Change
				ch.Kind = "UNKNOWN"
				if _, err := p.reconcile(m); err == nil {
					t.Fatal("unknown altered facts")
				}
				ch.Kind = "ATTESTED"
				recheck := ch.Recheck
				ch.Recheck = ch.Fields
				if _, err := p.reconcile(m); err == nil {
					t.Fatal("omitted dependent")
				}
				ch.Recheck = recheck
			}
			p, err = p.reconcile(m)
			if err != nil {
				t.Error(name, err)
			}
		}
	}
	for _, name := range []string{"ambigui", "residui", "v1", "lettore", "mix", "dipendenza", "ambito", "copertura", "decimale", "passo", "input"} {
		if _, err := parseRowModel(rowV2Fixture(t, "esempi/no-"+name), catalog, rowV2); err == nil {
			t.Error("accepted", name)
		}
	}
}
