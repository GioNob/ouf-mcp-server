package analysis

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func columnExample(t *testing.T) (columnRequest, []byte) {
	t.Helper()
	var example struct{ Request, Response json.RawMessage }
	data, err := os.ReadFile("testdata/column_batch.json")
	var req columnRequest
	if err != nil || json.Unmarshal(data, &example) != nil || json.Unmarshal(example.Request, &req) != nil {
		t.Fatal("example")
	}
	raw, _ := json.Marshal(req)
	if !reflect.DeepEqual(previewObject(raw), previewObject(example.Request)) {
		t.Fatal("request shape")
	}
	return req, example.Response
}

func TestColumnMeaningContract(t *testing.T) {
	q, body := columnExample(t)
	rows, err := q.decode(body, 262144)
	if err != nil || len(rows) != 2 || rows[1].State != "NONE" || len(rows[0].Hits) != 1 || len(rows[0].Hits[0].Path) != 3 {
		t.Fatal("response shape", err)
	}
	hit := rows[0].Hits[0]
	if len(hit.explain().Reasons) != 2 || strings.Contains(hit.explain().Explanation, "CLASS_LABEL") {
		t.Fatal("reason translation")
	}
	if _, err = q.decode(body, int64(len(body)-1)); err == nil {
		t.Fatal("response budget")
	}
	for _, edit := range []func(csvObject, csvObject, csvObject){
		func(o, r, h csvObject) { o["ruleVersion"] = "other" },
		func(o, r, h csvObject) { o["publicationSetId"] = "invalid" },
		func(o, r, h csvObject) { o["results"] = []any{r, r} },
		func(o, r, h csvObject) { r["state"] = "NONE" },
		func(o, r, h csvObject) { r["complete"] = false },
		func(o, r, h csvObject) { r["hasMore"] = nil },
		func(o, r, h csvObject) { r["hits"] = []any{h, h} },
		func(o, r, h csvObject) { h["extra"] = true },
		func(o, r, h csvObject) { h["reader"] = "UNKNOWN" },
		func(o, r, h csvObject) { h["label"] = h["semanticId"] },
		func(o, r, h csvObject) { h["path"] = []any{h["semanticId"], h["semanticId"]} },
		func(o, r, h csvObject) { h["score"] = 13001 },
		func(o, r, h csvObject) { h["reasons"] = []string{"PROPERTY_LABEL", "PROPERTY_LABEL"} },
		func(o, r, h csvObject) { h["reasons"] = []string{"OTHER"} },
		func(o, r, h csvObject) { delete(h, "revisionId") },
	} {
		obj := previewObject(body)
		r := obj["results"].([]any)[0].(csvObject)
		h := r["hits"].([]any)[0].(csvObject)
		edit(obj, r, h)
		bad, _ := json.Marshal(obj)
		if _, err = q.decode(bad, 262144); err == nil {
			t.Fatal("invalid reply accepted")
		}
	}
}

func TestColumnMeaningReaderCounts(t *testing.T) {
	_, s, _, _, _ := columnRun(t, 3)
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv(readerSetting, "true")
	b := s.draft.Start.CSV
	b.Pin.Extensions = []string{"ouf.codelist.v1"}
	src := previewObject(b.Source)
	observed := src["observed"].(csvObject)
	observed["rowCount"] = 2
	var cols []csvObject
	for n, item := range s.items {
		observed["columns"].(csvObject)[item.Name] = csvObject{"nullCount": 0, "distinctCount": n}
		src["projection"].(csvObject)["columns"].(csvObject)[item.Name] = csvObject{"type": "string"}
		proof := readerColumn{NonNullCount: 2}
		proof.Integer.ValidCount, proof.Date.InvalidCount = 2, 2
		if n == 1 {
			proof.Integer.ValidCount, proof.Date.InvalidCount, proof.Integer.InvalidCount, proof.Date.ValidCount = 0, 0, 2, 2
		}
		if n == 2 {
			proof.Integer.LeadingZeroCount = 1
		}
		counts := columnCounts(csvReaders[readerContract], proof)
		counts["ordinal"], counts["nullCount"], counts["columnHash"] = n, 0, "sha256:"+Digest(n)
		cols = append(cols, counts)
		s.items[n].Search.Intent = "titolo"
	}
	b.Source, _ = json.Marshal(src)
	b.ReaderProofs, _ = json.Marshal(csvObject{"contract": readerContract, "fileHash": b.Pin.FileHash, "profileHash": b.Pin.ProfileHash, "unitProfileRef": b.Pin.Unit, "columns": cols, "rowCount": 2})
	hash, _ := rowHash(previewObject(b.ReaderProofs))
	b.Pin.TypedColumns = &readerPin{Contract: readerContract, ProofHash: hash}
	b.ReaderRevision = new(int64(1))
	q, err := b.columnInputs(s.draft.RowClass.ClassRef, s.items, []string{"it", "en"})
	if err != nil {
		t.Fatal(err)
	}
	wire, _ := json.Marshal(q)
	for _, key := range []string{"columnHash", "profileHash", "proofHash", "frequencies", "min", "max", "sample", "values", "columnMeaningRule"} {
		if bytes.Contains(wire, []byte(`"`+key+`"`)) {
			t.Fatal("unapproved field", key)
		}
	}
	if q.Intents[0].ID == q.Intents[1].ID || q.Intents[0].Title != q.Intents[1].Title {
		t.Fatal("merged intents")
	}
	for n, reader := range []string{integerReader, dateReader, textReader} {
		hit := columnHit{Reader: reader, Path: []string{"urn:test:p"}, SemanticID: "urn:test:p", Revision: b.Pin.PracticeRef, Version: "1"}
		opt, err := hit.option(b, s.items[n], q.Class)
		if err != nil || opt.Target.Transform.ID != reader || !slices.Equal(opt.Target.Path, hit.Path) {
			t.Fatal(n, err)
		}
		in := TableAssessInput{AnalysisID: s.draft.AnalysisID, ExpectedRevision: 4, Candidate: TableCandidateRef{TermRef: hit.Revision}, Target: *opt.Target}
		args, _, err := b.assessment(in, opt, nil)
		if err != nil || n < 2 && !bytes.Contains(args, []byte(hash)) {
			t.Fatal("typed wire", n, err)
		}
	}
}

func TestColumnMeaningOff(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, _, _, _ := interactiveCSV(t)
	t.Setenv(manifest.ColumnMeaningSetting, "")
	if manifest.ColumnMeaningEnabled() {
		t.Fatal("default enabled")
	}
	raw, _ := json.Marshal(d.Start.CSV)
	if bytes.Contains(raw, []byte("columnMeaning")) {
		t.Fatal("changed legacy binding")
	}
	t.Setenv(manifest.ColumnMeaningSetting, "true")
	var restored CSVBinding
	if json.Unmarshal(raw, &restored) != nil || restored.ColumnMeaningRule != "" {
		t.Fatal("retroactive opt in")
	}
	again, _ := json.Marshal(restored)
	if !bytes.Equal(raw, again) {
		t.Fatal("changed fingerprint")
	}
}
