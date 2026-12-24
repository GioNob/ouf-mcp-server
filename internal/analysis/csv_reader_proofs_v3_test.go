package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
)

const (
	contract439 = "ouf.csv-reader-proofs.v3"
	setting439  = "OUF_MCP_CSV_READER_PROOFS_V3_ENABLED"
	dir439      = "../../contracts/ouf.csv-reader-proofs.v3/"
)

type vector439 struct {
	ID              int
	Class           string
	Partial         bool
	Reader          *string
	PartialRule     csvObject
	Runs            [][2]any
	TransportColumn json.RawMessage
	ProofHash       string
}

type vectors439 struct {
	Contract, FileHash, ProfileHash string
	UnitProfileRef                  json.RawMessage
	Vectors                         []vector439
	Negative                        []struct {
		ID                         int
		Name, Document, RejectedBy string
		Change                     []struct {
			Path  []any
			Value json.RawMessage
		}
	}
}

func read439(t *testing.T, name string, out any) {
	t.Helper()
	raw, err := os.ReadFile(dir439 + name)
	if err != nil || json.Unmarshal(raw, out) != nil {
		t.Fatal(name, err)
	}
}

func shared439(t *testing.T) vectors439 {
	t.Helper()
	var doc vectors439
	read439(t, "vectors/partial.json", &doc)
	if doc.Contract != contract439 || len(doc.Vectors) != 78 || len(doc.Negative) != 39 {
		t.Fatal("vectors", len(doc.Vectors), len(doc.Negative))
	}
	return doc
}

// binding439 freezes a practice on the shared bytes, hash included.
func binding439(t *testing.T, profile string, transport json.RawMessage, contract, hash string) *CSVBinding {
	t.Helper()
	var p struct {
		ProfileHash    string
		UnitProfileRef UnitProfileRef
		RowCount       int64
		Columns        []struct{ NullCount int64 }
	}
	if json.Unmarshal(transport, &p) != nil {
		t.Fatal("transport")
	}
	header, types, stats := []string{}, csvObject{}, csvObject{}
	for n, c := range p.Columns {
		name := fmt.Sprintf("c%d", n)
		header, types[name], stats[name] = append(header, name), csvObject{"type": "string"}, csvObject{"nullCount": c.NullCount, "distinctCount": 0}
	}
	b := &CSVBinding{ReaderRevision: new(int64(1)), ReaderProofs: transport}
	b.Pin.Extensions, b.Pin.ProfileHash, b.Pin.Unit = []string{profile}, p.ProfileHash, p.UnitProfileRef
	b.Pin.Catalog.PublicationSetID, b.Pin.PracticeRef = uuid.NewString(), uuid.NewString()
	b.Pin.TypedColumns = &readerPin{Contract: contract, ProofHash: hash}
	b.Source = wire255(csvObject{"unitProfileRef": p.UnitProfileRef, "projection": csvObject{"header": header, "columns": types}, "observed": csvObject{"rowCount": p.RowCount, "columns": stats}})
	return b
}

func (d vectors439) binding(t *testing.T, profile string, v vector439) *CSVBinding {
	t.Helper()
	rows := 0
	for _, run := range v.Runs {
		rows += number425(run[1])
	}
	return binding439(t, profile, wire255(csvObject{"contract": d.Contract, "fileHash": d.FileHash, "profileHash": d.ProfileHash, "unitProfileRef": d.UnitProfileRef,
		"rowCount": rows, "partialRule": v.PartialRule, "columns": []json.RawMessage{v.TransportColumn}}), contract439, v.ProofHash)
}

func (b *CSVBinding) assess439(id string) (csvObject, TableTransform, error) {
	pub := PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: b.Pin.Catalog.PublicationSetID}
	in := TableAssessInput{AnalysisID: Digest("analysis"), ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, "urn:test:root", pub.SemanticID)}
	in.Target.Transform = TableTransform{ID: id, Version: 1, Args: wire255(csvObject{"proofHash": b.Pin.TypedColumns.ProofHash})}
	_, raw, err := b.assessment(in, TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}, nil)
	if err != nil {
		return nil, in.Target.Transform, err
	}
	ctx := previewObject(raw)
	profile := ctx["targetProfile"].(csvObject)
	if digest, _ := rowHash(profile); ctx["targetContextDigest"] != strings.TrimPrefix(digest, "sha256:") {
		return nil, in.Target.Transform, errors.New("digest")
	}
	return profile, in.Target.Transform, nil
}

// The cells are in the shared contract, so every module agrees on the reader.
func TestReaderVectors439(t *testing.T) {
	doc := shared439(t)
	names := map[string]string{"INTEGER_V1": "numero intero", "DATE_ISO_V1": "data", "DATE_DMY_V1": "data (giorno/mese/anno)", "DATE_DMY_DASH_V1": "data (giorno-mese-anno)"}
	types := map[string]string{"INTEGER_V1": "integer", "DATE_ISO_V1": "date", "DATE_DMY_V1": "date", "DATE_DMY_DASH_V1": "date"}
	vocabularies425(t, func(t *testing.T, profile string) {
		partials := map[string]int{}
		for _, v := range doc.Vectors {
			b := doc.binding(t, profile, v)
			p, err := b.readers(b.snapshot())
			if err != nil {
				t.Errorf("vector %d refused: %v", v.ID, err)
				continue
			}
			c, want := p.Columns[0], "IDENTITY"
			if v.Reader != nil {
				want = *v.Reader
			}
			if c.reader() != want {
				t.Errorf("vector %d: reader %s, want %s", v.ID, c.reader(), want)
				continue
			}
			q, err := b.columnInputs("urn:test:root", []TableReviewItem{{Name: "c0"}}, []string{"it"})
			if err != nil {
				t.Fatal(v.ID, err)
			}
			sent, frozen := previewObject(wire255(q.Intents[0].Summary.Readers)), previewObject(v.TransportColumn)
			for _, k := range []string{"ordinal", "nullCount", "columnHash"} {
				delete(frozen, k)
			}
			if sent["partial"] != v.Partial || Digest(sent) != Digest(frozen) {
				t.Errorf("vector %d: search %v", v.ID, sent)
			}
			iso := v.Reader != nil && want == "DATE_ISO_V1" && !v.Partial
			chosen := CSVReading{Fields: map[string]CSVField{"c0": {Reader: want}}}
			if got := b.DateFields(nil); len(got) == 1 != iso {
				t.Errorf("vector %d: vocabulary date %v", v.ID, got)
			}
			if got := b.DateFields(&chosen); len(got) == 1 != iso {
				t.Errorf("vector %d: chosen vocabulary date %v", v.ID, got)
			}
			if v.Reader == nil {
				if tr := b.csvTransform(0, TableWorkOption{}, false); tr.ID != "IDENTITY" || v.Partial {
					t.Errorf("vector %d: %s", v.ID, tr.ID)
				}
				continue
			}
			counts := frozen[want].(csvObject)
			tr := b.csvTransform(0, TableWorkOption{RangeIRI: readerXSD + types[want]}, false)
			target, sentTransform, err := b.assess439(want)
			if err != nil || tr.ID != want || tr.proofHash() != v.ProofHash || Digest(tr) != Digest(sentTransform) ||
				target["invalidCount"] != counts["invalidCount"] || target["nonNullCount"] != frozen["nonNullCount"] || target["dataType"] != tr.csvType() {
				t.Errorf("vector %d: %s %v %v", v.ID, tr.ID, target, err)
			}
			valid, invalid := number425(counts["validCount"]), number425(counts["invalidCount"])
			text := names[want] + ", " + strconv.Itoa(valid) + " righe lette"
			if valid == 1 {
				text = names[want] + ", 1 riga letta"
			}
			if invalid > 0 {
				partials[want]++
				text += ", " + strconv.Itoa(invalid) + " illeggibili resteranno vuote"
				if invalid == 1 {
					text = strings.Replace(text, "illeggibili resteranno vuote", "illeggibile resterà vuota", 1)
				}
			}
			if v.Class == "DUBBIA" {
				text += ", da confermare"
			}
			if got := c.description(want); got != text || (invalid > 0) != v.Partial {
				t.Errorf("vector %d: %q, want %q", v.ID, got, text)
			}
			// Read as text the column keeps every value.
			if got := c.description("IDENTITY"); strings.Contains(got, "illeggibil") {
				t.Errorf("vector %d: %q", v.ID, got)
			}
		}
		if len(partials) != 4 {
			t.Error("a reader without partial columns", partials)
		}
	})
}

func TestReaderCompleteCase439(t *testing.T) {
	var doc struct {
		ProofHash string
		Transport json.RawMessage
	}
	read439(t, "01.json", &doc)
	vocabularies425(t, func(t *testing.T, profile string) {
		b := binding439(t, profile, doc.Transport, contract439, doc.ProofHash)
		p, err := b.readers(b.snapshot())
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"INTEGER_V1", "DATE_ISO_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1", "DATE_DMY_V1", "IDENTITY", "IDENTITY", "IDENTITY", "IDENTITY"}
		for n, id := range want {
			if c := p.Columns[n]; c.reader() != id || c.Partial != (n < 4) {
				t.Error(n, c.reader(), c.Partial)
			}
		}
	})
}

// MCP judges the form. The columns' hashes are opaque here, so a rewritten
// count is stopped by the hash that the practice froze.
func TestReaderRefusals439(t *testing.T) {
	doc := shared439(t)
	var current, older struct{ Transport, Proofs json.RawMessage }
	read439(t, "01.json", &current)
	read439(t, "vectors/v2-01.json", &older)
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, x := range doc.Negative {
			raw := map[string]json.RawMessage{"transport": current.Transport, "proofs": current.Proofs, "v2-transport": older.Transport}[x.Document]
			original, _ := rowHash(previewObject(raw))
			var changed any = previewObject(raw)
			for _, c := range x.Change {
				node := changed
				for _, k := range c.Path[:len(c.Path)-1] {
					if key, ok := k.(string); ok {
						node = node.(csvObject)[key]
					} else {
						node = node.([]any)[number425(k)]
					}
				}
				key := c.Path[len(c.Path)-1].(string)
				if c.Value == nil {
					delete(node.(csvObject), key)
				} else {
					node.(csvObject)[key] = c.Value
				}
			}
			bad := wire255(changed)
			hash, err := rowHash(previewObject(bad))
			if err != nil {
				hash = original // a fraction has no canonical form
			}
			contract, _ := previewObject(bad)["contract"].(string)
			b := binding439(t, profile, bad, contract, hash)
			if _, err = b.readers(b.snapshot()); (err == nil) != (x.RejectedBy == "CELLS" && x.Document != "proofs") {
				t.Error(x.ID, x.Name, err)
			}
			b.Pin.TypedColumns.ProofHash = original
			if _, err = b.readers(b.snapshot()); err == nil {
				t.Error(x.ID, x.Name, "read under the frozen hash")
			}
		}
	})
}

// The receipt must repeat the counts of the proof, unreadable cells included.
func TestReaderReceipt439(t *testing.T) {
	doc := shared439(t)
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, id := range []int{4, 5, 6, 7, 8} {
			b := doc.binding(t, profile, doc.Vectors[id-1])
			p, err := b.readers(b.snapshot())
			if err != nil {
				t.Fatal(id, err)
			}
			c := p.Columns[0]
			counts := previewObject(doc.Vectors[id-1].TransportColumn)[c.reader()].(csvObject)
			_, tr, _ := b.assess439(c.reader())
			iri := readerXSD + map[string]string{"INTEGER": "integer", "DATE": "date"}[tr.csvType()]
			check := func(changes csvObject) string {
				details := csvObject{"contract": contract439, "reader": tr.ID, "readerVersion": 1, "physicalType": "string", "dataType": tr.csvType(), "columnHash": c.ColumnHash,
					"proofHash": tr.proofHash(), "nonNullCount": c.NonNullCount, "validCount": counts["validCount"], "invalidCount": counts["invalidCount"], "rangeIri": iri}
				for k, v := range changes {
					details[k] = v
				}
				a := TableCandidate{Transform: tr, TableAssessment: TableAssessment{Verdict: "FIT", Evidence: []json.RawMessage{wire255(csvObject{"code": "CSV_READER_PROVEN", "ordinal": 0, "details": details})}}}
				return c.provenRange(a, *b.Pin.TypedColumns)
			}
			if check(nil) != iri {
				t.Error(id, "receipt refused")
			}
			valid, invalid := number425(counts["validCount"]), number425(counts["invalidCount"])
			for _, changes := range []csvObject{{"validCount": valid + 1, "invalidCount": invalid - 1}, {"validCount": valid - 1, "invalidCount": invalid + 1},
				{"validCount": c.NonNullCount, "invalidCount": 1}, {"invalidCount": nil}, {"validCount": nil}, {"nonNullCount": valid - 1}, {"contract": contract425}} {
				if check(changes) != "" {
					t.Error(id, "receipt accepted", changes)
				}
			}
		}
	})
}

// Only complete ISO columns date a vocabulary entry, even when the plan
// already reads the column as an ISO date.
func TestVocabularyDateIsNeverPartial439(t *testing.T) {
	doc := shared439(t)
	vocabularies425(t, func(t *testing.T, profile string) {
		partial, whole := previewObject(doc.Vectors[5].TransportColumn), previewObject(doc.Vectors[5].TransportColumn)
		whole["partial"], whole["DATE_ISO_V1"] = false, csvObject{"validCount": 300, "invalidCount": 0}
		b := binding425(t, contract439, profile, partial, whole, partial)
		if _, err := b.readers(b.snapshot()); err != nil {
			t.Fatal(err)
		}
		plan := CSVReading{Fields: map[string]CSVField{"a": {Reader: "DATE_ISO_V1"}, "b": {Reader: "DATE_ISO_V1"}}}
		for _, r := range []*CSVReading{nil, &plan} {
			if got := b.DateFields(r); !slices.Equal(got, []string{"b"}) {
				t.Error("vocabulary dates", got)
			}
		}
		for date, ok := range map[string]bool{"a": false, "b": true} {
			c := TableCandidate{TermRef: "urn:test:p"}
			c.Codelist = &TableCodelist{Automatic: true, Schemes: []CodelistScheme{{RangeIri: "urn:test:r", SchemeIri: "urn:test:s"}}}
			item := TableReviewItem{Ordinal: 2, Name: "c", Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &c}}
			r := CSVReading{Fields: map[string]CSVField{"c": {Node: "record", Codelist: wire255(csvObject{"dateField": date})}, date: {Node: "record", Reader: "DATE_ISO_V1"}}}
			if _, _, err := b.vocabularyV2(item, r, "2026-12-24"); (err == nil) != ok {
				t.Error("date column", date, err)
			}
		}
	})
}

// The version is chosen once. The newer switch wins, needs the first one and
// never touches a practice that is already open.
func TestReaderVersionSurvivesRestart439(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, x := range []struct{ v2, before, after, want string }{
			{"false", "true", "true", contract439}, {"false", "true", "false", contract439}, {"true", "true", "false", contract439},
			{"false", "false", "true", readerContract}, {"true", "false", "true", contract425}, {"true", "", "", contract425}, {"", "", "", readerContract},
		} {
			for _, point := range []string{"before OPEN", "after OPEN"} {
				t.Run(point+" "+x.v2+" "+x.before+" "+x.after, func(t *testing.T) {
					t.Setenv(setting425, x.v2)
					t.Setenv(setting439, x.before)
					o := newOpening425(t, profile)
					if _, err := o.run(); !errors.Is(err, context.Canceled) || len(o.open) != 0 {
						t.Fatal("first stop", err, len(o.open))
					}
					if point == "after OPEN" {
						o.failPin = true
						if _, err := o.run(); err == nil || len(o.open) != 1 {
							t.Fatal("second stop", err, len(o.open))
						}
					}
					t.Setenv(setting439, x.after)
					start, err := o.run()
					if err != nil || start.CSV == nil || !start.Seeded || start.ReaderOpening || start.ReaderContract != "" {
						t.Fatal("recovery", err)
					}
					if len(o.open) != 1 || len(o.open[0]) != 8 || o.open[0]["readerProofsContract"] != x.want || start.CSV.Pin.TypedColumns.Contract != x.want {
						t.Fatal("OPEN", len(o.open), o.open)
					}
					// The identity of an opening is spelled out, not derived from the code.
					model := csvCommandKey([]any{x.want, start.ID, start.Profile.unitProfileRef()})
					original := csvCreate(start.Profile, start.CSV.Pin.Tenant)["commandKey"]
					if start.CSV.ModelID != model || o.open[0]["commandKey"] != csvCommandKey([]any{csvOpen, x.want, original, start.ID, model, int64(1)}) {
						t.Fatal("identity", o.open[0])
					}
					for _, now := range []string{"true", "false"} {
						t.Setenv(setting439, now)
						if _, err = start.CSV.readers(start.CSV.snapshot()); err != nil {
							t.Fatal("open practice", now, err)
						}
						if _, err = o.pin(start); err != nil {
							t.Fatal("refresh", now, err)
						}
						if again, e := o.run(); e != nil || again.CSV.Pin.TypedColumns.Contract != x.want || len(o.open) != 1 {
							t.Fatal("replay", now, e, len(o.open))
						}
					}
				})
			}
		}
	})
}

func TestReaderVersionNeedsTheFirst439(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		t.Setenv(setting439, "true")
		t.Setenv(readerSetting, "false")
		if negotiateReaders() {
			t.Fatal("typed columns without their switch")
		}
	})
}

// Neither the opening nor a later refresh may change the version.
func TestReaderVersionAnswered439(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, x := range [][2]string{{contract439, contract425}, {contract425, contract439}} {
			t.Setenv(setting425, "true")
			t.Setenv(setting439, strconv.FormatBool(x[0] == contract439))
			o := newOpening425(t, profile)
			o.answer = x[1]
			o.run()
			if start, err := o.run(); err == nil || start.CSV != nil || len(o.open) != 1 {
				t.Error(x[0], "opened under", x[1], err)
			}
		}
	})
}

// The messages of the older practices, taken before the third version existed.
func TestReaderOlderMessages439(t *testing.T) {
	const fixed = "11111111-1111-4111-8111-111111111111"
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, now := range []string{"", "true"} {
			t.Setenv(setting439, now)
			var sent []any
			for _, contract := range []string{readerContract, contract425} {
				for _, v := range vectors425(t) {
					c := v.TransportColumn
					if contract == readerContract {
						delete(c, "DATE_DMY_V1")
						delete(c, "DATE_DMY_DASH_V1")
					}
					b := binding425(t, contract, profile, c)
					b.Pin.Unit.ProfileID, b.Pin.Catalog.PublicationSetID, b.Pin.PracticeRef = fixed, fixed, fixed
					src, proofs := previewObject(b.Source), previewObject(b.ReaderProofs)
					src["unitProfileRef"], proofs["unitProfileRef"] = b.Pin.Unit, b.Pin.Unit
					b.Source = wire255(src)
					b.seal425(t, contract, proofs)
					q, err := b.columnInputs("urn:test:root", []TableReviewItem{{Name: "a"}}, []string{"it"})
					if err != nil {
						t.Fatal(v.ID, err)
					}
					tr := b.csvTransform(0, TableWorkOption{}, false)
					pub := PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: fixed, PublicationSetID: fixed}
					in := TableAssessInput{AnalysisID: Digest("analysis"), ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: fixed}, Target: tableTarget(0, "urn:test:root", pub.SemanticID)}
					in.Target.Transform = tr
					args, context, err := b.assessment(in, TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}, nil)
					if err != nil {
						t.Fatal(v.ID, err)
					}
					basis := wire255(csvObject{"plan": csvObject{"leaves": []csvObject{{"action": "INCLUDE", "reader": tr.ID}}}})
					sent = append(sent, q, args, context, b.PlanReadings(basis), b.DateFields(nil))
				}
			}
			if got := Digest(sent); got != "1cc05f4902876467805be515c1b354adbd906ac49a91350c5e87b8695b8d8b38" {
				t.Fatal("older messages changed", got)
			}
		}
	})
}
