package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

const (
	contract425 = "ouf.csv-reader-proofs.v2"
	setting425  = "OUF_MCP_CSV_READER_PROOFS_V2_ENABLED"
	dir425      = "../../contracts/ouf.csv-reader-proofs.v2/"
)

// The same behaviour is due whichever vocabulary profile is on.
func vocabularies425(t *testing.T, run func(t *testing.T, profile string)) {
	for _, profile := range []string{"ouf.codelist.v1", "ouf.codelist.v3"} {
		t.Run(profile, func(t *testing.T) {
			for _, k := range []string{manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CodelistSetting, manifest.CSVMissingTermsSetting, readerSetting} {
				t.Setenv(k, "true")
			}
			if profile == "ouf.codelist.v3" {
				t.Setenv(manifest.CodelistV3Setting, "true")
			}
			run(t, profile)
		})
	}
}

type vector425 struct {
	ID              int
	Class           string
	CompleteReader  *string
	TransportColumn csvObject
}

func vectors425(t *testing.T) []vector425 {
	t.Helper()
	raw, err := os.ReadFile(dir425 + "vectors/date.json")
	var doc struct {
		Contract string
		Vectors  []vector425
	}
	if err != nil || json.Unmarshal(raw, &doc) != nil || doc.Contract != contract425 || len(doc.Vectors) != 28 {
		t.Fatal("vectors", err, len(doc.Vectors))
	}
	return doc.Vectors
}

func number425(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case json.Number:
		k, _ := n.Int64()
		return int(k)
	}
	return v.(int)
}

// binding425 freezes a practice around the transport columns alone.
func binding425(t *testing.T, contract, profile string, columns ...csvObject) *CSVBinding {
	t.Helper()
	b := &CSVBinding{ReaderRevision: new(int64(1))}
	b.Pin.Extensions = []string{profile}
	b.Pin.ProfileHash = "sha256:" + Digest("profile")
	b.Pin.Unit = UnitProfileRef{ProfileID: uuid.NewString(), Version: 1, UnitRef: "table:0", SchemaHash: "sha256:" + Digest("schema")}
	b.Pin.Catalog.PublicationSetID, b.Pin.PracticeRef = uuid.NewString(), uuid.NewString()
	header, types, stats := []string{}, csvObject{}, csvObject{}
	rows := 0
	var cols []csvObject
	for n, c := range columns {
		c = previewObject(wire255(c))
		c["ordinal"] = n
		rows = max(rows, number425(c["nullCount"])+number425(c["blankCount"])+number425(c["nonNullCount"]))
		cols = append(cols, c)
	}
	for n, c := range cols {
		name := string(rune('a' + n))
		c["nullCount"] = rows - number425(c["blankCount"]) - number425(c["nonNullCount"])
		header = append(header, name)
		types[name] = csvObject{"type": "string"}
		stats[name] = csvObject{"nullCount": c["nullCount"], "distinctCount": 0}
	}
	b.Source = wire255(csvObject{"unitProfileRef": b.Pin.Unit, "projection": csvObject{"header": header, "columns": types}, "observed": csvObject{"rowCount": rows, "columns": stats}})
	proofs := csvObject{"contract": contract, "fileHash": "sha256:" + Digest("file"), "profileHash": b.Pin.ProfileHash, "unitProfileRef": b.Pin.Unit, "rowCount": rows, "columns": cols}
	if contract == contract439 {
		proofs["partialRule"] = csvObject{"minReadablePerMille": 990, "minValues": 100}
	}
	b.seal425(t, contract, proofs)
	return b
}

func (b *CSVBinding) seal425(t *testing.T, contract string, proofs csvObject) {
	t.Helper()
	b.ReaderProofs = wire255(proofs)
	hash, err := rowHash(previewObject(b.ReaderProofs))
	if err != nil {
		t.Fatal(err)
	}
	b.Pin.TypedColumns = &readerPin{Contract: contract, ProofHash: hash}
}

// The case comes from the shared contract, so all modules agree on it.
func TestReaderVectors425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		names := map[string]string{"DATE_ISO_V1": "data", "DATE_DMY_V1": "data (giorno/mese/anno)", "DATE_DMY_DASH_V1": "data (giorno-mese-anno)"}
		seen := map[string]int{}
		for _, v := range vectors425(t) {
			b := binding425(t, contract425, profile, v.TransportColumn)
			p, err := b.readers(b.snapshot())
			if err != nil {
				t.Errorf("vector %d refused: %v", v.ID, err)
				continue
			}
			seen[v.Class]++
			c, want := p.Columns[0], "IDENTITY"
			if v.CompleteReader != nil {
				want = *v.CompleteReader
			}
			date := v.Class != "NO"
			if c.reader() != want || c.matchesType(readerXSD+"date") != date {
				t.Errorf("vector %d: reader %s, want %s", v.ID, c.reader(), want)
			}
			// The property range may be unknown before Semantic has answered.
			tr := b.csvTransform(0, TableWorkOption{RangeIRI: readerXSD + "date"}, false)
			if !date {
				if tr.ID != "IDENTITY" {
					t.Errorf("vector %d: %s read as a date", v.ID, tr.ID)
				}
				continue
			}
			text := c.description(want)
			if tr.ID != want || tr.proofHash() != b.Pin.TypedColumns.ProofHash || !tr.typedCSV() || tr.csvType() != "DATE" ||
				!strings.HasPrefix(text, names[want]+", ") || strings.HasSuffix(text, ", da confermare") != (v.Class == "DUBBIA") {
				t.Errorf("vector %d: %s %q", v.ID, tr.ID, text)
			}
		}
		if seen["CERTA"] == 0 || seen["DUBBIA"] == 0 || seen["NO"] == 0 || seen["CERTA"]+seen["DUBBIA"]+seen["NO"] != 28 {
			t.Error("classes", seen)
		}
	})
}

func TestReaderCompleteCase425(t *testing.T) {
	raw, err := os.ReadFile(dir425 + "01.json")
	var doc struct {
		ProofHash         string
		Transport, Source json.RawMessage
	}
	if err != nil || json.Unmarshal(raw, &doc) != nil {
		t.Fatal(err)
	}
	vocabularies425(t, func(t *testing.T, profile string) {
		var src csvSource
		var p readerProofs
		if json.Unmarshal(doc.Source, &src) != nil || json.Unmarshal(doc.Transport, &p) != nil {
			t.Fatal("fixture")
		}
		b := CSVBinding{ReaderProofs: doc.Transport, ReaderRevision: new(int64(1))}
		b.Pin.Extensions, b.Pin.ProfileHash, b.Pin.Unit = []string{profile}, p.ProfileHash, p.UnitProfileRef
		b.Pin.TypedColumns = &readerPin{Contract: contract425, ProofHash: doc.ProofHash}
		if p, err = b.readers(src); err != nil {
			t.Fatal(err)
		}
		// 0012 is a code, so the third column has no reader.
		want := []string{"INTEGER_V1", "DATE_ISO_V1", "IDENTITY", "IDENTITY", "DATE_DMY_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1", "IDENTITY"}
		for n, c := range p.Columns {
			if c.reader() != want[n] {
				t.Error(n, c.reader())
			}
		}
	})
}

func TestReaderContractIsClosed425(t *testing.T) {
	column := func() csvObject {
		return previewObject([]byte(`{"nullCount":0,"blankCount":0,"nonNullCount":2,"columnHash":"sha256:` + Digest(1) + `",
			"INTEGER_V1":{"validCount":0,"invalidCount":2,"leadingZeroCount":0,"outsideIntCount":0,"overLimitCount":0},"DATE_ISO_V1":{"validCount":0,"invalidCount":2},
			"DATE_DMY_V1":{"validCount":2,"invalidCount":0,"ambiguousCount":2},"DATE_DMY_DASH_V1":{"validCount":0,"invalidCount":2,"ambiguousCount":0}}`))
	}
	old := func() csvObject {
		c := column()
		delete(c, "DATE_DMY_V1")
		delete(c, "DATE_DMY_DASH_V1")
		return c
	}
	reader := func(c csvObject, id string) csvObject { return c[id].(csvObject) }
	vocabularies425(t, func(t *testing.T, profile string) {
		for name, x := range map[string]struct {
			contract string
			column   csvObject
			edit     func(csvObject)
			ok       bool
		}{
			"v2":                      {contract425, column(), func(csvObject) {}, true},
			"v1":                      {readerContract, old(), func(csvObject) {}, true},
			"v2 without new keys":     {contract425, old(), func(csvObject) {}, false},
			"v1 with new keys":        {readerContract, column(), func(csvObject) {}, false},
			"only one new key":        {contract425, column(), func(c csvObject) { delete(c, "DATE_DMY_DASH_V1") }, false},
			"ambiguous beyond valid":  {contract425, column(), func(c csvObject) { reader(c, "DATE_DMY_V1")["ambiguousCount"] = 3 }, false},
			"ambiguous without valid": {contract425, column(), func(c csvObject) { reader(c, "DATE_DMY_DASH_V1")["ambiguousCount"] = 1 }, false},
			"ambiguous missing":       {contract425, column(), func(c csvObject) { delete(reader(c, "DATE_DMY_V1"), "ambiguousCount") }, false},
			"ambiguous on ISO":        {contract425, column(), func(c csvObject) { reader(c, "DATE_ISO_V1")["ambiguousCount"] = 0 }, false},
			"partial total":           {contract425, column(), func(c csvObject) { reader(c, "DATE_DMY_V1")["validCount"] = 1 }, false},
			"negative": {contract425, column(), func(c csvObject) {
				reader(c, "DATE_DMY_DASH_V1")["validCount"], reader(c, "DATE_DMY_DASH_V1")["invalidCount"] = -1, 3
			}, false},
			"two readers for a value": {contract425, column(), func(c csvObject) {
				reader(c, "DATE_DMY_DASH_V1")["validCount"], reader(c, "DATE_DMY_DASH_V1")["invalidCount"] = 1, 1
			}, false},
			"unknown contract": {"ouf.csv-reader-proofs.unknown", column(), func(csvObject) {}, false},
		} {
			x.edit(x.column)
			b := binding425(t, x.contract, profile, x.column)
			if _, err := b.readers(b.snapshot()); (err == nil) != x.ok {
				t.Error(name, err)
			}
			// The marker and the document state the version independently.
			if x.ok {
				b.Pin.TypedColumns.Contract = map[string]string{contract425: readerContract, readerContract: contract425}[x.contract]
				if _, err := b.readers(b.snapshot()); err == nil {
					t.Error(name, "read under the other contract")
				}
			}
		}
	})
}

// Onboarding decides how many rows a file may have. MCP only knows the contract.
func TestLargeFile446(t *testing.T) {
	vocabularies425(t, largeFile446)
}

func largeFile446(t *testing.T, profile string) {
	schema, err := contracts.HistoricalChatSource()
	if err != nil {
		t.Fatal(err)
	}
	for rows, ok := range map[int]bool{10_000: true, 10_001: true, 100_000: true, contracts.MaxFileRows: true, contracts.MaxFileRows + 1: false} {
		reader := func(valid int, extra ...string) csvObject {
			c := csvObject{"validCount": valid, "invalidCount": rows - valid}
			for _, name := range extra {
				c[name] = 0
			}
			return c
		}
		b := binding425(t, contract425, profile, csvObject{"ordinal": 0, "nullCount": 0, "blankCount": 0, "nonNullCount": rows, "columnHash": "sha256:" + Digest("column"),
			"INTEGER_V1": reader(rows, "leadingZeroCount", "outsideIntCount", "overLimitCount"), "DATE_ISO_V1": reader(0),
			"DATE_DMY_V1": reader(0, "ambiguousCount"), "DATE_DMY_DASH_V1": reader(0, "ambiguousCount")})
		if _, err := b.readers(b.snapshot()); (err == nil) != ok {
			t.Error("reader proofs", rows, err)
		}
		hash := "sha256:" + Digest("schema")
		source := csvObject{"mode": "CSV", "sourceId": "s-1", "schemaVersion": "1", "schemaHash": hash,
			"unitProfileRef": csvObject{"profileId": uuid.NewString(), "profileVersion": 1, "unitRef": "table:0", "schemaHash": hash},
			"projection":     csvObject{"encoding": "UTF-8", "delimiter": ",", "quote": "\"", "header": []string{"a"}, "columns": csvObject{"a": csvObject{"type": "string", "nullable": false}}},
			"observed":       csvObject{"rowCount": rows, "columns": csvObject{"a": csvObject{"nullCount": 0, "distinctCount": rows}}}}
		var document map[string]any
		if err = json.Unmarshal(wire255(source), &document); err != nil {
			t.Fatal(err)
		}
		if err = schema.Validate(document); (err == nil) != ok {
			t.Error("chat source", rows, err)
		}
	}
}

func columns425(t *testing.T, ids ...int) []csvObject {
	t.Helper()
	all := vectors425(t)
	var out []csvObject
	for _, id := range ids {
		out = append(out, all[id-1].TransportColumn)
	}
	return out
}

func TestReaderCountsReachSearch425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		// Certain slash, certain dash, ISO, doubtful.
		b := binding425(t, contract425, profile, columns425(t, 1, 2, 3, 6)...)
		var items []TableReviewItem
		for n, name := range b.snapshot().Projection.Header {
			items = append(items, TableReviewItem{Ordinal: n, Name: name})
		}
		q, err := b.columnInputs("urn:test:root", items, []string{"it"})
		if err != nil {
			t.Fatal(err)
		}
		for n, in := range q.Intents {
			sent := previewObject(wire255(in.Summary.Readers))

			if len(sent) != 6 {
				t.Fatal(n, "readers", sent)
			}
			frozen := previewObject(b.ReaderProofs)["columns"].([]any)[n].(csvObject)
			for _, id := range []string{"INTEGER_V1", "DATE_ISO_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1"} {
				if Digest(sent[id]) != Digest(frozen[id]) {
					t.Error(n, id, sent[id])
				}
			}
		}
		if previewObject(wire255(q.Intents[3].Summary.Readers))["DATE_DMY_V1"].(csvObject)["ambiguousCount"] != json.Number("2") {
			t.Error("doubt not sent")
		}
		hits := func(q columnRequest, readers ...string) error {
			var rows []csvObject
			for n, id := range readers {
				rows = append(rows, csvObject{"intentId": q.Intents[n].ID, "state": "PROPOSALS", "hasMore": false, "complete": true, "hits": []csvObject{{
					"semanticId": "urn:test:p", "semanticVersion": "1", "revisionId": uuid.NewString(), "path": []string{"urn:test:p"}, "label": "Data", "score": 1, "reasons": []string{"PROPERTY_LABEL"}, "reader": id}}})
			}
			_, err := q.decode(wire255(csvObject{"contract": columnContract, "ruleVersion": columnRule, "publicationSetId": q.Publication, "results": rows}), 262144)
			return err
		}
		if err = hits(q, "DATE_DMY_V1", "DATE_DMY_DASH_V1", "DATE_ISO_V1", "DATE_DMY_V1"); err != nil {
			t.Error("Italian readers refused", err)
		}
		if hits(q, "DATE_DMY_V2", "DATE_DMY_DASH_V1", "DATE_ISO_V1", "DATE_DMY_V1") == nil {
			t.Error("unknown reader accepted")
		}
		c := columns425(t, 3)[0]
		delete(c, "DATE_DMY_V1")
		delete(c, "DATE_DMY_DASH_V1")
		b = binding425(t, readerContract, profile, c)
		if q, err = b.columnInputs("urn:test:root", items[:1], []string{"it"}); err != nil || len(q.Intents[0].Summary.Readers) != 4 {
			t.Fatal("v1", err)
		}
		if hits(q, "DATE_ISO_V1") != nil || hits(q, "DATE_DMY_V1") == nil {
			t.Error("Italian reader on a v1 practice")
		}
	})
}

// A vocabulary entry is checked downstream against an ISO date only.
func TestVocabularyDateStaysISO425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		b := binding425(t, contract425, profile, columns425(t, 1, 2, 3, 6)...)
		if _, err := b.readers(b.snapshot()); err != nil {
			t.Fatal(err)
		}
		plan := CSVReading{Fields: map[string]CSVField{"a": {Reader: "DATE_DMY_V1"}, "b": {Reader: "DATE_DMY_DASH_V1"}, "c": {Reader: "DATE_ISO_V1"}}}
		for _, r := range []*CSVReading{nil, &plan} {
			if got := b.DateFields(r); !slices.Equal(got, []string{"c"}) {
				t.Error("vocabulary dates", got)
			}
		}
		for date, ok := range map[string]bool{"a": false, "b": false, "c": true} {
			c := TableCandidate{TermRef: "urn:test:p"}
			c.Codelist = &TableCodelist{Automatic: true, Schemes: []CodelistScheme{{RangeIri: "urn:test:r", SchemeIri: "urn:test:s"}}}
			item := TableReviewItem{Ordinal: 3, Name: "d", Disposition: TableDisposition{Kind: "CANDIDATE", Preferred: &c}}
			r := CSVReading{Fields: map[string]CSVField{"d": {Node: "record", Codelist: wire255(csvObject{"dateField": date})}, date: {Node: "record"}}}
			_, _, err := b.vocabularyV2(item, r, "2026-12-24")
			if (err == nil) != ok {
				t.Error("date column", date, err)
			}
		}
	})
}

type opening425 struct {
	sourceID string
	*tableAdoptionBridge
	open     []csvObject
	failPin  bool
	answer   string // a version other than the one asked for
	contract string
	st       *readerStart255
	run      func() (BatchStart, error)
	pin      func(BatchStart) (CSVPin, error)
}

// newOpening425 is an Onboarding that answers in the version it was asked for.
func newOpening425(t *testing.T, profile string) *opening425 {
	t.Helper()
	v := owner255(t)
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://fixture.invalid")
	_, _, m, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, csvOpen, csvRead)
	pin := response255(v, "PIN_CSV_MIXED")
	proofs := pin["readerProofs"].(csvObject)
	for _, k := range []string{"fileHash", "sharedLists", "points", "readerProofs", "observedDate", "evidenceHashes", "practiceState"} {
		delete(pin, k)
	}
	pin["extensions"] = []string{profile}
	i.TenantID, i.Issuer, i.Audience = pin["tenant"].(string), "issuer", "aud"
	slices.Sort(i.Scopes)
	var unit UnitProfileRef
	json.Unmarshal(wire255(pin["unitProfileRef"]), &unit)
	source := v["PROPOSE_MIXED"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)["basis"].(csvObject)["source"].(csvObject)
	header := source["projection"].(csvObject)["header"].([]any)
	italian := previewObject(wire255(proofs))
	italian["contract"] = contract425
	for _, c := range italian["columns"].([]any) {
		for _, id := range []string{"DATE_DMY_V1", "DATE_DMY_DASH_V1"} {
			c.(csvObject)[id] = csvObject{"validCount": 0, "invalidCount": c.(csvObject)["nonNullCount"], "ambiguousCount": 0}
		}
	}
	tolerant := previewObject(wire255(italian))
	tolerant["contract"], tolerant["partialRule"] = contract439, csvObject{"minReadablePerMille": 990, "minValues": 100}
	for _, c := range tolerant["columns"].([]any) {
		c.(csvObject)["partial"] = false
	}
	documents := map[string]csvObject{readerContract: proofs, contract425: italian, contract439: tolerant}
	publicFixture(pin, source, proofs, italian, tolerant)
	json.Unmarshal(wire255(pin["unitProfileRef"]), &unit)
	o := &opening425{sourceID: pin["sourceId"].(string), tableAdoptionBridge: &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified", BundleID: "policy", BundleVersion: 1}}}
	asset := pin["assetId"].(string)
	key, ref := uuid.NewString(), uuid.NewString()
	hash := strings.TrimPrefix(unit.SchemaHash, "sha256:")
	binding := BatchStartBinding{Installation: "fixture", Issuer: i.Issuer, Audience: i.Audience, Workload: "mcp", Scope: i.Scopes, TableDiscoveryVersion: 1, TableMandate: true, StartRef: ref, Mode: BatchMode, AssetID: asset, ProfileID: unit.ProfileID, SchemaHash: hash, CommandKey: key, Subject: i.PrincipalID, Tenant: i.TenantID, Client: i.ServicePrincipalID, UnitProfileRef: &unit}
	o.st = &readerStart255{prepared: BatchMandateView{Ref: ref, Generation: 1, State: "PENDING", ExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), StartBinding: base64.RawURLEncoding.EncodeToString(wire255(binding)) + "." + strings.Repeat("A", 43)}}
	c := Coordinator{Manifest: m, Store: o.st, PreviewPageSize: 3, Service: &orchestration.Service{Auth: o, Admission: o, Gateway: o, FingerprintKey: make([]byte, 32)}}
	o.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		args := previewObject(r.Arguments)
		switch {
		case r.CapabilityID == csvOpen:
			o.open = append(o.open, args)
			o.contract, _ = args["readerProofsContract"].(string)
			reply := response255(v, "OPEN")
			reply["sourceId"], reply["onboardingVersionId"], reply["profileHash"] = pin["sourceId"], pin["practiceRef"], pin["profileHash"]
			return liveResponse(reply), nil
		case r.RowOperation == orchestration.RowPin:
			if o.failPin {
				o.failPin = false
				return orchestration.GatewayResponse{}, context.Canceled
			}
			if o.answer != "" {
				o.contract = o.answer
			}
			marker, _ := rowHash(previewObject(wire255(documents[o.contract])))
			pin["typedColumns"] = csvObject{"contract": o.contract, "proofHash": marker}
			return liveResponse(pin), nil
		case r.RowOperation == orchestration.RowSource:
			return liveResponse(csvObject{"contract": o.contract, "readerProofs": documents[o.contract], "source": source}), nil
		case r.CapabilityID == csvRead:
			return liveResponse(openedPractice(pin)), nil
		}
		page := csvObject{"origin": csvObject{"assetId": asset}, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "unitRef": "table:0", "headerConfirmed": true, "view": "UNIT", "status": "READY", "offset": 0, "columnCount": 3, "hasMore": false}
		cols := []any{}
		for n, name := range header {
			cols = append(cols, csvObject{"ordinal": n, "name": name})
		}
		if args["limit"] == json.Number("1") {
			cols, page["hasMore"], page["nextOffset"] = cols[:1], true, 1
		}
		page["columns"] = cols
		return liveResponse(page), nil
	}
	o.pin = func(start BatchStart) (CSVPin, error) {
		return c.csvPin(ctx, i, start.Profile, start.Epoch, "sum", start)
	}
	o.run = func() (BatchStart, error) {
		return c.StartBatch(WithBatchMandateGateway(ctx, o.st), i, asset, unit.ProfileID, hash, key, "proof", &unit, BatchDiscoveryContext{TableDiscoveryVersion: 1})
	}
	return o
}

// The version belongs to the opening. A switch moved between a stop and the
// recovery must neither change the command nor strand the practice.
func TestReaderVersionSurvivesRestart425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for _, x := range []struct{ before, after, want string }{
			{"true", "true", contract425}, {"true", "false", contract425}, {"false", "true", readerContract}, {"", "", readerContract},
		} {
			for _, point := range []string{"before OPEN", "after OPEN"} {
				t.Run(point+" "+x.before+" "+x.after, func(t *testing.T) {
					t.Setenv(setting425, x.before)
					o := newOpening425(t, profile)
					// The fixture stops once after the mandate, with no OPEN sent.
					if _, err := o.run(); !errors.Is(err, context.Canceled) || len(o.open) != 0 {
						t.Fatal("first stop", err, len(o.open))
					}
					if point == "after OPEN" {
						o.failPin = true
						if _, err := o.run(); err == nil || len(o.open) != 1 {
							t.Fatal("second stop", err, len(o.open))
						}
					}
					t.Setenv(setting425, x.after)
					start, err := o.run()
					if err != nil || start.CSV == nil || !start.Seeded || start.ReaderOpening || start.ReaderContract != "" {
						t.Fatal("recovery", err)
					}
					if len(o.open) != 1 || o.open[0]["readerProofsContract"] != x.want {
						t.Fatal("OPEN", len(o.open), o.open)
					}
					var p readerProofs
					if json.Unmarshal(start.CSV.ReaderProofs, &p) != nil || p.Contract != x.want || start.CSV.Pin.TypedColumns.Contract != x.want {
						t.Fatal("practice", p.Contract)
					}
					// An open practice keeps its own version whatever the switch says.
					for _, now := range []string{"true", "false"} {
						t.Setenv(setting425, now)
						if _, err = start.CSV.readers(start.CSV.snapshot()); err != nil {
							t.Fatal("open practice", now, err)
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

// Neither the opening nor a later catalog refresh may change the version.
func TestReaderVersionAnswered425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for asked, other := range map[string]string{readerContract: contract425, contract425: readerContract} {
			t.Setenv(setting425, map[bool]string{true: "true", false: "false"}[asked == contract425])
			o := newOpening425(t, profile)
			o.answer = other
			o.run()
			if start, err := o.run(); err == nil || start.CSV != nil || len(o.open) != 1 {
				t.Error(asked, "opened under", other, err)
			}
			o = newOpening425(t, profile)
			o.run()
			start, err := o.run()
			if err != nil {
				t.Fatal(asked, err)
			}
			if _, err = o.pin(start); err != nil {
				t.Error(asked, "refresh", err)
			}
			o.answer = other
			if _, err = o.pin(start); err == nil {
				t.Error(asked, "refreshed as", other)
			}
		}
	})
}

// The assessment tool takes the transform from its caller.
func TestReaderTransformByContract425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		for contract, ok := range map[string]bool{readerContract: false, contract425: true} {
			c := columns425(t, 1)[0]
			if contract == readerContract {
				delete(c, "DATE_DMY_V1")
				delete(c, "DATE_DMY_DASH_V1")
			}
			b := binding425(t, contract, profile, c)
			pub := PublishedMatch{SemanticID: "urn:test:p", SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: b.Pin.Catalog.PublicationSetID}
			in := TableAssessInput{AnalysisID: Digest("analysis"), ExpectedRevision: 1, Candidate: TableCandidateRef{TermRef: pub.RevisionID}, Target: tableTarget(0, "urn:test:root", pub.SemanticID)}
			in.Target.Transform = TableTransform{ID: "DATE_DMY_V1", Version: 1, Args: wire255(csvObject{"proofHash": b.Pin.TypedColumns.ProofHash})}
			_, context, err := b.assessment(in, TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}, nil)
			if ok && (err != nil || previewObject(context)["targetProfile"].(csvObject)["dataType"] != "DATE") || !ok && !errors.Is(err, ErrInvalid) {
				t.Error(contract, err)
			}
		}
	})
}

// Identities already sent for v1 practices are frozen, so they are spelled
// out here instead of being derived from the implementation.
func TestReaderV1Opening425(t *testing.T) {
	vocabularies425(t, func(t *testing.T, profile string) {
		o := newOpening425(t, profile)
		o.run()
		start, err := o.run()
		if err != nil {
			t.Fatal(err)
		}
		unit := start.Profile.unitProfileRef()
		model := csvCommandKey([]any{"ouf.csv-reader-proofs.v1", start.ID, unit})
		original := csvCreate(start.Profile, start.CSV.Pin.Tenant)["commandKey"]
		command := csvCommandKey([]any{csvOpen, "ouf.csv-reader-proofs.v1", original, start.ID, model, int64(1)})
		if start.CSV.ModelID != model || o.open[0]["commandKey"] != command || len(o.open[0]) != 8 {
			t.Fatal("v1 identity", o.open[0])
		}
	})
}
