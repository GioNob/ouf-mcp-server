package analysis

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// Private owner fixture. Only the counts and the hashes cross the simulated gateway.
const readerFile = `c0;c1;c2;c3;c4;c5;c6;c7;c8
privatoA;12;2024-02-29;001;12;37;2147483648;2147483648;23
privatoB; ;2024-03-01;002;misto;38;-2147483649;-2147483649;29`

type readerSemantic struct {
	*tableWorkerFixtureGateway
	t          *testing.T
	proofs     csvObject
	root       PublishedMatch
	properties []PublishedMatch
	calls      [][]string
}

func (g *readerSemantic) Dispatch(_ context.Context, req BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	return g.assess(req.Arguments, req.TableContext), "", nil
}

func (g *readerSemantic) assess(args, tc json.RawMessage) orchestration.GatewayResponse {
	t := g.t
	t.Helper()
	var in TableAssessInput
	if json.Unmarshal(args, &in) != nil {
		t.Fatal("request")
	}
	n := in.Target.Ordinal
	property := g.properties[n]
	ctx := previewObject(tc)
	profile := ctx["targetProfile"].(csvObject)
	digest, _ := rowHash(profile)
	tr := in.Target.Transform
	g.calls[n] = append(g.calls[n], tr.ID)
	if in.Candidate.TermRef != property.RevisionID || in.Target.SubjectRef != g.root.SemanticID || !slices.Equal(in.Target.Path, []string{property.SemanticID}) ||
		profile["subjectRef"] != in.Target.SubjectRef || profile["ordinal"] != json.Number(strconv.Itoa(n)) || profile["invalidCount"] != json.Number("0") ||
		ctx["targetContextDigest"] != strings.TrimPrefix(digest, "sha256:") || tr.Version != 1 {
		t.Fatal("target context", n)
	}
	col := g.proofs["columns"].([]csvObject)[n]
	rangeName := []string{"string", "integer", "date", "string", "string", "string", "int", "integer", "int"}[n]
	dataType := "STRING"
	count := 2
	evidence := csvObject{"code": "IDENTITY_TRANSFORM", "ordinal": n, "details": csvObject{"version": 1}}
	reject := func(verdict, code string) orchestration.GatewayResponse {
		return liveResponse(csvObject{"verdict": verdict, "reasonCodes": []string{code}, "gaps": []string{code}})
	}
	if tr.ID != "IDENTITY" {
		hash, _ := rowHash(previewObject(wire255(g.proofs)))
		if in.ExpectedRevision != 1 || previewObject(tr.Args)["proofHash"] != hash || len(previewObject(tr.Args)) != 1 {
			t.Fatal("proof binding", n)
		}
		dataType = map[string]string{"INTEGER_V1": "INTEGER", "DATE_ISO_V1": "DATE"}[tr.ID]
		count = col["nonNullCount"].(int)
		proof := col[tr.ID].(csvObject)
		if dataType == "" || count == 0 || proof["invalidCount"] != 0 || proof["validCount"] != count || profile["dataType"] != dataType || profile["nonNullCount"] != json.Number(strconv.Itoa(count)) {
			t.Fatal("reader counts", n)
		}
		if rangeName == "string" {
			return reject("INSUFFICIENT_EVIDENCE", "DATATYPE_RANGE_UNSUPPORTED")
		}
		if (rangeName == "date") != (tr.ID == "DATE_ISO_V1") {
			return reject("INCOMPATIBLE", "RANGE_TYPE_INCOMPATIBLE")
		}
		if rangeName == "int" && proof["outsideIntCount"] != 0 {
			return reject("INCOMPATIBLE", "CSV_INT32_OUT_OF_RANGE")
		}
		evidence = csvObject{"code": "CSV_READER_PROVEN", "ordinal": n, "details": csvObject{
			"reader": tr.ID, "contract": readerContract, "readerVersion": 1, "physicalType": "string", "dataType": dataType,
			"validCount": count, "nonNullCount": count, "invalidCount": 0, "proofHash": hash, "columnHash": col["columnHash"], "rangeIri": readerXSD + rangeName}}
	} else if rangeName != "string" {
		return reject("INCOMPATIBLE", "RANGE_TYPE_INCOMPATIBLE")
	}
	if profile["dataType"] != dataType || profile["nonNullCount"] != json.Number(strconv.Itoa(count)) {
		t.Fatal("profile", n)
	}
	term := func(p PublishedMatch, kind, role string) CSVTerm {
		return CSVTerm{SemanticID: p.SemanticID, Role: role, ArtifactType: kind, Published: publicationJSON(p), AssessRef: uuid.NewString(), BindingHash: Digest([]any{p, args})}
	}
	leaf := term(property, "PROPERTY", "COLUMN")
	a := TableAssessment{Verdict: "FIT", AssessRef: leaf.AssessRef, BindingHash: leaf.BindingHash, ExpiresAt: time.Now().Add(time.Hour), Published: leaf.Published, Terms: []CSVTerm{term(g.root, "CLASS", "ROW_CLASS"), leaf}, Evidence: []json.RawMessage{wire255(evidence)}}
	return liveResponse(previewObject(wire255(a)))
}

func TestCSVReaderOpenToProposal(t *testing.T) {
	v := owner255(t)
	t.Setenv(readerSetting, "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, i, ctx := interactiveCSV(t)
	pin := response255(v, "PIN_CSV_MIXED")
	proofs := pin["readerProofs"].(csvObject)
	for _, k := range []string{"fileHash", "sharedLists", "points", "readerProofs", "observedDate", "evidenceHashes", "practiceState"} {
		delete(pin, k)
	}
	source := v["PROPOSE_MIXED"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)["basis"].(csvObject)["source"].(csvObject)
	file := csv.NewReader(strings.NewReader(readerFile))
	file.Comma = ';'
	records, err := file.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	header := records[0]
	fields, stats := csvObject{}, csvObject{}
	var columns []csvObject
	for n, name := range header {
		fields[name] = csvObject{"type": "string", "nullable": false}
		stats[name] = csvObject{"nullCount": 0, "distinctCount": 2}
		blank, ints, dates, zero, outside := 0, 0, 0, 0, 0
		var low, high, first, last any
		for _, row := range records[1:] {
			s := strings.TrimSpace(row[n])
			if s == "" {
				blank++
				continue
			}
			if value, e := strconv.ParseInt(s, 10, 64); e == nil {
				ints++
				if len(s) > 1 && s[0] == '0' {
					zero++
				}
				if value > 2147483647 || value < -2147483648 {
					outside++
				}
				canonical := strconv.FormatInt(value, 10)
				if low == nil || strings.HasPrefix(s, "-") {
					low = canonical
				}
				if high == nil || !strings.HasPrefix(s, "-") {
					high = canonical
				}
			} else if _, e := time.Parse("2006-01-02", s); e == nil {
				dates++
				if first == nil {
					first = s
				}
				last = s
			}
		}
		count := 2 - blank
		integer := csvObject{"validCount": ints, "invalidCount": count - ints, "leadingZeroCount": zero, "overLimitCount": 0, "outsideIntCount": outside, "min": low, "max": high}
		date := csvObject{"validCount": dates, "invalidCount": count - dates, "min": first, "max": last}
		col := csvObject{"ordinal": n, "nullCount": 0, "blankCount": blank, "nonNullCount": count, "INTEGER_V1": integer, "DATE_ISO_V1": date}
		col["columnHash"], _ = rowHash([]any{readerContract, proofs["profileHash"], previewObject(wire255(col))})
		for _, p := range []csvObject{integer, date} {
			delete(p, "min")
			delete(p, "max")
		}
		columns = append(columns, col)
	}
	proofs["columns"] = columns
	source["projection"].(csvObject)["header"], source["projection"].(csvObject)["columns"] = header, fields
	source["observed"].(csvObject)["columns"] = stats
	pin["typedColumns"].(csvObject)["proofHash"], _ = rowHash(previewObject(wire255(proofs)))
	var unit UnitProfileRef
	json.Unmarshal(wire255(pin["unitProfileRef"]), &unit)
	d.Start.Profile = Profile{AssetID: pin["assetId"].(string), ProfileID: unit.ProfileID, Version: unit.Version, SchemaHash: unit.SchemaHash, UnitRef: "table:0", ColumnCount: len(header)}
	i.TenantID = pin["tenant"].(string)
	i.Scopes = append(i.Scopes, csvOpen)
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	co := Coordinator{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	g := &readerSemantic{t: t, proofs: proofs, calls: make([][]string, len(header))}
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case r.RowOperation == orchestration.RowPin:
			return liveResponse(pin), nil
		case r.RowOperation == orchestration.RowSource:
			return liveResponse(csvObject{"contract": readerContract, "readerProofs": proofs, "source": source}), nil
		case r.CapabilityID == "ouf.managed-source.preview":
			return liveResponse(csvObject{"origin": csvObject{"assetId": pin["assetId"]}, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "unitRef": "table:0", "view": "UNIT", "status": "READY", "offset": 0, "columnCount": len(header), "columns": []any{csvObject{"ordinal": 0, "name": header[0]}}, "hasMore": true, "nextOffset": 1}), nil
		case r.CapabilityID == "ouf.semantic.discovery.assess":
			return g.assess(r.Arguments, r.TableContext), nil
		}
		open := previewObject(r.Arguments)
		if open["expectedRevision"] != json.Number("1") {
			t.Fatal("OPEN revision")
		}
		d.Start.ID = open["batchId"].(string)
		reply := response255(v, "OPEN")
		reply["sourceId"], reply["onboardingVersionId"], reply["profileHash"] = pin["sourceId"], pin["practiceRef"], pin["profileHash"]
		return liveResponse(reply), nil
	}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	b, err := co.openCSV(ctx, i, d.Start.Profile, d.Start.Epoch, "sum")
	if err != nil {
		t.Fatal("opening",len(bridge.calls),err)
	}
	d.Start.CSV, d.AnalysisID, d.CatalogHash = b, d.Start.ID, b.catalog()
	now := time.Now().UTC()
	d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, d.Start.ID, now)
	g.tableWorkerFixtureGateway = &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}
	publish := func(id string) PublishedMatch {
		return PublishedMatch{SemanticID: id, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: b.Pin.Catalog.PublicationSetID}
	}
	g.root = publish(d.RowClass.ClassRef)
	items := make([]TableReviewItem, len(header))
	reading := CSVReading{Grain: "unit", Key: header[:1], Reason: "Una riga per elemento."}
	for n, name := range header {
		pub := publish(fmt.Sprintf("urn:fixture:p%d", n))
		g.properties = append(g.properties, pub)
		item := TableReviewItem{Ordinal: n, Name: name}
		o := TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}
		state := TableWorkState{Stage: TableAssess, Options: []TableWorkOption{o}, Sources: []TableWorkOption{o}}
		for attempt := 0; attempt < 2; attempt++ {
			job := TableWork{Start: d.Start, ClassRef: d.RowClass.ClassRef, CatalogHash: d.CatalogHash, Revision: d.Revision, Phase: "DISCOVERY", Lease: now.Add(BatchLease), Columns: []TableWorkItem{{Ordinal: n, Name: name, State: state}}}
			w := BatchWorker{Manifest: snap, Mandates: g, Now: func() time.Time { return now }}
			results, e := w.tableWork(t.Context(), new(tableWorkerFixtureStore), job, BatchLimits{})
			if e != nil || len(results) != 1 || results[0].BlockCode != "" {
				t.Fatal(n, e, results)
			}
			r := results[0]
			if r.State.Stage == TableAssess && len(r.State.Options) > 0 {
				// Restart between typed refusal and the single text attempt.
				var restored TableWorkState
				var saved CSVBinding
				if json.Unmarshal(wire255(r.State), &restored) != nil || json.Unmarshal(wire255(d.Start.CSV), &saved) != nil {
					t.Fatal("restart")
				}
				d.Start.CSV, state = &saved, restored
				d.Revision++
				continue
			}
			if n == 6 {
				if r.Disposition.Preferred != nil || len(r.State.Assessments) != 1 || !slices.Contains(r.State.Assessments[0].ReasonCodes, "CSV_INT32_OUT_OF_RANGE") {
					t.Fatal("int32")
				}
				item.Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Intervallo non compatibile."}
			} else {
				c := r.Disposition.Preferred
				if c == nil || c.Verdict != "FIT" {
					t.Fatal("no FIT", n)
				}
				item.Disposition = TableDisposition{Kind: "PUBLISHED", Preferred: c, Publication: &pub}
				fixtureMeaning(&item)
			}
			items[n] = item
			break
		}
	}
	want := []string{"IDENTITY", "INTEGER_V1", "DATE_ISO_V1", "IDENTITY", "IDENTITY", "IDENTITY", "", "INTEGER_V1", "INTEGER_V1"}
	for n, id := range want {
		calls := []string{id}
		if n == 5 {
			calls = []string{"INTEGER_V1", "IDENTITY"}
		}
		if n == 6 {
			calls = []string{"INTEGER_V1"}
		}
		if !slices.Equal(g.calls[n], calls) {
			t.Fatal(n, g.calls[n])
		}
	}
	rev, err := BuildCSV(d, items, reading, nil)
	if err != nil {
		t.Fatal("proposal", err)
	}
	proposal := rev.proposal(d.Start)
	if proposal["expectedRevision"] != int64(1) || proposal["batchId"] != d.AnalysisID {
		t.Fatal("selectors")
	}
	model := previewObject(rev.Basis)
	leaves := model["plan"].(csvObject)["leaves"].([]any)
	for n, id := range want {
		if id == "" {
			continue
		}
		leaf := leaves[n].(csvObject)
		if leaf["reader"] != id {
			t.Fatal(n, "reader")
		}
		if id == "IDENTITY" {
			continue
		}
		refs := leaf["evidenceRefs"].([]any)
		if len(refs) != 4 || refs[1] != readerMarker {
			t.Fatal(n, "refs")
		}
		ev := map[any]csvObject{}
		for _, x := range model["evidence"].([]any) {
			o := x.(csvObject)
			ev[o["id"]] = o
		}
		c := items[n].Disposition.Preferred
		if ev[refs[2]]["ref"] != c.AssessRef || ev[refs[2]]["detail"] != "sha256:"+c.BindingHash ||
			ev[refs[3]]["ref"] != previewObject(c.Evidence[0])["details"].(csvObject)["rangeIri"] || ev[refs[3]]["detail"] != columns[n]["columnHash"] {
			t.Fatal(n, "binding")
		}
	}
	for _, id := range []string{"IDENTITY", "DATE_ISO_V1", "INTEGER_V1"} {
		reading.Fields = map[string]CSVField{header[1]: {Reader: id}}
		_, err := BuildCSV(d, items, reading, nil)
		if (err == nil) != (id == "INTEGER_V1") {
			t.Fatal("explicit reader", id, err)
		}
	}
	reading.Fields = nil
	c := items[1].Disposition.Preferred
	original := c.Evidence[0]
	for _, field := range []string{"columnHash", "proofHash", "rangeIri", "reader", "nonNullCount", "invalidCount", "dataType"} {
		bad := previewObject(original)
		bad["details"].(csvObject)[field] = "changed"
		c.Evidence[0] = wire255(bad)
		if _, err := BuildCSV(d, items, reading, nil); err == nil {
			t.Fatal(field)
		}
	}
	c.Evidence[0] = original
	c.ExpiresAt = now.Add(-time.Hour)
	j := CSVTerms{Command: CSVCommand{Reading: reading}, AssessmentRevision: 99, Started: now}
	fresh, fit, err := j.assess(ctx, BatchWorker{Manifest: snap, Service: co.Service}, i, "sum", d, items, 1)
	if err != nil || !fit || fresh.Transform.ID != c.Transform.ID || fresh.AssessRef == c.AssessRef {
		t.Fatal("renewal", fit, err)
	}
}
