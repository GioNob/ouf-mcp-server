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

// The same file with a certain slash, a doubtful slash and a certain dash.
const readerFileV2 = `c0;c1;c2;c3;c4;c5;c6;c7;c8;c9;c10;c11
privatoA;12;2024-02-29;001;12;37;2147483648;2147483648;23;22/10/1999;03/04/2026;22-10-1999
privatoB; ;2024-03-01;002;misto;38;-2147483649;-2147483649;29;03/04/2026;05/06/2026;03-04-2026`

// A hundred rows of the same kind. In the last two columns one cell is
// unreadable, so the third version keeps them as a date and as an integer.
func readerFileV3() string {
	lines := strings.Split(readerFileV2, "\n")
	rows := []string{lines[0] + ";c12;c13"}
	for n := range 100 {
		_, rest, _ := strings.Cut(lines[1+n%2], ";")
		date, number := "22/10/1999", strconv.Itoa(n+1)
		if n == 40 {
			date = "31/02/2026"
		}
		if n == 41 {
			number = "da definire"
		}
		rows = append(rows, fmt.Sprintf("privato%d;%s;%s;%s", n, rest, date, number))
	}
	return strings.Join(rows, "\n")
}

type readerSemantic struct {
	*tableWorkerFixtureGateway
	t           *testing.T
	proofs      csvObject
	publicProof csvObject
	root        PublishedMatch
	rows        int
	properties  []PublishedMatch
	calls       [][]string
}

func (g *readerSemantic) Dispatch(_ context.Context, req BatchMandateDispatch, _ int64) (orchestration.GatewayResponse, string, error) {
	return g.assess(req.Arguments, req.TableContext), "", nil
}

func (g *readerSemantic) assess(args, tc json.RawMessage) orchestration.GatewayResponse {
	t := g.t
	t.Helper()
	var in TableAssessInput
	if json.Unmarshal(args, &in) != nil || in.AnalysisID != g.view.AnalysisID || !in.Valid() {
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
		profile["subjectRef"] != in.Target.SubjectRef || profile["ordinal"] != json.Number(strconv.Itoa(n)) ||
		ctx["targetContextDigest"] != strings.TrimPrefix(digest, "sha256:") || tr.Version != 1 {
		t.Fatal("target context", n)
	}
	col := g.proofs["columns"].([]csvObject)[n]
	rangeName := []string{"string", "integer", "date", "string", "string", "string", "int", "integer", "int", "date", "date", "date", "date", "int"}[n]
	dataType := "STRING"
	// Reconcile the private counts even for IDENTITY and rejected readers.
	// The public target must not carry these statistics, even as nulls.
	count := col["nonNullCount"].(int)
	if count+col["blankCount"].(int)+col["nullCount"].(int) != g.rows {
		t.Fatal("reader row count", n)
	}
	for _, key := range []string{"nonNullCount", "invalidCount", "validCount", "blankCount", "nullCount"} {
		if _, present := profile[key]; present {
			t.Fatal("private reader count in profile", n, key)
		}
	}
	evidence := csvObject{"code": "IDENTITY_TRANSFORM", "ordinal": n, "details": csvObject{"version": 1}}
	reject := func(verdict, code string) orchestration.GatewayResponse {
		return liveResponse(csvObject{"verdict": verdict, "reasonCodes": []string{code}, "gaps": []string{code}})
	}
	if tr.ID == "IDENTITY" && string(tr.Args) != "{}" {
		t.Fatal("text with arguments")
	}
	if tr.ID != "IDENTITY" {
		hash, _ := rowHash(previewObject(wire255(g.publicProof)))
		if in.ExpectedRevision != 1 || previewObject(tr.Args)["proofHash"] != hash || len(previewObject(tr.Args)) != 1 {
			t.Fatal("proof binding", n)
		}
		dataType = map[string]string{"INTEGER_V1": "INTEGER", "DATE_ISO_V1": "DATE", "DATE_DMY_V1": "DATE", "DATE_DMY_DASH_V1": "DATE"}[tr.ID]
		proof := col[tr.ID].(csvObject)
		invalid := proof["invalidCount"].(int)
		if dataType == "" || count == 0 || invalid != 0 && col["partial"] != true || proof["validCount"] != count-invalid || profile["dataType"] != dataType {
			t.Fatal("reader counts", n)
		}
		if tr.ID == "INTEGER_V1" && (proof["leadingZeroCount"] != 0 || proof["overLimitCount"] != 0) {
			t.Fatal("ineligible integer", n)
		}
		if rangeName == "string" {
			return reject("INSUFFICIENT_EVIDENCE", "DATATYPE_RANGE_UNSUPPORTED")
		}
		if (rangeName == "date") != (dataType == "DATE") {
			return reject("INCOMPATIBLE", "RANGE_TYPE_INCOMPATIBLE")
		}
		if rangeName == "int" && proof["outsideIntCount"] != 0 {
			return reject("INCOMPATIBLE", "CSV_INT32_OUT_OF_RANGE")
		}
		details := csvObject{
			"reader": tr.ID, "contract": g.proofs["contract"], "readerVersion": 1, "physicalType": "string", "dataType": dataType,
			"proofHash": hash, "rangeIri": readerXSD + rangeName}
		if proof["ambiguousCount"] != nil && proof["ambiguousCount"] != 0 {
			details["requiresConfirmation"] = true
		}
		// Semantic always copies this flag, also when it is false.
		details["partial"] = col["partial"] == true
		if tr.ID == "INTEGER_V1" && proof["outsideIntCount"] != 0 {
			details["requiresBigInteger"] = true
		}
		evidence = csvObject{"code": "CSV_READER_PROVEN", "ordinal": n, "details": details}
	} else if rangeName != "string" {
		return reject("INCOMPATIBLE", "RANGE_TYPE_INCOMPATIBLE")
	}
	if profile["dataType"] != dataType {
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
	for _, contract := range []string{readerContract, contract425, contract439} {
		t.Run(contract, func(t *testing.T) {
			vocabularies425(t, func(t *testing.T, profile string) { readerOpenToProposal(t, contract, profile) })
		})
	}
}

func readerOpenToProposal(t *testing.T, contract, profile string) {
	v := owner255(t)
	italian, tolerant := contract != readerContract, contract == contract439
	content := readerFile
	if italian {
		content = readerFileV2
		t.Setenv(setting425, "true")
	}
	if tolerant {
		content = readerFileV3()
		t.Setenv(setting439, "true")
	}
	t.Setenv(readerSetting, "true")
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, _, snap, i, ctx := interactiveCSV(t)
	pin := response255(v, "PIN_CSV_MIXED")
	proofs := pin["readerProofs"].(csvObject)
	for _, k := range []string{"fileHash", "sharedLists", "points", "readerProofs", "observedDate", "evidenceHashes", "practiceState"} {
		delete(pin, k)
	}
	pin["extensions"], pin["typedColumns"].(csvObject)["contract"], proofs["contract"] = []string{profile}, contract, contract
	source := v["PROPOSE_MIXED"].(csvObject)["request"].(csvObject)["body"].(csvObject)["Arguments"].(csvObject)["basis"].(csvObject)["source"].(csvObject)
	proofs["fileHash"] = "sha256:" + BatchEvidenceHash([]byte(content))
	file := csv.NewReader(strings.NewReader(content))
	file.Comma = ';'
	records, err := file.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	header, rows := records[0], len(records)-1
	fields, stats := csvObject{}, csvObject{}
	var columns []csvObject
	for n, name := range header {
		fields[name] = csvObject{"type": "string", "nullable": false}
		stats[name] = csvObject{"nullCount": 0, "distinctCount": rows}
		blank, ints, dates, zero, outside := 0, 0, 0, 0, 0
		var low, high, first, last any
		var minValue, maxValue int64
		for _, row := range records[1:] {
			s := strings.TrimSpace(row[n])
			if s == "" {
				blank++
				continue
			}
			if value, e := strconv.ParseInt(s, 10, 64); e == nil {
				ints++
				if digits := strings.TrimLeft(s, "+-"); len(digits) > 1 && digits[0] == '0' {
					zero++
				}
				if value > 2147483647 || value < -2147483648 {
					outside++
				}
				canonical := strconv.FormatInt(value, 10)
				if low == nil || value < minValue {
					low, minValue = canonical, value
				}
				if high == nil || value > maxValue {
					high, maxValue = canonical, value
				}
			} else if _, e := time.Parse("2006-01-02", s); e == nil {
				dates++
				if first == nil || s < first.(string) {
					first = s
				}
				if last == nil || s > last.(string) {
					last = s
				}
			}
		}
		count := rows - blank
		dmy := func(layout string) csvObject {
			valid, doubt, sure := 0, 0, false
			var first, last any
			for _, row := range records[1:] {
				day, e := time.Parse(layout, strings.TrimSpace(row[n]))
				if e != nil {
					continue
				}
				valid++
				sure = sure || day.Day() > 12
				if day.Day() != int(day.Month()) {
					doubt++
				}
				iso := day.Format(time.DateOnly)
				if first == nil || iso < first.(string) {
					first = iso
				}
				if last == nil || iso > last.(string) {
					last = iso
				}
			}
			if sure {
				doubt = 0
			}
			return csvObject{"validCount": valid, "invalidCount": count - valid, "ambiguousCount": doubt, "min": first, "max": last}
		}
		integer := csvObject{"validCount": ints, "invalidCount": count - ints, "leadingZeroCount": zero, "overLimitCount": 0, "outsideIntCount": outside, "min": low, "max": high}
		date := csvObject{"validCount": dates, "invalidCount": count - dates, "min": first, "max": last}
		col := csvObject{"ordinal": n, "nullCount": 0, "blankCount": blank, "nonNullCount": count, "INTEGER_V1": integer, "DATE_ISO_V1": date}
		private := []csvObject{integer, date}
		if italian {
			slash, dash := dmy("02/01/2006"), dmy("02-01-2006")
			col["DATE_DMY_V1"], col["DATE_DMY_DASH_V1"] = slash, dash
			private = append(private, slash, dash)
		}
		if tolerant {
			col["partial"] = n > 11
		}
		col["columnHash"], _ = rowHash([]any{contract, proofs["profileHash"], previewObject(wire255(col))})
		for _, p := range private {
			delete(p, "min")
			delete(p, "max")
		}
		columns = append(columns, col)
	}
	proofs["columns"], proofs["rowCount"] = columns, rows
	source["observed"].(csvObject)["rowCount"] = rows
	if tolerant {
		proofs["partialRule"] = csvObject{"minReadablePerMille": 990, "minValues": 100}
	}
	source["projection"].(csvObject)["header"], source["projection"].(csvObject)["columns"] = header, fields
	source["observed"].(csvObject)["columns"] = stats
	pin["typedColumns"].(csvObject)["proofHash"], _ = rowHash(previewObject(wire255(proofs)))
	publicProof := previewObject(wire255(proofs))
	publicFixture(pin, source, publicProof)
	var unit UnitProfileRef
	json.Unmarshal(wire255(pin["unitProfileRef"]), &unit)
	d.Start.Profile = Profile{AssetID: pin["assetId"].(string), ProfileID: unit.ProfileID, Version: unit.Version, SchemaHash: unit.SchemaHash, UnitRef: "table:0", ColumnCount: len(header)}
	i.TenantID = pin["tenant"].(string)
	i.Scopes = append(i.Scopes, csvOpen, csvRead)
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	co := Coordinator{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	g := &readerSemantic{t: t, rows: rows, proofs: proofs, publicProof: publicProof, calls: make([][]string, len(header))}
	var assessKeys []string
	bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case r.RowOperation == orchestration.RowPin:
			return liveResponse(pin), nil
		case r.CapabilityID == csvRead:
			return liveResponse(openedPractice(pin)), nil
		case r.RowOperation == orchestration.RowSource:
			return liveResponse(csvObject{"contract": contract, "readerProofs": publicProof, "source": source}), nil
		case r.CapabilityID == "ouf.managed-source.preview":
			return liveResponse(csvObject{"origin": csvObject{"assetId": pin["assetId"]}, "profileId": unit.ProfileID, "profileVersion": unit.Version, "schemaHash": unit.SchemaHash, "unitRef": "table:0", "headerConfirmed": true, "view": "UNIT", "status": "READY", "offset": 0, "columnCount": len(header), "columns": []any{csvObject{"ordinal": 0, "name": header[0]}}, "hasMore": true, "nextOffset": 1}), nil
		case r.CapabilityID == "ouf.semantic.discovery.assess":
			assessKeys = append(assessKeys, r.IdempotencyKey)
			return g.assess(r.Arguments, r.TableContext), nil
		}
		open := previewObject(r.Arguments)
		// Onboarding RowCsvPractice:659-684, ChatbotContractTest:698.
		if _, ok := closedFields(r.Arguments, "assetId", "contract", "unitProfileRef", "commandKey", "batchId", "analysisId", "readerProofsContract", "expectedRevision"); !ok || len(open) != 8 {
			t.Fatal("typed OPEN fields")
		}
		if open["expectedRevision"] != json.Number("1") || open["readerProofsContract"] != contract {
			t.Fatal("OPEN", open["readerProofsContract"])
		}
		d.Start.ID = open["batchId"].(string)
		// ChatbotContractTest:698, with the selectors of this typed run.
		reply := previewObject(example934(t, "csv-open"))
		reply["sourceId"], reply["onboardingVersionId"], reply["profileHash"] = pin["sourceId"], pin["practiceRef"], pin["profileHash"]
		reply["practiceRef"] = pin["practiceRef"]
		for _, step := range []string{"next", "resume"} {
			reply[step].(csvObject)["arguments"] = csvObject{"sourceId": pin["sourceId"], "onboardingVersionId": pin["practiceRef"]}
		}
		return liveResponse(reply), nil
	}
	d.Start.Epoch = decisionEpoch(bridge.decision)
	b, err := co.openCSV(ctx, i, BatchIDForVersion(IdentityScope(i), d.Start.Profile, d.Start.Epoch, 1), d.Start.Profile, d.Start.Epoch, "sum", contract)
	if err != nil {
		t.Fatal("opening", len(bridge.calls), err)
	}
	// From here on the practice speaks for itself.
	t.Setenv(setting425, "false")
	t.Setenv(setting439, "false")
	d.Start.CSV, d.AnalysisID, d.CatalogHash = b, d.Start.ID, b.catalog()
	now := time.Now().UTC()
	d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, d.Start.ID, now)
	g.tableWorkerFixtureGateway = &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}
	ctx = WithBatchMandateGateway(ctx, g)
	publish := func(id string) PublishedMatch {
		return PublishedMatch{SemanticID: id, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: b.Pin.Catalog.PublicationSetID}
	}
	g.root = publish(d.RowClass.ClassRef)
	d.RowClass.Candidates = []TableClassCandidate{{ClassRef: g.root.SemanticID, Publication: &g.root, Published: publicationJSON(g.root), Definition: json.RawMessage(`{"text":"Classe della riga"}`)}}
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
	alternatives := []int{1, 2, 5, 6, 7, 8}
	if italian {
		want = append(want, "DATE_DMY_V1", "DATE_DMY_V1", "DATE_DMY_DASH_V1")
		alternatives = append(alternatives, 9, 10, 11)
	}
	if tolerant {
		want = append(want, "DATE_DMY_V1", "INTEGER_V1")
		alternatives = append(alternatives, 12, 13)
	}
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
	t.Run("MeaningReviewTypedEvidence", func(t *testing.T) { checkMeaningReaders(t, d, items, reading) })
	proposal := rev.proposal(d.Start)
	t.Run("without exchange or versioning", func(t *testing.T) {
		t.Setenv(manifest.CodelistSetting, "false")
		t.Setenv(manifest.CodelistV3Setting, "false")
		if manifest.CodelistEnabled() || manifest.CSVVersionEnabled() {
			t.Fatal("unexpected exchange")
		}
		ordinary := rev.proposal(d.Start)
		if ordinary["expectedRevision"] != int64(1) || Digest(ordinary) != Digest(proposal) {
			t.Fatal("different typed command")
		}
	})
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
			ev[refs[3]]["ref"] != previewObject(c.Evidence[0])["details"].(csvObject)["rangeIri"] || ev[refs[3]]["detail"] != nil || ev["file"]["detail"] != nil || ev[readerMarker]["detail"] != nil {
			t.Fatal(n, "binding")
		}
	}
	marker := model["evidence"].([]any)[1].(csvObject)
	if marker["id"] != readerMarker || marker["ref"] != contract || !hasReaderProofs(rev.Basis) {
		t.Fatal("marker", marker)
	}
	if italian {
		doubtful := items[10].Disposition.Preferred
		original := doubtful.Evidence[0]
		for name, edit := range map[string]func(csvObject){
			"hidden doubt":   func(d csvObject) { delete(d, "requiresConfirmation") },
			"resolved doubt": func(d csvObject) { d["requiresConfirmation"] = false },
			"v1 receipt":     func(d csvObject) { d["contract"] = readerContract },
			"other reader":   func(d csvObject) { d["reader"] = "DATE_DMY_DASH_V1" },
		} {
			bad := previewObject(original)
			edit(bad["details"].(csvObject))
			doubtful.Evidence[0] = wire255(bad)
			if _, err := BuildCSV(d, items, reading, nil); err == nil {
				t.Error(name)
			}
		}
		doubtful.Evidence[0] = original
		all := ""
		readings := map[int]string{2: "data" + all, 9: "data (giorno/mese/anno)" + all, 10: "data (giorno/mese/anno)" + all + ", chiedi conferma del formato alla persona", 11: "data (giorno-mese-anno)" + all}
		if tolerant {
			readings[12] = "data (giorno/mese/anno), le celle illeggibili resteranno vuote"
			readings[13] = "numero intero, le celle illeggibili resteranno vuote"
		}
		for _, r := range b.PlanReadings(rev.Basis) {
			if text, ok := readings[r.Ordinal]; ok && r.Reading != text {
				t.Error(r)
			}
			delete(readings, r.Ordinal)
		}
		if len(readings) != 0 {
			t.Error("readings missing", readings)
		}
		dated := reading
		dated.Key = []string{header[9]}
		if _, err := BuildCSV(d, items, dated, nil); err == nil {
			t.Error("date key")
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
	tr := c.Transform
	c.Transform = csvText()
	if _, err := BuildCSV(d, items, reading, nil); err == nil {
		t.Error("typed receipt reused as text")
	}
	c.Transform = tr
	reading.Key = []string{header[1]}
	if _, err := BuildCSV(d, items, reading, nil); err == nil {
		t.Error("numeric key")
	}
	reading.Key = header[:1]
	var restoredItems []TableReviewItem
	if json.Unmarshal(wire255(items), &restoredItems) != nil {
		t.Fatal("restart before renewal")
	}
	items = restoredItems
	c = items[1].Disposition.Preferred
	c.ExpiresAt = now.Add(-time.Hour)
	j := CSVTerms{Command: CSVCommand{Reading: reading}, AssessmentRevision: 99, Started: now}
	fresh, fit, err := j.assess(ctx, BatchWorker{Manifest: snap, Service: co.Service}, i, "sum", d, items, 1)
	if err != nil || !fit || fresh.Transform.ID != c.Transform.ID || fresh.AssessRef == c.AssessRef {
		t.Fatal("renewal", fit, err)
	}
	// Identical retries keep the operation key. Renewing a second time
	// must not retrieve the previous expired receipt from admission.
	for _, revision := range []int64{99, 100} {
		j.AssessmentRevision = revision
		if _, ok, e := j.assess(ctx, BatchWorker{Manifest: snap, Service: co.Service}, i, "sum", d, items, 1); e != nil || !ok {
			t.Fatal("renewal retry", e)
		}
	}
	if len(assessKeys) != 3 || assessKeys[0] == "" || assessKeys[0] != assessKeys[1] || assessKeys[1] == assessKeys[2] {
		t.Error("renewal admission keys")
	}
	j.Pin, j.OwnerVersion = &b.Pin, b.PracticeVersion
	j.Refreshed = map[int]TableCandidate{1: fresh}
	j.Required = []string{g.root.SemanticID}
	for n, item := range items {
		if item.Disposition.Kind == "EXCLUDE" {
			continue
		}
		if n != 1 {
			j.Refreshed[n] = *item.Disposition.Preferred
		}
		j.Required = append(j.Required, g.properties[n].SemanticID)
	}
	if err := j.Install(&d, items); err != nil {
		t.Fatal("install renewed receipts", err)
	}
	if items[1].Disposition.Preferred.AssessRef != fresh.AssessRef {
		t.Fatal("old reference")
	}
	if _, err := BuildCSV(d, items, reading, nil); err != nil {
		t.Fatal("renewed proposal", err)
	}
	// Run both alternative searches through the same owner checks. A
	// restart between questions must not reset the path or its reader.
	for _, pipeline := range []bool{false, true} {
		for _, n := range alternatives {
			item := items[n]
			item.Disposition = TableDisposition{Kind: "OPEN"}
			p := newPipeline(d, now)
			p.Columns[n] = &csvColumnSearch{Intent: item.Name, Stage: 5}
			p.startColumn(d, item)
			pub := g.properties[n]
			opt := TableWorkOption{TermRef: pub.SemanticID, Publication: &pub}
			if n == 6 {
				opt.RangeIRI = readerXSD + "int"
			}
			p.Journal.CatalogLabels[pub.SemanticID] = item.Name
			p.Journal.addCatalogOption(nil, opt, 0)
			g.calls[n] = nil
			w := BatchWorker{Manifest: snap, Service: co.Service}
			for attempt := 0; attempt < 2 && p.Journal.Frontier.Checked == 0; attempt++ {
				if pipeline {
					err = p.assess(item, func(o TableWorkOption, in TableAssessInput) (TableCandidate, error) {
						return w.AssessTableTarget(ctx, i, "sum", d, TableWorkItem{Ordinal: n, Name: item.Name}, o, in)
					}, d)
				} else {
					err = p.Journal.catalogAssessStep(d, items, func(j CSVTerms, trial []TableReviewItem) (TableCandidate, bool, error) {
						return j.assess(ctx, w, i, "sum", d, trial, n)
					})
				}
				if err != nil {
					t.Fatal("alternative", pipeline, n, err)
				}
				p = restartPipeline(t, p)
			}
			f := p.Journal.Frontier
			fits := f.Fits
			if pipeline {
				fits = p.Columns[n].Fits
			}
			sequence := []string{want[n]}
			if n == 5 {
				sequence = []string{"INTEGER_V1", "IDENTITY"}
			}
			if n == 6 {
				sequence = []string{"IDENTITY"}
			}
			if !slices.Equal(g.calls[n], sequence) || f.Checked != 1 || f.TextFallback || n == 6 && len(fits) != 0 || n != 6 && (len(fits) != 1 || fits[0].Candidate.Transform.ID != want[n]) {
				t.Fatal("alternative", pipeline, n, g.calls[n], len(fits))
			}
		}
	}
}

func TestCSVReaderSelection(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	t.Setenv(readerSetting, "true")
	var c readerColumn
	c.NonNullCount, c.Integer.ValidCount, c.Date.InvalidCount = 1, 1, 1
	if c.reader() != integerReader || (readerColumn{}).reader() != textReader {
		t.Fatal("counts")
	}
	c.Integer.OverLimitCount = 1
	if c.reader() != textReader {
		t.Fatal("limit")
	}
	c.Integer.OverLimitCount, c.Date.ValidCount, c.Date.InvalidCount = 0, 1, 0
	if c.reader() != textReader {
		t.Fatal("ambiguous")
	}
	c.Date.ValidCount, c.Date.InvalidCount = 0, 1
	b := &CSVBinding{ReaderProofs: wire255(readerProofs{Columns: []readerColumn{c}})}
	if b.csvTransform(0, TableWorkOption{}, false).ID != textReader {
		t.Fatal("legacy")
	}
	b.Pin.TypedColumns = &readerPin{Contract: readerContract, ProofHash: "sha256:" + Digest(1)}
	if !b.mostlyTyped(0) || b.mostlyTyped(1) {
		t.Fatal("expected only the profiled integer column to suppress generic names")
	}
	for _, test := range []struct{ iri, want string }{
		{readerXSD + "string", textReader}, {readerXSD + "integer", integerReader}, {readerXSD + "int", integerReader}, {"", integerReader},
	} {
		var term csvCatalogTerm
		term.Definition.RangeRefs = []string{test.iri}
		if got := b.csvTransform(0, term.option(), false); got.ID != test.want {
			t.Error(test.iri, got.ID)
		}
	}
	name := "x"
	for _, r := range []CSVReading{{Key: []string{name}}, {Nodes: json.RawMessage(`[{"path":[{"key":["x"]}]}]`)}} {
		if !r.TextOnly(TableReviewItem{Name: name}) {
			t.Error("key")
		}
	}
	if !(CSVReading{}).TextOnly(TableReviewItem{Disposition: TableDisposition{Role: "IDENTITY"}}) {
		t.Error("identity")
	}
	job := TableWork{Start: BatchStart{CSV: b}}
	col := TableWorkItem{CSVTextOnly: true, State: TableWorkState{Options: []TableWorkOption{{}}}}
	if col.assessmentTarget(job).Transform.ID != textReader {
		t.Error("worker identity")
	}
	for _, code := range []string{"RANGE_TYPE_INCOMPATIBLE", "DATATYPE_RANGE_UNSUPPORTED", "CSV_INT32_OUT_OF_RANGE", "CSV_READER_PROOF_MISMATCH", "TARGET_VALUES_INVALID", "DOMAIN_NOT_ESTABLISHED"} {
		candidate := TableCandidate{Transform: b.csvTransform(0, TableWorkOption{}, false), TableAssessment: TableAssessment{Verdict: "INCOMPATIBLE", ReasonCodes: []string{code}}}
		if candidate.retryAsText() != (code == "RANGE_TYPE_INCOMPATIBLE" || code == "DATATYPE_RANGE_UNSUPPORTED") {
			t.Error(code)
		}
		candidate.Transform = csvText()
		if candidate.retryAsText() {
			t.Error("loop", code)
		}
	}
	t.Setenv(readerSetting, "false")
	if b.csvTransform(0, TableWorkOption{}, false).ID != textReader {
		t.Fatal("disabled")
	}
}
