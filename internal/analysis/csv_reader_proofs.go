package analysis

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const readerMarker = "csv-typed-v1"
const readerSetting = "OUF_MCP_CSV_READER_PROOFS_V1_ENABLED"

// This switch only picks the contract of a new opening. Open practices carry
// their own, so turning it off leaves them running.
const readerV2Setting = "OUF_MCP_CSV_READER_PROOFS_V2_ENABLED"

// Same rule as the second version, over which it prevails.
const readerV3Setting = "OUF_MCP_CSV_READER_PROOFS_V3_ENABLED"

type readerPin struct {
	Contract  string `json:"contract"`
	ProofHash string `json:"proofHash"`
}

// CSVReadings describes the negotiated reader without exposing proof material.
func (b *CSVBinding) CSVReadings(items []TableItem) []TableItem {
	if b == nil || b.Pin.TypedColumns == nil || !negotiateReaders() {
		return items
	}
	var p readerProofs
	if json.Unmarshal(b.ReaderProofs, &p) != nil {
		return items
	}
	out := slices.Clone(items)
	for i, item := range out {
		n := item.Ordinal
		if n < 0 || n >= len(p.Columns) || item.Reading != "" {
			continue
		}
		c := item.Disposition.Preferred
		if c != nil && c.Verdict == "FIT" && item.Disposition.Kind != "EXCLUDE" {
			out[i].Reading = p.Columns[n].description(c.Transform.ID)
		} else if c == nil && item.Disposition.Kind != "EXCLUDE" {
			out[i].Reading = p.Columns[n].missed()
		}
	}
	return out
}

// CSVMissedReading tells why a column that looks typed is read as text.
func (b *CSVBinding) CSVMissedReading(n int) string {
	if b == nil || b.Pin.TypedColumns == nil || !negotiateReaders() {
		return ""
	}
	var p readerProofs
	if json.Unmarshal(b.ReaderProofs, &p) != nil || n < 0 || n >= len(p.Columns) {
		return ""
	}
	return p.Columns[n].missed()
}

// missed applies no threshold: the owner's rule already left the column as
// text. It only says which reader most of the cells suit, and how many do not.
// Leading zeros and oversized numbers make a code, not a number with mistakes.
func (c readerColumn) missed() string {
	if c.reader() != textReader {
		return ""
	}
	for _, r := range allReaders {
		n := r.counts(c)
		if n.InvalidCount == 0 || n.ValidCount <= c.NonNullCount/2 || n.LeadingZeroCount > 0 || n.OverLimitCount > 0 {
			continue
		}
		wrong := c.NonNullCount - n.ValidCount
		if wrong == 1 {
			return fmt.Sprintf("testo: 1 cella su %d non si legge come %s, correggendola nel file la colonna può avere questo tipo", c.NonNullCount, r.Name)
		}
		return fmt.Sprintf("testo: %d celle su %d non si leggono come %s, correggendole nel file la colonna può avere questo tipo", wrong, c.NonNullCount, r.Name)
	}
	return ""
}

func (c readerColumn) description(id string) string {
	if c.Reader != "" {
		if id == textReader {
			return "testo"
		}
		r, ok := findReader(allReaders, id)
		if !ok || id != c.Reader {
			return ""
		}
		s := r.Name
		if c.Partial {
			s += ", le celle illeggibili resteranno vuote"
		}
		if c.RequiresConfirmation {
			s += ", chiedi conferma del formato alla persona"
		}
		if c.RequiresBigInteger {
			s += ", usa xsd:integer"
		}
		return s
	}
	name, read, note := "testo", c.NonNullCount, ""
	if r, ok := findReader(allReaders, id); ok {
		name = r.Name
		n := r.counts(c)
		if c.Partial {
			read, note = n.ValidCount, fmt.Sprintf(", %d illeggibili resteranno vuote", n.InvalidCount)
			if n.InvalidCount == 1 {
				note = ", 1 illeggibile resterà vuota"
			}
		}
		if n.AmbiguousCount > 0 {
			note += ", da confermare"
		}
	}
	if read == 1 {
		return name + ", 1 riga letta" + note
	}
	return fmt.Sprintf("%s, %d righe lette%s", name, read, note)
}

type CSVReadingSummary struct {
	Ordinal int    `json:"ordinal"`
	Reading string `json:"reading"`
}

func (b *CSVBinding) PlanReadings(basis json.RawMessage) []CSVReadingSummary {
	if b == nil || b.Pin.TypedColumns == nil || !negotiateReaders() {
		return nil
	}
	var p readerProofs
	var model struct {
		Plan struct {
			Leaves []struct{ Action, Reader string }
		}
	}
	if json.Unmarshal(b.ReaderProofs, &p) != nil || json.Unmarshal(basis, &model) != nil || len(p.Columns) != len(model.Plan.Leaves) {
		return nil
	}
	var out []CSVReadingSummary
	for n, leaf := range model.Plan.Leaves {
		if leaf.Action == "INCLUDE" && (leaf.Reader == textReader || b.Pin.typedReader(leaf.Reader)) {
			out = append(out, CSVReadingSummary{n, p.Columns[n].description(leaf.Reader)})
		}
	}
	return out
}

type readerColumn struct {
	Reader                                       string
	RequiresConfirmation, RequiresBigInteger     bool
	Ordinal, NullCount, BlankCount, NonNullCount int
	ColumnHash                                   string
	Partial                                      bool         // from the third contract on
	Integer                                      readerCounts `json:"INTEGER_V1"`
	Date                                         readerCounts `json:"DATE_ISO_V1"`
	Slash                                        readerCounts `json:"DATE_DMY_V1"`
	Dash                                         readerCounts `json:"DATE_DMY_DASH_V1"`
}
type readerProofs struct {
	ColumnCount                     int
	Contract, FileHash, ProfileHash string
	UnitProfileRef                  UnitProfileRef
	RowCount                        int64
	Columns                         []readerColumn
}

func negotiateReaders() bool {
	return manifest.RowModelV2Enabled() && strings.EqualFold(os.Getenv(readerSetting), "true")
}

// openingContract is empty for v1, the meaning of the field in openings saved
// before it existed.
func openingContract() string {
	switch {
	case strings.EqualFold(os.Getenv(readerV3Setting), "true"):
		return readerContractV3
	case strings.EqualFold(os.Getenv(readerV2Setting), "true"):
		return readerContractV2
	}
	return ""
}

// savedContract reads the version kept with a pending opening.
func savedContract(saved string) string {
	if saved == "" {
		return readerContract
	}
	return saved
}

// The transport omits the extrema. Its digest is reproducible, while the
// individual column hashes are opaque declarations by Onboarding.
func (b CSVBinding) readers(src csvSource) (readerProofs, error) {
	var p readerProofs
	marker := b.Pin.TypedColumns
	if marker == nil {
		if len(b.ReaderProofs) != 0 || b.ReaderRevision != nil {
			return p, ErrProfile
		}
		return p, nil
	}
	readers := csvReaders[marker.Contract]
	if !b.Pin.public() && !b.Pin.reduced() || readers == nil || b.ReaderRevision == nil || *b.ReaderRevision < 0 || *b.ReaderRevision > 2147483647 || !ValidEvidenceJSON(b.ReaderProofs) {
		return p, ErrProfile
	}
	if b.Pin.public() {
		return b.publicReaders(src, readers)
	}
	partial := partialColumns(marker.Contract)
	root := []string{"contract", "profileHash", "fileHash", "unitProfileRef", "rowCount", "columns"}
	names := []string{"ordinal", "nullCount", "blankCount", "nonNullCount", "columnHash"}
	if partial {
		root, names = append(root, "partialRule"), append(names, "partial")
	}
	for _, r := range readers {
		names = append(names, r.ID)
	}
	fields, ok := closedFields(b.ReaderProofs, root...)
	if !ok || partial && !validPartialRule(fields["partialRule"]) || json.Unmarshal(b.ReaderProofs, &p) != nil || p.Contract != marker.Contract || p.ProfileHash != b.Pin.ProfileHash || p.UnitProfileRef != b.Pin.Unit || !unitHash.MatchString(p.FileHash) || p.RowCount != src.Observed.RowCount || p.RowCount < 1 || p.RowCount > contracts.MaxFileRows || len(p.Columns) != len(src.Projection.Header) {
		return p, ErrProfile
	}
	canonical, err := canonicalCSVArguments(b.ReaderProofs)
	if err != nil || len(canonical) > 256<<10 {
		return p, ErrProfile
	}
	h, err := rowHash(previewObject(canonical))
	if err != nil || h != marker.ProofHash {
		return p, ErrProfile
	}
	if _, ok = closedFields(fields["unitProfileRef"], "profileId", "profileVersion", "unitRef", "schemaHash"); !ok {
		return p, ErrProfile
	}
	var cols []json.RawMessage
	if json.Unmarshal(fields["columns"], &cols) != nil {
		return p, ErrProfile
	}
	for n, c := range p.Columns {
		f, ok := closedFields(cols[n], names...)
		if !ok || c.Ordinal != n || !unitHash.MatchString(c.ColumnHash) || int64(c.NullCount) != src.Observed.Columns[src.Projection.Header[n]].NullCount {
			return p, ErrProfile
		}
		for _, v := range []int{c.NullCount, c.BlankCount, c.NonNullCount} {
			if v < 0 || int64(v) > p.RowCount {
				return p, ErrProfile
			}
		}
		valid := 0
		for _, r := range readers {
			if _, ok = closedFields(f[r.ID], r.fields()...); !ok {
				return p, ErrProfile
			}
			counts := r.wire(c)
			for _, v := range counts {
				if v < 0 || int64(v) > p.RowCount {
					return p, ErrProfile
				}
			}
			for _, k := range r.Counters {
				if counts[k] > counts["validCount"] {
					return p, ErrProfile
				}
			}
			if counts["validCount"]+counts["invalidCount"] != c.NonNullCount {
				return p, ErrProfile
			}
			valid += counts["validCount"]
		}
		// The accepted forms are disjoint: a value has one reader at most.
		if c.NullCount+c.BlankCount+c.NonNullCount != int(p.RowCount) || valid > c.NonNullCount {
			return p, ErrProfile
		}
	}
	return p, nil
}

// The rule is the owner's. MCP checks its form and never applies it.
func validPartialRule(raw json.RawMessage) bool {
	var rule struct{ MinReadablePerMille, MinValues int }
	_, ok := closedFields(raw, "minReadablePerMille", "minValues")
	return ok && json.Unmarshal(raw, &rule) == nil && rule.MinReadablePerMille >= 900 && rule.MinReadablePerMille <= 1000 && rule.MinValues >= 1 && rule.MinValues <= 10000
}

// reader is the only one that applies to the column. A reader absent from the
// practice's contract has no counts and never qualifies.
// Use only the counts already frozen for this practice.
func (b *CSVBinding) mostlyTyped(n int) bool {
	if b == nil || b.Pin.TypedColumns == nil || !negotiateReaders() {
		return false
	}
	var p readerProofs
	if json.Unmarshal(b.ReaderProofs, &p) != nil || n < 0 || n >= len(p.Columns) {
		return false
	}
	return p.Columns[n].mostlyTyped(b.Pin.readers())
}

func (c readerColumn) mostlyTyped(readers []csvReader) bool {
	if c.Reader != "" {
		return c.Reader != textReader
	}
	// The proof guarantees disjoint formats. Require at least 90% dates
	// or 90% numbers, excluding integer readings that may represent codes.
	dates, numbers := 0, 0
	for _, r := range readers {
		counts := r.counts(c)
		switch r.Type {
		case "DATE":
			dates += counts.ValidCount
		case "INTEGER":
			if counts.LeadingZeroCount == 0 && counts.OverLimitCount == 0 {
				numbers += counts.ValidCount
			}
		}
	}
	return c.NonNullCount > 0 && max(dates, numbers) >= c.NonNullCount-c.NonNullCount/10
}

func (c readerColumn) reader() string {
	if c.Reader != "" {
		return c.Reader
	}
	found := textReader
	for _, r := range allReaders {
		if !r.applies(c) {
			continue
		}
		if found != textReader {
			return textReader
		}
		found = r.ID
	}
	return found
}

func (c readerColumn) matchesType(iri string) bool {
	r, ok := findReader(allReaders, c.reader())
	name, xsd := strings.CutPrefix(iri, readerXSD)
	return ok && xsd && !(c.RequiresBigInteger && name == "int") && slices.Contains(r.Ranges, name)
}

func (t TableTransform) typedCSV() bool {
	_, ok := findReader(allReaders, t.ID)
	return ok
}

func (t TableTransform) proofHash() string {
	var hash string
	if args, ok := closedFields(t.Args, "proofHash"); ok && json.Unmarshal(args["proofHash"], &hash) == nil && unitHash.MatchString(hash) {
		return hash
	}
	return ""
}

func (t TableTransform) csvType() string {
	r, _ := findReader(allReaders, t.ID)
	return r.Type
}

func csvText() TableTransform {
	return TableTransform{ID: textReader, Version: 1, Args: json.RawMessage("{}")}
}

// Names, sample values and uniqueness are deliberately absent. A known
// incompatible range saves a call but never establishes compatibility.
func (b *CSVBinding) csvTransform(n int, option TableWorkOption, textOnly bool) TableTransform {
	if b == nil || b.Pin.TypedColumns == nil || !negotiateReaders() || textOnly {
		return csvText()
	}
	var p readerProofs
	if json.Unmarshal(b.ReaderProofs, &p) != nil || n < 0 || n >= len(p.Columns) {
		return TableTransform{}
	}
	c := p.Columns[n]
	// A numeric range still needs Semantic's exact bounds check. In
	// particular, an out-of-range int is not a request for text.
	if c.reader() == textReader || option.RangeIRI != "" && !c.matchesType(option.RangeIRI) {
		return csvText()
	}
	args, _ := json.Marshal(csvObject{"proofHash": b.Pin.TypedColumns.ProofHash})
	return TableTransform{ID: c.reader(), Version: 1, Args: args}
}

// TextOnly identifies declared keys and fields reserved for other readers.
func (r CSVReading) TextOnly(item TableReviewItem) bool {
	name := item.Name
	f := r.Fields[name]
	if item.Disposition.KeyPosition != nil || item.Disposition.KeyRef != "" || item.Disposition.Role == "IDENTITY" || item.Disposition.Kind == "NATIVE_KEY" ||
		slices.Contains(r.Key, name) || f.Node == "dataset" || len(f.Target)+len(f.Constructor)+len(f.NativeList)+len(f.Codelist)+len(f.Transformations) != 0 {
		return true
	}
	for _, g := range r.Groups {
		if slices.Contains(g.Key, name) {
			return true
		}
	}
	var nodes []struct{ Path []struct{ Key []string } }
	if len(r.Nodes) != 0 && json.Unmarshal(r.Nodes, &nodes) != nil {
		return true
	}
	for _, node := range nodes {
		for _, step := range node.Path {
			if slices.Contains(step.Key, name) {
				return true
			}
		}
	}
	return false
}

// Only a type refusal permits a different question. A failed proof,
// an out-of-range integer or a transport error is never a text fallback.
func (c TableCandidate) retryAsText() bool {
	if !c.Transform.typedCSV() || c.Verdict != "INCOMPATIBLE" && c.Verdict != "INSUFFICIENT_EVIDENCE" || len(c.ReasonCodes) == 0 {
		return false
	}
	for _, code := range c.ReasonCodes {
		if code != "RANGE_TYPE_INCOMPATIBLE" && code != "DATATYPE_RANGE_UNSUPPORTED" {
			return false
		}
	}
	return true
}

// A restored text receipt must not retain the evidence of a typed FIT.
func (c TableCandidate) textReceipt() bool {
	return c.Transform.csvIdentity() &&
		!slices.ContainsFunc(c.Evidence, func(e json.RawMessage) bool { return previewObject(e)["code"] == "CSV_READER_PROVEN" })
}

func (c TableCandidate) sameReader(old TableCandidate) bool {
	if !old.Transform.typedCSV() && !c.Transform.typedCSV() {
		return true
	}
	return c.Transform.ID == old.Transform.ID && c.Transform.Version == old.Transform.Version &&
		c.Transform.proofHash() != "" && c.Transform.proofHash() == old.Transform.proofHash()
}

// Recheck the receipt after restore too. Small integers can fit either XSD
// range, so only Semantic can say which range this property actually has.
func (c readerColumn) provenRange(a TableCandidate, marker readerPin) string {
	hash := marker.ProofHash
	reader, known := findReader(csvReaders[marker.Contract], a.Transform.ID)
	if !known || a.Verdict != "FIT" || a.Transform.Version != 1 || a.Transform.ID != c.reader() ||
		a.Transform.proofHash() != hash || hash == "" || a.Group != nil || a.Codelist != nil {
		return ""
	}
	counts := reader.counts(c)
	var iri string
	for _, raw := range a.Evidence {
		e := previewObject(raw)
		if e["code"] != "CSV_READER_PROVEN" {
			continue
		}
		d, _ := e["details"].(csvObject)
		if iri != "" || e["ordinal"] != json.Number(strconv.Itoa(c.Ordinal)) || d["contract"] != marker.Contract ||
			d["reader"] != a.Transform.ID || d["readerVersion"] != json.Number("1") || d["physicalType"] != "string" ||
			d["dataType"] != reader.Type || d["proofHash"] != hash || c.Reader == "" && (d["columnHash"] != c.ColumnHash || d["proofHash"] != hash ||
			d["nonNullCount"] != json.Number(strconv.Itoa(c.NonNullCount)) || d["validCount"] != json.Number(strconv.Itoa(counts.ValidCount)) || d["invalidCount"] != json.Number(strconv.Itoa(counts.InvalidCount))) {
			return ""
		}
		if c.Reader != "" {
			for k := range d {
				switch k {
				case "contract", "reader", "readerVersion", "physicalType", "dataType", "proofHash", "rangeIri", "partial", "requiresConfirmation", "requiresBigInteger":
				default:
					return ""
				}
			}
			if !c.sameFlags(d) {
				return ""
			}
		}
		// A doubt about day and month must reach the person who confirms.
		if doubt := counts.AmbiguousCount; c.Reader == "" && slices.Contains(reader.Counters, ambiguousCounter) {
			if said, ok := d[ambiguousCounter]; ok && said != json.Number(strconv.Itoa(doubt)) || !ok && doubt > 0 {
				return ""
			}
		}
		iri, _ = d["rangeIri"].(string)
		if !c.matchesType(iri) || iri == readerXSD+"int" && c.Integer.OutsideIntCount != 0 {
			return ""
		}
	}
	return iri
}

// sameFlags compares the receipt with the frozen column. Semantic always copies
// the partial flag of a typed column. The other two only exist when true.
func (c readerColumn) sameFlags(d csvObject) bool {
	if partial, ok := d["partial"]; partial != c.Partial && (ok || c.Partial) {
		return false
	}
	for flag, on := range map[string]bool{"requiresConfirmation": c.RequiresConfirmation, "requiresBigInteger": c.RequiresBigInteger} {
		if value, ok := d[flag]; ok != on || on && value != true {
			return false
		}
	}
	return true
}

func (p readerProofs) evidence(n int, leaf csvObject, assessment *TableCandidate, marker readerPin) (csvObject, error) {
	target, _ := leaf["target"].(csvObject)
	if n >= len(p.Columns) || assessment == nil || strings.TrimSpace(assessment.AssessRef) == "" || target["propertyIri"] != assessment.TermRef || leaf["reader"] != assessment.Transform.ID || !unitHash.MatchString(assessment.receiptHash()) || target["role"] != "PROPERTY" || target["direction"] != "FORWARD" || leaf["action"] != "INCLUDE" || leaf["verdict"] != "FIT" {
		return nil, ErrProfile
	}
	for _, k := range []string{"constructor", "transformations", "nativeList", "codelist", "valueMapRef", "transformParams"} {
		if _, present := leaf[k]; present {
			return nil, ErrProfile
		}
	}
	c := p.Columns[n]
	datatype := c.provenRange(*assessment, marker)
	if datatype == "" {
		return nil, ErrProfile
	}
	id := fmt.Sprintf("reader-%d", n)
	leaf["evidenceRefs"] = []string{"file", readerMarker, fmt.Sprintf("assessment-%d", n), id}
	if c.Reader != "" {
		return csvObject{"id": id, "kind": "DECLARED", "ref": datatype}, nil
	}
	return csvObject{"id": id, "kind": "DECLARED", "ref": datatype, "detail": c.ColumnHash}, nil
}

func (c TableCandidate) receiptHash() string {
	if c.Transform.typedCSV() && ValidBatchHash(c.BindingHash) {
		return "sha256:" + c.BindingHash
	}
	return c.BindingHash
}

// Use the selectors frozen at OPEN, also after a practice revision.
func (b CSVBinding) readerContext(batch string) csvObject {
	return csvObject{"practiceRef": b.Pin.PracticeRef, "analysisId": b.ModelID, "batchId": batch, "expectedRevision": *b.ReaderRevision}
}

// Bind the decision document itself. IDENTITY has no partial flag, and
// the two positive-only flags cannot be supplied as false or null.
func (b CSVBinding) publicReaders(src csvSource, readers []csvReader) (readerProofs, error) {
	var p readerProofs
	raw := b.ReaderProofs
	h, e := rowHash(previewObject(raw))
	fields, ok := closedFields(raw, "contract", "profileHash", "columnCount", "columns")
	if !ok || e != nil || len(raw) > 256<<10 || h != b.Pin.TypedColumns.ProofHash || json.Unmarshal(raw, &p) != nil || p.Contract != b.Pin.readerContract() || p.ProfileHash != b.Pin.ProfileHash || p.ColumnCount != len(src.Projection.Header) || len(p.Columns) != p.ColumnCount {
		return p, ErrProfile
	}
	var cols []json.RawMessage
	if json.Unmarshal(fields["columns"], &cols) != nil {
		return p, ErrProfile
	}
	for i, c := range p.Columns {
		v := previewObject(cols[i])
		if c.Ordinal != i || v["ordinal"] == nil || v["reader"] != c.Reader {
			return p, ErrProfile
		}
		if c.Reader == textReader {
			if len(v) != 2 {
				return p, ErrProfile
			}
			continue
		}
		rd, ok := findReader(readers, c.Reader)
		if !ok || v["partial"] != c.Partial || c.Partial && !partialColumns(p.Contract) {
			return p, ErrProfile
		}
		keys := []string{"ordinal", "reader", "partial"}
		if c.RequiresConfirmation {
			if !slices.Contains(rd.Counters, ambiguousCounter) {
				return p, ErrProfile
			}
			keys = append(keys, "requiresConfirmation")
		}
		if c.RequiresBigInteger {
			if rd.Type != "INTEGER" {
				return p, ErrProfile
			}
			keys = append(keys, "requiresBigInteger")
		}
		if _, ok := closedFields(cols[i], keys...); !ok {
			return p, ErrProfile
		}
	}
	return p, nil
}
