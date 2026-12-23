package analysis

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const readerContract = "ouf.csv-reader-proofs.v1"
const readerMarker = "csv-typed-v1"
const readerSetting = "OUF_MCP_CSV_READER_PROOFS_V1_ENABLED"

type readerPin struct {
	Contract  string `json:"contract"`
	ProofHash string `json:"proofHash"`
}

// CSVReadings exposes counts from the frozen source, never cells or proof material.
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
		}
	}
	return out
}

func (c readerColumn) description(id string) string {
	name := "testo"
	switch id {
	case integerReader:
		name = "numero intero"
	case dateReader:
		name = "data"
	}
	if c.NonNullCount == 1 {
		return name + ", 1 riga letta"
	}
	return fmt.Sprintf("%s, %d righe lette", name, c.NonNullCount)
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
		if leaf.Action == "INCLUDE" && (leaf.Reader == textReader || leaf.Reader == integerReader || leaf.Reader == dateReader) {
			out = append(out, CSVReadingSummary{n, p.Columns[n].description(leaf.Reader)})
		}
	}
	return out
}

type readerColumn struct {
	Ordinal, NullCount, BlankCount, NonNullCount int
	ColumnHash                                   string
	Integer                                      struct{ ValidCount, InvalidCount, LeadingZeroCount, OutsideIntCount, OverLimitCount int } `json:"INTEGER_V1"`
	Date                                         struct{ ValidCount, InvalidCount int }                                                    `json:"DATE_ISO_V1"`
}
type readerProofs struct {
	Contract, FileHash, ProfileHash string
	UnitProfileRef                  UnitProfileRef
	RowCount                        int64
	Columns                         []readerColumn
}

func negotiateReaders() bool {
	return manifest.CodelistEnabled() && strings.EqualFold(os.Getenv(readerSetting), "true")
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
	if !b.Pin.reduced() || marker.Contract != readerContract || b.ReaderRevision == nil || *b.ReaderRevision < 0 || *b.ReaderRevision > 2147483647 || !ValidEvidenceJSON(b.ReaderProofs) {
		return p, ErrProfile
	}
	fields, ok := closedFields(b.ReaderProofs, "contract", "profileHash", "fileHash", "unitProfileRef", "rowCount", "columns")
	if !ok || json.Unmarshal(b.ReaderProofs, &p) != nil || p.Contract != readerContract || p.ProfileHash != b.Pin.ProfileHash || p.UnitProfileRef != b.Pin.Unit || !unitHash.MatchString(p.FileHash) || p.RowCount != src.Observed.RowCount || p.RowCount < 1 || p.RowCount > 10000 || len(p.Columns) != len(src.Projection.Header) {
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
		f, ok := closedFields(cols[n], "ordinal", "nullCount", "blankCount", "nonNullCount", "columnHash", "INTEGER_V1", "DATE_ISO_V1")
		if !ok || c.Ordinal != n || !unitHash.MatchString(c.ColumnHash) || int64(c.NullCount) != src.Observed.Columns[src.Projection.Header[n]].NullCount {
			return p, ErrProfile
		}
		if _, ok = closedFields(f["INTEGER_V1"], "validCount", "invalidCount", "leadingZeroCount", "outsideIntCount", "overLimitCount"); !ok {
			return p, ErrProfile
		}
		if _, ok = closedFields(f["DATE_ISO_V1"], "validCount", "invalidCount"); !ok {
			return p, ErrProfile
		}
		i, d := c.Integer, c.Date
		for _, v := range []int{c.NullCount, c.BlankCount, c.NonNullCount, i.ValidCount, i.InvalidCount, d.ValidCount, d.InvalidCount, i.LeadingZeroCount, i.OutsideIntCount, i.OverLimitCount} {
			if v < 0 || int64(v) > p.RowCount {
				return p, ErrProfile
			}
		}
		if c.NullCount+c.BlankCount+c.NonNullCount != int(p.RowCount) || i.ValidCount+i.InvalidCount != c.NonNullCount || d.ValidCount+d.InvalidCount != c.NonNullCount || i.ValidCount+d.ValidCount > c.NonNullCount || max(i.LeadingZeroCount, i.OutsideIntCount, i.OverLimitCount) > i.ValidCount {
			return p, ErrProfile
		}
	}
	return p, nil
}

const (
	integerReader = "INTEGER_V1"
	dateReader    = "DATE_ISO_V1"
	textReader    = "IDENTITY"
	readerXSD     = "http://www.w3.org/2001/XMLSchema#"
)

func (c readerColumn) reader() string {
	i := c.Integer
	integer := i.InvalidCount == 0 && i.ValidCount == c.NonNullCount && i.LeadingZeroCount == 0 && i.OverLimitCount == 0
	date := c.Date.InvalidCount == 0 && c.Date.ValidCount == c.NonNullCount
	switch {
	case c.NonNullCount == 0 || integer == date:
		return textReader
	case integer:
		return integerReader
	default:
		return dateReader
	}
}

func (c readerColumn) matchesType(iri string) bool {
	switch c.reader() {
	case integerReader:
		return iri == readerXSD+"integer" || iri == readerXSD+"int"
	case dateReader:
		return iri == readerXSD+"date"
	}
	return false
}

func (t TableTransform) typedCSV() bool { return t.ID == integerReader || t.ID == dateReader }

func (t TableTransform) proofHash() string {
	var hash string
	if args, ok := closedFields(t.Args, "proofHash"); ok && json.Unmarshal(args["proofHash"], &hash) == nil && unitHash.MatchString(hash) {
		return hash
	}
	return ""
}

func (t TableTransform) csvType() string {
	if t.ID == integerReader {
		return "INTEGER"
	}
	return "DATE"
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
func (c readerColumn) provenRange(a TableCandidate, hash string) string {
	if a.Verdict != "FIT" || !a.Transform.typedCSV() || a.Transform.Version != 1 || a.Transform.ID != c.reader() ||
		a.Transform.proofHash() != hash || hash == "" || a.Group != nil || a.Codelist != nil {
		return ""
	}
	var iri string
	for _, raw := range a.Evidence {
		e := previewObject(raw)
		if e["code"] != "CSV_READER_PROVEN" {
			continue
		}
		d, _ := e["details"].(csvObject)
		if iri != "" || e["ordinal"] != json.Number(strconv.Itoa(c.Ordinal)) || d["contract"] != readerContract ||
			d["reader"] != a.Transform.ID || d["readerVersion"] != json.Number("1") || d["physicalType"] != "string" ||
			d["dataType"] != a.Transform.csvType() || d["columnHash"] != c.ColumnHash || d["proofHash"] != hash ||
			d["nonNullCount"] != json.Number(strconv.Itoa(c.NonNullCount)) || d["validCount"] != json.Number(strconv.Itoa(c.NonNullCount)) || d["invalidCount"] != json.Number("0") {
			return ""
		}
		iri, _ = d["rangeIri"].(string)
		if !c.matchesType(iri) || iri == readerXSD+"int" && c.Integer.OutsideIntCount != 0 {
			return ""
		}
	}
	return iri
}

func (p readerProofs) evidence(n int, leaf csvObject, assessment *TableCandidate, hash string) (csvObject, error) {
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
	datatype := c.provenRange(*assessment, hash)
	if datatype == "" {
		return nil, ErrProfile
	}
	id := fmt.Sprintf("reader-%d", n)
	leaf["evidenceRefs"] = []string{"file", readerMarker, fmt.Sprintf("assessment-%d", n), id}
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
