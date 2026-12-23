package analysis

import (
	"encoding/json"
	"fmt"
	"os"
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

func (p readerProofs) evidence(n int, leaf csvObject, assessment *TableCandidate) (csvObject, error) {
	const xsd = "http://www.w3.org/2001/XMLSchema#"
	target, _ := leaf["target"].(csvObject)
	if n >= len(p.Columns) || assessment == nil || strings.TrimSpace(assessment.AssessRef) == "" || !unitHash.MatchString(assessment.BindingHash) || target["role"] != "PROPERTY" || target["direction"] != "FORWARD" || leaf["action"] != "INCLUDE" || leaf["verdict"] != "FIT" {
		return nil, ErrProfile
	}
	for _, k := range []string{"constructor", "transformations", "nativeList", "codelist", "valueMapRef", "transformParams"} {
		if _, present := leaf[k]; present {
			return nil, ErrProfile
		}
	}
	c := p.Columns[n]
	if c.NonNullCount == 0 {
		return nil, ErrProfile
	}
	datatype := xsd + "date"
	if leaf["reader"] == "INTEGER_V1" {
		if c.Integer.InvalidCount != 0 || c.Integer.LeadingZeroCount != 0 || c.Integer.OverLimitCount != 0 {
			return nil, ErrProfile
		}
		datatype = xsd + "int"
		if c.Integer.OutsideIntCount > 0 {
			datatype = xsd + "integer"
		}
	} else if c.Date.InvalidCount != 0 {
		return nil, ErrProfile
	}
	id := fmt.Sprintf("reader-%d", n)
	leaf["evidenceRefs"] = []string{"file", readerMarker, fmt.Sprintf("assessment-%d", n), id}
	return csvObject{"id": id, "kind": "DECLARED", "ref": datatype, "detail": c.ColumnHash}, nil
}

// Use the selectors frozen at OPEN, also after a practice revision.
func (b CSVBinding) readerContext(batch string) csvObject {
	return csvObject{"practiceRef": b.Pin.PracticeRef, "analysisId": b.ModelID, "batchId": batch, "expectedRevision": *b.ReaderRevision}
}
