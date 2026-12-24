package analysis

import "slices"

const (
	readerContract   = "ouf.csv-reader-proofs.v1"
	readerContractV2 = "ouf.csv-reader-proofs.v2"
	readerContractV3 = "ouf.csv-reader-proofs.v3"

	integerReader = "INTEGER_V1"
	dateReader    = "DATE_ISO_V1"
	textReader    = "IDENTITY"
	readerXSD     = "http://www.w3.org/2001/XMLSchema#"
)

// csvReader is a reader whose counts a practice's proof can carry.
type csvReader struct {
	ID, Type, Name string
	Ranges         []string // XSD types it can fill
	Counters       []string // besides the valid and invalid counts
	counts         func(readerColumn) readerCounts
}

var (
	integerProof = csvReader{integerReader, "INTEGER", "numero intero", []string{"integer", "int"},
		[]string{"leadingZeroCount", "outsideIntCount", "overLimitCount"}, func(c readerColumn) readerCounts { return c.Integer }}
	isoProof = csvReader{dateReader, "DATE", "data", []string{"date"}, nil, func(c readerColumn) readerCounts { return c.Date }}
	dmyProof = csvReader{"DATE_DMY_V1", "DATE", "data (giorno/mese/anno)", []string{"date"},
		[]string{ambiguousCounter}, func(c readerColumn) readerCounts { return c.Slash }}
	dashProof = csvReader{"DATE_DMY_DASH_V1", "DATE", "data (giorno-mese-anno)", []string{"date"},
		[]string{ambiguousCounter}, func(c readerColumn) readerCounts { return c.Dash }}
)

// csvReaders is the only place that ties a proof contract to its readers. The
// contract always comes from the practice, never from a switch.
var csvReaders = map[string][]csvReader{
	readerContract:   {integerProof, isoProof},
	readerContractV2: {integerProof, isoProof, dmyProof, dashProof},
	readerContractV3: {integerProof, isoProof, dmyProof, dashProof},
}

// Every contract keeps the readers of the previous one.
var allReaders = csvReaders[readerContractV3]

// partialColumns tells whether the columns of a contract declare that a few
// cells are unreadable. Onboarding decides it, and its rule stays with the proof.
func partialColumns(contract string) bool { return contract == readerContractV3 }

func findReader(readers []csvReader, id string) (csvReader, bool) {
	n := slices.IndexFunc(readers, func(r csvReader) bool { return r.ID == id })
	if n < 0 {
		return csvReader{}, false
	}
	return readers[n], true
}

// readers returns what this practice can prove. Practices opened without
// typed columns keep the original pair.
func (pin CSVPin) readers() []csvReader { return csvReaders[pin.readerContract()] }

func (pin CSVPin) readerContract() string {
	if pin.TypedColumns == nil {
		return readerContract
	}
	return pin.TypedColumns.Contract
}

// typedReader accepts the untyped value of a decoded leaf.
func (pin CSVPin) typedReader(id any) bool {
	s, _ := id.(string)
	_, ok := findReader(pin.readers(), s)
	return ok
}

// TransformValid checks a caller's transform against this practice's readers.
func (pin CSVPin) TransformValid(in TableAssessInput) bool {
	t := in.Target.Transform
	return in.CSVTransformValid() && (!t.typedCSV() || pin.typedReader(t.ID))
}

// A saved proposal states its contract in the evidence, like the practice.
func (m RowModel) csvReaders() []csvReader {
	for _, e := range m.Evidence {
		if ref, _ := e["ref"].(string); e["id"] == readerMarker && csvReaders[ref] != nil {
			return csvReaders[ref]
		}
	}
	return csvReaders[readerContract]
}

const ambiguousCounter = "ambiguousCount"

type readerCounts struct {
	ValidCount, InvalidCount, LeadingZeroCount, OutsideIntCount, OverLimitCount, AmbiguousCount int
}

func (r csvReader) fields() []string {
	return append([]string{"validCount", "invalidCount"}, r.Counters...)
}

// wire holds exactly the counters that the contract gives to this reader.
func (r csvReader) wire(c readerColumn) map[string]int {
	n := r.counts(c)
	all := map[string]int{"validCount": n.ValidCount, "invalidCount": n.InvalidCount, "leadingZeroCount": n.LeadingZeroCount,
		"outsideIntCount": n.OutsideIntCount, "overLimitCount": n.OverLimitCount, ambiguousCounter: n.AmbiguousCount}
	out := map[string]int{}
	for _, k := range r.fields() {
		out[k] = all[k]
	}
	return out
}

// applies means that the reader reads every value of the column, or all but
// the unreadable cells of a partial one. A leading zero or an oversized number
// can still be a code.
func (r csvReader) applies(c readerColumn) bool {
	n := r.counts(c)
	return n.ValidCount > 0 && n.ValidCount+n.InvalidCount == c.NonNullCount && (n.InvalidCount == 0 || c.Partial) && n.LeadingZeroCount == 0 && n.OverLimitCount == 0
}
