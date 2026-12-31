package analysis

import (
	"encoding/json"
	"testing"
)

// The receipt has the shape that Semantic writes for the reduced proof of a
// CSV: the partial flag is always there, the other two only when true.
func TestReaderReceiptFlags(t *testing.T) {
	hash := "sha256:" + Digest("proof")
	marker := readerPin{Contract: readerContractV3, ProofHash: hash}
	const date, integer = "DATE_DMY_V1", integerReader
	for _, x := range []struct {
		name   string
		column readerColumn
		flags  csvObject
		ok     bool
	}{
		{"whole", readerColumn{Reader: date}, csvObject{"partial": false}, true},
		{"partial", readerColumn{Reader: date, Partial: true}, csvObject{"partial": true}, true},
		{"undeclared partial", readerColumn{Reader: date, Partial: true}, csvObject{}, false},
		{"denied partial", readerColumn{Reader: date, Partial: true}, csvObject{"partial": false}, false},
		{"invented partial", readerColumn{Reader: date}, csvObject{"partial": true}, false},
		{"text partial", readerColumn{Reader: date, Partial: true}, csvObject{"partial": "true"}, false},
		{"confirm", readerColumn{Reader: date, RequiresConfirmation: true}, csvObject{"partial": false, "requiresConfirmation": true}, true},
		{"silent doubt", readerColumn{Reader: date, RequiresConfirmation: true}, csvObject{"partial": false}, false},
		{"false doubt", readerColumn{Reader: date}, csvObject{"partial": false, "requiresConfirmation": false}, false},
		{"big", readerColumn{Reader: integer, RequiresBigInteger: true}, csvObject{"partial": false, "requiresBigInteger": true}, true},
		{"silent big", readerColumn{Reader: integer, RequiresBigInteger: true}, csvObject{"partial": false}, false},
		{"unknown flag", readerColumn{Reader: date}, csvObject{"partial": false, "other": true}, false},
	} {
		t.Run(x.name, func(t *testing.T) {
			iri, kind := readerXSD+"date", "DATE"
			if x.column.Reader == integer {
				iri, kind = readerXSD+"integer", "INTEGER"
			}
			details := csvObject{"contract": readerContractV3, "reader": x.column.Reader, "readerVersion": 1, "physicalType": "string",
				"dataType": kind, "proofHash": hash, "rangeIri": iri}
			for k, v := range x.flags {
				details[k] = v
			}
			args, _ := json.Marshal(csvObject{"proofHash": hash})
			a := TableCandidate{Transform: TableTransform{ID: x.column.Reader, Version: 1, Args: args}, TableAssessment: TableAssessment{Verdict: "FIT",
				Evidence: []json.RawMessage{wire255(csvObject{"code": "CSV_READER_PROVEN", "ordinal": 0, "details": details})}}}
			if got := x.column.provenRange(a, marker) == iri; got != x.ok {
				t.Fatal("receipt", got)
			}
		})
	}
}
