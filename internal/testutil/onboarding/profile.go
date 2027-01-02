// Package onboarding builds synthetic public owner responses for integration tests.
package onboarding

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/rowjson"
)

type Object = map[string]any

// Hash uses the same integer-only canonical form as Onboarding's RowJson.
func Hash(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var doc any
	if err := d.Decode(&doc); err != nil {
		panic(err)
	}
	h, err := rowjson.Hash(doc)
	if err != nil {
		panic(err)
	}
	return h
}

func Model(basis Object, profileHash, status string) Object {
	return Object{"contract": basis["contract"], "analysisId": basis["analysisId"], "revision": basis["revision"],
		"result": Object{"status": status, "binding": Object{"basisHash": Hash(basis), "profileHash": profileHash}}}
}

type Profile struct {
	Pin     analysis.Profile
	Columns []Object
}

func Names(n int, name func(int) string) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = name(i)
	}
	return names
}

// Flat hashes the entire public profile, including the empty layer inventory.
// Tests can inject historical, non-schema fields after computing the digest.
func Flat(asset, profile string, version int, names []string, open ...int) Profile {
	columns := make([]Object, len(names))
	for i, name := range names {
		columns[i] = Object{"name": name, "dataType": "STRING", "dataAccessLabel": "RESTRICTED"}
	}
	for _, i := range open {
		columns[i]["dataAccessLabel"] = "OPEN"
	}
	return flatColumns(asset, profile, version, columns)
}

func flatColumns(asset, profile string, version int, columns []Object) Profile {
	pin := analysis.Profile{AssetID: asset, ProfileID: profile, Version: version, ColumnCount: len(columns), SchemaHash: Hash([]any{columns, []any{}})}
	return Profile{pin, columns}
}

func Table(asset, profile string, version int, delimiter string, names []string) Profile {
	p := Flat(asset, profile, version, names)
	p.Pin.UnitRef = "table:0"
	p.Pin.SchemaHash = Hash([]any{"TABLE", delimiter, names})
	for i, col := range p.Columns {
		col["ordinal"], col["role"], col["baseType"] = i, "ATTRIBUTE", "string"
	}
	return p
}

func (p Profile) Page(offset, limit int) Object {
	if limit == 0 {
		limit = 128
	}
	end := min(offset+limit, len(p.Columns))
	pin := p.Pin
	page := Object{"profileId": pin.ProfileID, "profileVersion": pin.Version, "schemaHash": pin.SchemaHash,
		"columnCount": len(p.Columns), "columns": p.Columns[offset:end], "offset": offset, "nextOffset": end, "hasMore": end < len(p.Columns),
		"reasonCode": "COLUMN_PAGE", "workflowState": "PROFILE_COLUMNS", "allowedActions": []string{"READ_AGAIN"}}
	if pin.UnitRef == "" {
		page["view"], page["assetId"], page["format"] = "COLUMNS", pin.AssetID, "CSV"
	} else {
		page["view"], page["unitRef"], page["unitKind"] = "UNIT", pin.UnitRef, "TABLE"
		page["schema"], page["sourceKind"], page["status"] = "ouf.source-unit-profile.v1", "FILE", "READY"
		page["origin"] = Object{"assetId": pin.AssetID, "mediaType": "text/csv"}
		page["recordModel"] = "ONE_ROW_ONE_SOURCE_OBJECT"
	}
	return page
}

const ReaderContract = "ouf.csv-reader-proofs.v3"

// CSV keeps the lexical schema, unit, source and optional reader proof
// separate. Each digest covers exactly the preceding public projection.
func CSV(doc analysis.RowModel, asset, practice, delimiter string, header, decisions []string, typed bool) (Profile, analysis.CSVPin, json.RawMessage) {
	u := doc.Source.UnitProfileRef
	preview := Table(asset, u.ProfileID, u.Version, delimiter, header)
	u.SchemaHash = preview.Pin.SchemaHash
	pin := analysis.CSVPin{
		Tenant: doc.Tenant, SourceID: "csv-" + practice, PracticeRef: practice, AssetID: asset, Unit: u,
		Verification: "PROFILE_VERIFIED", ColumnCount: len(header), AccessPolicyRef: "urn:ouf:csv:access:v1",
		Contracts: []string{doc.Contract, "ouf.mapping-bundle.v1", "ouf.lot-outcome.v1"}, Catalog: doc.Catalog,
		Generation: "urn:ouf:catalog:1", Version: 1, State: "ACTIVE", EligibleFrom: time.Now().UTC().Add(-time.Hour), Classifications: []json.RawMessage{},
	}
	columns := Object{}
	for n, name := range header {
		columns[name] = Object{"type": "string"}
		pin.KeyDecisions = append(pin.KeyDecisions, analysis.KeyDecision{Ordinal: n, Code: decisions[n]})
	}
	projection := Object{"encoding": "UTF-8", "delimiter": delimiter, "quote": "\"", "header": header, "columns": columns}
	source := Object{"schemaVersion": "1", "projection": projection}
	source["schemaHash"] = Hash(source)
	source["mode"], source["sourceId"], source["unitProfileRef"] = "CSV", pin.SourceID, u
	pin.ProfileHash = Hash(source)
	if typed {
		readers := make([]Object, len(header))
		for i := range readers {
			readers[i] = Object{"ordinal": i, "reader": "IDENTITY"}
		}
		proof := Object{"contract": ReaderContract, "profileHash": pin.ProfileHash, "columnCount": pin.ColumnCount, "columns": readers}
		source = Object{"contract": ReaderContract, "source": source, "readerProofs": proof}
		// The concrete reader pin is private to analysis. Use its wire shape.
		raw, err := json.Marshal(Object{"typedColumns": Object{"contract": ReaderContract, "proofHash": Hash(proof)}})
		if err != nil {
			panic(err)
		}
		if err := json.Unmarshal(raw, &pin); err != nil {
			panic(err)
		}
	}
	raw, err := json.Marshal(source)
	if err != nil {
		panic(err)
	}
	return preview, pin, raw
}
