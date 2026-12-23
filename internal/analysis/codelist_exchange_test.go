package analysis

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

func TestCodelistReaderRevision(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	start := BatchStart{CSV: &CSVBinding{}}
	rev := CSVRevision{Revision: 2, OwnerVersion: 5, Basis: json.RawMessage(`{"evidence":[{"id":"csv-typed-v1","ref":"ouf.csv-reader-proofs.v1"}]}`)}
	for _, discovery := range []int64{0, 7, 1<<31 - 1} {
		rev.DraftRevision = discovery + 1
		if rev.proposal(start)["expectedRevision"] != discovery {
			t.Fatal("wrong discovery revision", discovery)
		}
	}
	rev.DraftRevision++
	if rev.proposal(start) != nil {
		t.Fatal("revision outside discovery range")
	}
	rev.Basis = json.RawMessage(`{"evidence":[]}`)
	if _, present := rev.proposal(start)["expectedRevision"]; present {
		t.Fatal("reader selector without proof")
	}
}

func TestCodelistExchangeV2_336(t *testing.T) {
	dir := os.Getenv("OUF_CODELIST_EXCHANGE_V2_TEST_DIR")
	if dir == "" {
		t.Skip("set OUF_CODELIST_EXCHANGE_V2_TEST_DIR to the Onboarding export")
	}
	enable336(t)
	testCodelistExchange(t, dir, true)
}

func TestCodelistExchange(t *testing.T) {
	testCodelistExchange(t, os.Getenv("OUF_CODELIST_EXCHANGE_TEST_DIR"), false)
}

func testCodelistExchange(t *testing.T, dir string, v2 bool) {
	if dir == "" {
		dir = "../../contracts/ouf.codelist-exchange.v1"
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			t.Skip("set OUF_CODELIST_EXCHANGE_TEST_DIR to the Onboarding export")
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors map[string]struct {
		Request struct {
			Body struct {
				Arguments                   json.RawMessage
				RequestHash, IdempotencyKey string
			}
		}
		Response, Abstention struct{ Body json.RawMessage }
	}
	if err = json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistSetting, "true")
	var pin CSVPin
	if err = json.Unmarshal(vectors["PIN_CHAT"].Response.Body, &pin); err != nil {
		t.Fatal(err)
	}
	p := Profile{AssetID: pin.AssetID, ProfileID: pin.Unit.ProfileID, Version: pin.Unit.Version, UnitRef: pin.Unit.UnitRef, SchemaHash: pin.Unit.SchemaHash, ColumnCount: 2}
	badPin := pin
	badPin.Generation = "not an iri"
	if !pin.validFor(pin.Tenant, p) || badPin.validFor(pin.Tenant, p) {
		t.Fatal("generation")
	}
	t.Run("PROJECT", func(t *testing.T) {
		q := vectors["PROJECT"].Request.Body
		var in struct {
			BatchID, AnalysisID string
			UnitProfileRef      UnitProfileRef
			CodelistProposals   []json.RawMessage
		}
		if err := json.Unmarshal(q.Arguments, &in); err != nil {
			t.Fatal(err)
		}
		var reply rowReadReply
		body := vectors["SUMMARY_API"].Response.Body
		if err := json.Unmarshal(body, &reply); err != nil {
			t.Fatal(err)
		}
		u := in.UnitProfileRef
		row := RowProgress{ModelID: in.AnalysisID, Contracts: rowV2Contracts(), CatalogHash: reply.VerifiedCatalog.Hash, SchemaColumns: 1, CodelistProposals: in.CodelistProposals}
		start := BatchStart{ID: in.BatchID, Row: &row, Profile: Profile{ProfileID: u.ProfileID, UnitRef: u.UnitRef, Version: u.Version, SchemaHash: u.SchemaHash}}
		if err := row.PinMutation(start, RowAction{}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			args, err := row.MutationArguments(start)
			if err != nil || row.Mutation.CommandKey != q.IdempotencyKey || fmt.Sprintf("%x", sha256.Sum256(args)) != q.RequestHash {
				t.Fatal("PROJECT replay", err)
			}
			checkpoint, _ := json.Marshal(start)
			if err := json.Unmarshal(checkpoint, &start); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := abstention(vectors["PROJECT"].Abstention.Body, apiFields(in.CodelistProposals, nil), v2); err != nil {
			t.Fatal(err)
		}
		if err := row.readSummaries(body, reply); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"basisHash", "readingHash", "revision", "model", "catalog", "next"} {
			bad := previewObject(body)
			bad[key] = "sha256:" + strings.Repeat("a", 64)
			if key == "revision" {
				bad[key] = 2
			}
			if key == "catalog" {
				delete(bad, key)
				bad["verifiedCatalog"].(csvObject)["version"] = "other"
			}
			if key == "next" {
				bad[key] = csvObject{"contract": "ouf.next-step.v1", "action": "DONE", "original": "PRIVATE"}
			}
			changed, _ := json.Marshal(bad)
			var reread rowReadReply
			if err := json.Unmarshal(changed, &reread); err != nil {
				t.Fatal(err)
			}
			if row.readSummaries(changed, reread) == nil {
				t.Error(key)
			}
		}
	})
	for _, name := range []string{"PROPOSE", "PROPOSE_MIXED"} {
		t.Run(name, func(t *testing.T) {
			q := vectors[name].Request.Body
			var in struct {
				BatchID, AnalysisID, PracticeRef  string
				ExpectedRevision, ExpectedVersion int64
				Basis                             json.RawMessage
			}
			if err := json.Unmarshal(q.Arguments, &in); err != nil {
				t.Fatal(err)
			}
			start := BatchStart{ID: in.BatchID, Profile: p, CSV: &CSVBinding{Pin: pin, ModelID: in.AnalysisID, PracticeVersion: 1, Source: vectors["SOURCE_CHAT"].Response.Body}}
			start.CSV.Pin.PracticeRef = in.PracticeRef
			rev := CSVRevision{CommandKey: q.IdempotencyKey, Basis: in.Basis, OwnerVersion: in.ExpectedVersion, DraftRevision: in.ExpectedRevision + 1}
			body, _ := json.Marshal(rev.proposal(start))
			if h, e := csvArgumentsHash(body); e != nil || h != q.RequestHash {
				t.Error("wrong proposal hash", h, e)
			}
			if name == "PROPOSE" {
				if err := start.CSV.Validate(pin.Tenant, p); err != nil {
					t.Error("reduced pin/source", err)
				}
				if _, err := abstention(vectors[name].Abstention.Body, rev.proposedFields(), v2); err != nil {
					t.Fatal(err)
				}
				rev.State, rev.Revision, rev.OwnerVersion = "VERIFYING", 2, 6
				rev.BasisHash, _ = rowHash(previewObject(rev.Basis))
				summary := vectors["SUMMARY"].Response.Body
				if v2 {
					foreign := previewObject(summary)
					foreign["basisHash"] = "sha256:" + strings.Repeat("a", 64)
					if !rev.foreignDigest(start, start.CSV.Pin.Catalog, wire255(foreign)) || rev.State != "VERIFYING" || len(rev.CodelistSummaries) != 0 {
						t.Fatal("integrity classification changed revision")
					}
					foreign["original"] = "PRIVATE"
					if rev.foreignDigest(start, start.CSV.Pin.Catalog, wire255(foreign)) {
						t.Fatal("foreign schema misclassified as temporary")
					}
				}
				t.Run("synchronous255d", func(t *testing.T) {
					syncRev := rev
					syncRev.State = CSVUncertain
					var r reconcileReply
					if err := json.Unmarshal(summary, &r); err != nil {
						t.Fatal(err)
					}
					if err := syncRev.accept(start, r); err != nil {
						t.Fatal("PROPOSE", err)
					}
					older := previewObject(summary)
					older["version"] = r.Version - 1
					if syncRev.verified(start, wire255(older)) == nil {
						t.Fatal("older summary accepted")
					}
					if err := syncRev.verified(start, summary); err != nil {
						t.Fatal("same version", err)
					}
				})
				for range 2 {
					if err := rev.verified(start, summary); err != nil || rev.ValidateSummaries(start.CSV) != nil {
						t.Fatal("SUMMARY", err)
					}
				}
				for _, key := range []string{"revision", "basisHash", "model", "field", "duplicate", "next"} {
					bad := previewObject(summary)
					rows := bad["codelistSummaries"].([]any)
					switch key {
					case "revision":
						bad[key] = rev.Revision + 1
					case "field":
						rows[0].(map[string]any)["field"] = "unbound"
					case "next":
						bad[key] = csvObject{"contract": "ouf.next-step.v1", "action": "DONE", "original": "PRIVATE"}
					case "duplicate":
						bad["codelistSummaries"] = append(rows, rows[0])
					default:
						bad[key] = "sha256:" + strings.Repeat("a", 64)
					}
					changed, _ := json.Marshal(bad)
					if rev.verified(start, changed) == nil {
						t.Error(key)
					}
				}
				rev.Revision++
				if rev.ValidateSummaries(start.CSV) == nil {
					t.Error("stale revision accepted")
				}
				rev.Revision--
				rev.CodelistSummaries[0].Field = "unbound"
				if rev.ValidateSummaries(start.CSV) == nil {
					t.Error("foreign field accepted")
				}
			}
		})
	}
}
