package analysis

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type rangeStore struct{ liveStore }

func (s *rangeStore) SaveCSVRowRanges(_ context.Context, _ Scope, _ string, d TableDraft) error {
	d.Revision++
	s.draft = d
	return nil
}

type refusedRanges struct{ liveStore }

func (*refusedRanges) SaveCSVRowRanges(context.Context, Scope, string, TableDraft) error {
	return ErrConflict
}

func TestCSVRowClassRelationRanges(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	d, items, snap, i, ctx := interactiveCSV(t)
	i.Scopes = append(i.Scopes, "ouf.semantic.search")
	claims, _ := json.Marshal(csvObject{"v": 1, "exp": time.Now().Add(45 * time.Second).Unix(), "purpose": "mcp-execute"})
	i.Delegation = base64.RawURLEncoding.EncodeToString(claims) + ".fixture"
	d.Start.Authority = BatchAuthorityBinding(i)
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	service := &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}
	coord := Coordinator{Manifest: snap, Service: service}
	epoch, err := coord.Epoch(ctx, i, d.Start.Profile.UnitRef)
	if err != nil {
		t.Fatal(err)
	}
	d.Start.Epoch = epoch
	t.Run("Plessi", func(t *testing.T) {
		const school = "urn:fixture:PuntoDiErogazioneDelServizio"
		const clv = "https://w3id.org/italia/onto/CLV/"
		const address, identifier = clv + "Address", clv + "Identifier"
		columns := []string{"denominazione", "ordine", "codice_plesso", "comune", "indirizzo", "cap"}
		class := func(ref, label string, names ...string) TableClassCandidate {
			definition, err := json.Marshal(csvObject{"text": label})
			if err != nil {
				t.Fatal(err)
			}
			c := TableClassCandidate{ClassRef: ref, Definition: definition}
			for _, name := range names {
				raw, err := json.Marshal(csvObject{"code": "COLUMN_CLASS_LABEL", "ordinal": slices.Index(columns, name)})
				if err != nil {
					t.Fatal(err)
				}
				c.Evidence = append(c.Evidence, raw)
			}
			return c
		}
		classes := []TableClassCandidate{
			class(address, "Indirizzo", "comune", "indirizzo", "cap"),
			class(identifier, "Identificativo", "codice_plesso", "cap"),
			class(school, "Plesso", "denominazione", "ordine", "codice_plesso"),
		}
		bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			ref := previewObject(r.Arguments)["range"].(string)
			domain := school
			if ref == school {
				domain = "urn:fixture:unrelated"
			}
			term := testCSVTermDetail(*items[0].Disposition.Publication, "RELATIONSHIP", map[string]string{address: "Indirizzo", identifier: "Identificativo", school: "Altra relazione"}[ref])
			term.Definition.DomainRefs = []string{domain}
			term.Definition.RangeRefs = []string{ref}
			return liveResponse([]csvCatalogTerm{term}), nil
		}
		sum, err := snap.Checksum()
		if err != nil {
			t.Fatal(err)
		}
		for _, hint := range []string{"", "plesso scolastico"} {
			draft := d
			draft.Phase = "CLASS_CHOICE"
			draft.RowClass = TableRowClass{Candidates: classes, Hint: hint, RecommendedRef: school}
			coord.Store = new(rangeStore)
			got, err := coord.CheckCSVRowRanges(ctx, i, sum, draft)
			row := got.RowClass
			if err != nil || len(row.Candidates) != 1 || row.Candidates[0].ClassRef != school || row.RecommendedRef != school {
				t.Errorf("hint %q: %d candidates, recommended %q, err %v", hint, len(row.Candidates), row.RecommendedRef, err)
			}
		}
	})
	// The store refuses a draft whose mandate is over. The reader must see why
	// the analysis is closed, not a conflict that sends the agent back forever.
	for name, state := range map[string]string{"Revoked": "REVOKED", "Expired": "EXPIRED"} {
		t.Run(name, func(t *testing.T) {
			bridge.execute = func(orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				return liveResponse([]csvCatalogTerm{}), nil
			}
			draft := d
			draft.Phase = "CLASS_CHOICE"
			draft.RowClass = TableRowClass{Candidates: []TableClassCandidate{{ClassRef: "urn:fixture:A"}}}
			draft.Start.Seeded = true
			draft.Start.Mandate.State, draft.Start.Mandate.Reason = state, "MANDATE_"+state
			coord.Store = new(refusedRanges)
			sum, err := snap.Checksum()
			if err != nil {
				t.Fatal(err)
			}
			got, err := coord.CheckCSVRowRanges(ctx, i, sum, draft)
			if err != nil || got.RowClass.RangesChecked || got.Revision != draft.Revision {
				t.Fatal(got.RowClass, err)
			}
		})
	}
	const a, b, c = "urn:fixture:A", "urn:fixture:B", "urn:fixture:C"
	candidate := func(ref string, count int) csvObject {
		evidence := []csvObject{}
		for n := range count {
			evidence = append(evidence, csvObject{"ordinal": n, "code": "COLUMN"})
		}
		return csvObject{"classRef": ref, "definition": csvObject{"text": "Descrizione"}, "published": nil, "evidence": evidence, "gaps": []any{}}
	}
	for _, tc := range []struct {
		name     string
		includeC bool
	}{{"NamedRange", true}, {"SearchAgain", false}, {"SecondRead", true}, {"WithoutScope", true}, {"ProbeError", true}} {
		t.Run(tc.name, func(t *testing.T) {
			candidates := []csvObject{candidate(a, 4), candidate(b, 0)}
			if tc.includeC {
				candidates = append(candidates, candidate(c, 2))
			}
			calls := map[string]int{}
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(r.Arguments)
				ref, _ := args["range"].(string)
				if r.CapabilityID != "ouf.semantic.search" || args["q"] != csvCatalogQuery(ref) || args["limit"] != json.Number(strconv.Itoa(csvCatalogPage)) {
					t.Fatal(args)
				}
				calls[ref]++
				if tc.name == "ProbeError" && ref == b {
					return liveResponse("invalid page"), nil
				}
				if tc.name == "SecondRead" && ref == b {
					return liveResponse([]csvCatalogTerm{}), nil
				}
				term := testCSVTermDetail(*items[0].Disposition.Publication, "RELATIONSHIP", "Relazione")
				term.Definition.RangeRefs = []string{a, b, c}
				term.Definition.DomainRefs = []string{a}
				if tc.name == "SearchAgain" {
					term.Definition.DomainRefs = []string{"urn:fixture:unrelated"}
				}
				return liveResponse([]csvCatalogTerm{term}), nil
			}
			reply := csvObject{"catalogHash": d.CatalogHash, "recommendedRef": a, "candidates": candidates}
			w := BatchWorker{Manifest: snap, Service: service, Mandates: csvDispatch{t: t, reply: reply, BatchMandateGateway: &tableWorkerFixtureGateway{view: d.Start.Mandate.BoundView()}}}
			job := TableWork{Start: d.Start, Scope: IdentityScope(i), CatalogHash: d.CatalogHash, Lease: time.Now().Add(BatchLease), Revision: 1, Columns: []TableWorkItem{{Ordinal: -1, State: TableWorkState{Stage: TableRowClasses, Intent: "C"}}}}
			res, err := w.tableWork(ctx, new(tableWorkerFixtureStore), job, BatchLimits{})
			if err != nil || len(res) != 1 || res[0].BlockCode != "" || res[0].RowClass == nil {
				t.Fatalf("%+v %v", res, err)
			}
			if len(calls) != 0 || len(res[0].RowClass.Candidates) != len(candidates) {
				t.Fatal(res, calls)
			}
			store := new(rangeStore)
			coord.Store = store
			draft := d
			draft.Phase, draft.RowClass = "CLASS_CHOICE", *res[0].RowClass
			reader := i
			if tc.name == "WithoutScope" {
				reader.Scopes = slices.DeleteFunc(slices.Clone(i.Scopes), func(s string) bool { return s == "ouf.semantic.search" })
			}
			sum, err := snap.Checksum()
			if err != nil {
				t.Fatal(err)
			}
			got, err := coord.CheckCSVRowRanges(ctx, reader, sum, draft)
			if tc.name == "ProbeError" {
				if err == nil || got.Phase != "CLASS_CHOICE" || got.RowClass.RangesChecked || store.draft.Phase != "" || got.RowClass.Candidates[0].ClassRef != a {
					t.Fatal(got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			row := got.RowClass
			if tc.name == "WithoutScope" {
				if len(calls) != 0 || len(row.Candidates) != 3 || row.RecommendedRef != a || row.RangesChecked || store.draft.Phase != "" {
					t.Fatal(row, calls)
				}
				return
			}
			if !store.draft.RowClass.RangesChecked || row.RecommendedRef != a || calls[b] != 1 || calls[a] != 1 || len(calls) != 2 {
				t.Fatal(row, calls)
			}
			if tc.name == "SecondRead" {
				if len(row.Candidates) != 3 || row.Candidates[1].ClassRef != b {
					t.Fatal(row)
				}
			} else if tc.includeC {
				if len(row.Candidates) != 2 || row.Candidates[0].ClassRef != a || row.Candidates[1].ClassRef != c {
					t.Fatal(row)
				}
			} else if len(row.Candidates) != 2 || !got.CSVClassSearch() || row.Repeated("C") {
				t.Fatal(row)
			}
			if tc.name == "SecondRead" {
				clear(calls)
				again, err := coord.CheckCSVRowRanges(ctx, reader, sum, store.draft)
				if err != nil || len(calls) != 0 || again.Revision != got.Revision {
					t.Fatal(again, calls, err)
				}
			}
		})
	}
}
