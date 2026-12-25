package analysis

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/google/uuid"
)

const localSetting = "OUF_ANALYSIS_CSV_LOCAL_KEY_ENABLED"
const csv130Dir = "../../contracts/ouf.row-model.v2/"

var vectors = map[string]string{"V1": "128-01-local.json", "V2": "128-02-composite.json", "V3": "128-03-property.json"}

func csv130File(t *testing.T, name string) []byte {
	t.Helper()
	raw, e := os.ReadFile(csv130Dir + name)
	if e != nil {
		t.Fatal(e)
	}
	return raw
}
func TestCSV130Bytes(t *testing.T) {
	raw := csv130File(t, "csv-130/impronte.json")
	var sums map[string]string
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != "7aabb1cc7a05feab2e8b6ca2ac4688175248d6141369d44295d6697893cb5c02" || json.Unmarshal(raw, &sums) != nil || len(sums) != 6 {
		t.Fatal("manifest")
	}
	for name, want := range sums {
		if !strings.HasSuffix(name, ".schema.json") {
			name = "csv-130/" + name
		}
		if fmt.Sprintf("sha256:%x", sha256.Sum256(csv130File(t, name))) != want {
			t.Error(name)
		}
	}
}
func vectorDraft(t *testing.T, v csvObject) (TableDraft, []TableReviewItem, CSVReading) {
	t.Helper()
	d, _, _ := csvFixture(t)
	model := v["revision1"].(csvObject)["model"].(csvObject)
	raw, _ := json.Marshal(model)
	var m RowModel
	if json.Unmarshal(raw, &m) != nil {
		t.Fatal("model")
	}
	b := d.Start.CSV
	b.ModelID = m.AnalysisID
	b.Pin.Tenant, b.Pin.SourceID, b.Pin.Unit, b.Pin.ProfileHash, b.Pin.Catalog = m.Tenant, m.Source.SourceID, m.Source.UnitProfileRef, m.Result.Binding.ProfileHash, m.Catalog
	b.Pin.AccessPolicyRef = testPolicy
	b.Source, _ = json.Marshal(model["source"])
	b.Pin.FileHash = b.snapshot().Observed.FileHash
	d.CatalogHash = b.catalog()
	d.RowClass.ClassRef = m.Plan.Roots["record"]
	var items []TableReviewItem
	for n, l := range m.Plan.Leaves {
		disp := TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE"}
		if iri, ok := l.Target["propertyIri"].(string); ok {
			disp = TableDisposition{Kind: "PUBLISHED", Publication: &PublishedMatch{SemanticID: iri, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: m.Catalog.PublicationSetID}}
		}
		items = append(items, TableReviewItem{Ordinal: n, Name: l.Field, Disposition: disp, Search: TableWorkState{PublishedSearch: true}})
		fixtureMeaning(&items[n])
	}
	var reading CSVReading
	command, _ := json.Marshal(v["csvPlan"])
	if json.Unmarshal(command, &reading) != nil {
		t.Fatal("plan")
	}
	return d, items, reading
}
func TestCSV130Vectors(t *testing.T) {
	for id, file := range vectors {
		for _, enabled := range []bool{false, true} {
			t.Run(id+"/"+strconv.FormatBool(enabled), func(t *testing.T) {
				t.Setenv(localSetting, strconv.FormatBool(enabled))
				v := previewObject(csv130File(t, "csv-130/"+file))
				d, items, r := vectorDraft(t, v)
				rev, err := BuildCSV(d, items, r, nil)
				want := enabled || id == "V3"
				if (err == nil) != want {
					t.Errorf("proposal %v", err)
				}
				access, _ := json.Marshal(v["accessRevision"])
				for n, key := range []string{"revision1", "revision2"} {
					step := v[key].(csvObject)
					hashes := step["hashes"].(csvObject)
					if got, _ := rowHash(step["reviewInput"]); got != hashes["configurationHash"] {
						t.Error("configuration", key)
					}
					for _, model := range []any{step["model"], step["reviewInput"].(csvObject)["model"]} {
						raw, _ := json.Marshal(model)
						m, e := parseBoundedRowModel(raw, d.Start.CSV.Pin.Catalog, rowV2, 2<<20)
						if (e == nil) != want {
							t.Errorf("%s model %v", key, e)
						}
						if e == nil && (m.Result.Binding.BasisHash != hashes["basisHash"] || m.Result.Binding.PlanHash != hashes["planHash"] || m.Result.Binding.ProfileHash != hashes["profileHash"] || m.RulesHash != hashes["rulesHash"]) {
							t.Error("bindings", key)
						}
					}
					if !want || err != nil {
						continue
					}
					if n == 1 {
						rev.State, rev.Delivery, rev.OwnerVersion, rev.Receipt = "IN_REVIEW", CSVReceived, 4, uuid.NewString()
						if e := rev.matchAccess(d.Start.CSV.Pin, access, 2, 5, hashes["basisHash"].(string)); e != nil {
							t.Fatal(e)
						}
					}
					if rev.BasisHash != hashes["basisHash"] {
						t.Fatalf("%s basis %s want %s", key, rev.BasisHash, hashes["basisHash"])
					}
					if enabled {
						for _, delivery := range step["handoffs"].([]any) {
							if fmt.Sprint(delivery.(csvObject)["lot"].(csvObject)["revision"]) != strconv.Itoa(n+1) {
								t.Error(key, "lot revision")
							}
						}
						schema, e := contracts.LocalMappingSchema()
						if e != nil {
							t.Fatal(e)
						}
						var mapping csvObject
						wire, _ := json.Marshal(step["mapping"])
						if e = json.Unmarshal(wire, &mapping); e != nil {
							t.Fatal(e)
						}
						if e = schema.Validate(mapping); e != nil {
							t.Fatal(e)
						}
						bundle := previewObject(wire)
						delete(bundle, "bundleHash")
						if got, e := rowHash(bundle); e != nil || got != hashes["bundleHash"] {
							t.Fatal(key, "bundle", e, got)
						}
					}
				}
			})
		}
	}
}

// The shared vectors use only member edits, array element replacement and
// append. Reject unexpected operations rather than silently skipping a patch.
type vectorEdit struct {
	Op, Path string
	Value    any
}

func editCSV130(t *testing.T, root any, path []string, e vectorEdit) any {
	t.Helper()
	k := path[0]
	switch x := root.(type) {
	case csvObject:
		old, ok := x[k]
		if !ok && (len(path) > 1 || e.Op != "add") {
			t.Fatal(e.Path)
		}
		switch {
		case len(path) > 1:
			x[k] = editCSV130(t, old, path[1:], e)
		case e.Op == "remove":
			delete(x, k)
		case e.Op == "add" || e.Op == "replace":
			x[k] = e.Value
		default:
			t.Fatal(e)
		}
		return x
	case []any:
		if k == "-" && len(path) == 1 && e.Op == "add" {
			return append(x, e.Value)
		}
		i, err := strconv.Atoi(k)
		if err != nil || i < 0 || i >= len(x) {
			t.Fatal(e.Path)
		}
		if len(path) > 1 {
			x[i] = editCSV130(t, x[i], path[1:], e)
		} else if e.Op == "replace" {
			x[i] = e.Value
		} else {
			t.Fatal(e)
		}
		return x
	}
	t.Fatal(e.Path)
	return nil
}

func TestCSV130Mutations(t *testing.T) {
	csvFixture(t)
	t.Setenv(localSetting, "true")
	var cases []struct {
		ID, Vector, Stage, ExpectedCode string
		Patch                           []vectorEdit
	}
	if json.Unmarshal(csv130File(t, "csv-130/mutazioni.json"), &cases) != nil {
		t.Fatal("mutations")
	}
	row, err := contracts.LocalRowSchema()
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := contracts.LocalMappingSchema()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, tc := range cases {
		switch tc.Stage {
		case "mcp", "row-schema", "bundle-schema", "plan", "binding", "proposal":
		case "access":
			switch tc.ID {
			case "technical", "duplicate", "negative", "absent", "unordered", "boolean", "excluded", "private-input", "relationship", "second-technical", "missing-selection":
			default:
				continue // THS command, authorization and personal declarations
			}
		case "transition":
			if tc.ID == "old-card" {
				continue
			}
		default:
			continue
		}
		counts[tc.Stage]++
		t.Run(tc.ID, func(t *testing.T) {
			var v csvObject
			if json.Unmarshal(csv130File(t, "csv-130/"+vectors[tc.Vector]), &v) != nil {
				t.Fatal("vector")
			}
			for _, edit := range tc.Patch {
				editCSV130(t, v, strings.Split(strings.TrimPrefix(edit.Path, "/"), "/"), edit)
			}
			step := v["revision1"].(csvObject)
			model := step["model"].(csvObject)
			got := ""
			switch tc.Stage {
			case "row-schema":
				if row.Validate(model) != nil {
					got = "CSV_LOCAL_KEY_INVALID"
				}
			case "bundle-schema":
				if bundle.Validate(step["mapping"]) != nil {
					got = "CSV_LOCAL_KEY_INVALID"
				}
			case "proposal":
				if err := validateProposalAccess(model["plan"].(csvObject)); err != nil {
					got = err.Error()
				}
			case "plan":
				if e := validateLocalPlan(model); e != nil {
					got = e.Error()
				}
			case "mcp":
				d, items, reading := vectorDraft(t, v)
				e := ValidateCSVPlanInput(v["csvPlan"])
				if e == nil {
					_, e = BuildCSV(d, items, reading, nil)
				}
				if e != nil {
					got = SafeError(e)
				}
			case "binding":
				d, _, _ := vectorDraft(t, v)
				raw, _ := json.Marshal(model)
				if _, e := parseBoundedRowModel(raw, d.Start.CSV.Pin.Catalog, rowV2, 2<<20); e != nil && e.Error() == "STALE_BINDING" {
					got = "ROW_EXECUTION_PINS"
				}
			case "transition", "access":
				delete(model, "result")
				raw, _ := json.Marshal(model)
				origin := CSVRevision{Basis: raw, BasisHash: step["hashes"].(csvObject)["basisHash"].(string), Revision: 1, OwnerVersion: 4, State: "IN_REVIEW", Delivery: CSVReceived}
				if tc.Stage == "access" {
					ords := v["accessCommand"].(csvObject)["openOrdinals"]
					data, _ := json.Marshal(ords)
					var open []int
					// Isolate selection constraints from the separately tested binding.
					if json.Unmarshal(data, &open) != nil || applyAccessSelection(raw, model, open) != nil {
						got = "CSV_ACCESS_SELECTION_INVALID"
					}
				} else {
					next := v["revision2"].(csvObject)["model"].(csvObject)
					delete(next, "result")
					hash, _ := rowHash(next)
					selection, _ := json.Marshal(v["accessRevision"])
					if origin.matchAccess(CSVPin{AccessPolicyRef: testPolicy}, selection, 2, 5, hash) != nil {
						got = "ROW_STALE_VERSION"
					}
				}
			}
			if got != tc.ExpectedCode {
				t.Fatalf("got %q want %q", got, tc.ExpectedCode)
			}
		})
	}
	if counts["proposal"] != 13 || counts["mcp"] != 5 || counts["plan"] != 20 || counts["row-schema"] != 28 || counts["bundle-schema"] != 25 || counts["access"] != 11 || counts["transition"] != 3 || counts["binding"] != 1 {
		t.Error(counts)
	}
}

func TestCSV130CompoundOffer(t *testing.T) {
	d, items, r := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V2"])))
	r.Fields = nil
	t.Setenv(localSetting, "false")
	single := r
	single.Key = []string{"zona"}
	if _, err := BuildCSV(d, items, single, nil); SafeError(err) != CSVKeyPropertyRequired {
		t.Error("unresolved component before distinct count", err)
	}
	stale := append([]TableReviewItem(nil), items...)
	stale[2].Ordinal = 9
	if _, err := BuildCSV(d, stale, r, nil); err != ErrProfile {
		t.Error("unbound column", err)
	}
	resolved := append([]TableReviewItem(nil), items...)
	for i := range 2 {
		pub := *items[2].Disposition.Publication
		pub.SemanticID = "urn:fixture:prisma:" + items[i].Name
		resolved[i].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: &pub}
		fixtureMeaning(&resolved[i])
	}
	if _, err := BuildCSV(d, resolved, r, nil); err != ErrCSVRowKey {
		t.Error("resolved components lost minimality check", err)
	}
	_, off := BuildCSV(d, items, r, nil)
	if key, ok := off.(*CSVKeyPropertyError); !ok {
		t.Error("disabled", off)
	} else {
		key.alternatives(d, items, r, nil)
		if key.Column != "zona" || key.Ordinal != 0 || key.LocalPlan != nil || key.Intent == "" {
			t.Error("disabled correction", key)
		}
	}
	t.Setenv(localSetting, "true")
	_, err := BuildCSV(d, items, r, nil)
	key, ok := err.(*CSVKeyPropertyError)
	if !ok {
		t.Fatal(err)
	}
	key.alternatives(d, items, r, nil)
	if key.LocalPlan == nil || len(key.LocalPlan.Fields) != 2 {
		t.Fatal("missing compound choice")
	}
	items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Uso interno"}
	r.Groups = []CSVGroup{{ID: "all", Action: "INCLUDE", Key: r.Key, Scope: "LOT", ClassIRI: d.RowClass.ClassRef, Reason: r.Reason, When: []CSVCondition{}}}
	r.Key = nil
	key.alternatives(d, items, r, nil)
	if key.LocalPlan == nil || len(key.LocalPlan.Fields) != 2 {
		t.Fatal("missing excluded part of group key", key.Error())
	}
	items[1].Search.PublishedSearch = false
	key.LocalPlan = nil
	key.alternatives(d, items, r, nil)
	if key.LocalPlan != nil {
		t.Fatal("search not completed")
	}
}

func TestCSV130Choice(t *testing.T) {
	t.Setenv(localSetting, "true")
	d, items, reading := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
	items[0].Search = TableWorkState{}
	if _, err := BuildCSV(d, items, reading, nil); err != ErrLocalKeyInvalid {
		t.Fatal("unsearched", err)
	}
	plain := reading
	plain.Fields = map[string]CSVField{}
	cmd := CSVCommand{Reading: plain}
	draftOffer := func() *CSVReading {
		draft := d
		draft.Terms = &CSVTerms{Stage: "CHANGE", Reason: "NO_FIT_CANDIDATE", Command: cmd}
		return draft.CSVCorrection(items, nil).Terms.PlanOption
	}
	offer := func() *CSVReading {
		t.Helper()
		_, err := BuildCSV(d, items, plain, nil)
		key, ok := err.(*CSVKeyPropertyError)
		if !ok || key.Column != "id_sede" || key.Ordinal != 0 {
			t.Fatal("4117", err)
		}
		key.alternatives(d, items, plain, nil)
		return key.LocalPlan
	}
	if offer() != nil || draftOffer() != nil {
		t.Fatal("premature suggestion")
	}
	work := TableWork{Start: d.Start, Columns: []TableWorkItem{{Ordinal: 0}}}
	work.Columns[0].State = TableWorkState{Stage: BatchPublished, Intent: "codice", Attempts: 3, Reformulations: 1, Started: time.Now()}
	if tablePublishedResults(work, nil, time.Now())[0].State.PublishedSearch {
		t.Fatal("skipped search")
	}
	items[0].Search = tablePublishedResults(work, map[int][]PublishedMatch{0: {}}, time.Now())[0].State
	if got := items[0].Search; got.Stage != BatchRequest || got.Intent != "codice" || got.Attempts != 3 || got.Reformulations != 1 || !got.Started.Equal(work.Columns[0].State.Started) {
		t.Fatal("empty search lost reformulation or budget")
	}
	proposed := offer()
	if plan := draftOffer(); plan == nil || Digest(plan) != Digest(proposed) {
		t.Fatal("draft and decide must offer the same local key")
	}
	t.Setenv(localSetting, "false")
	if draftOffer() != nil {
		t.Fatal("local key disabled")
	}
	t.Setenv(localSetting, "true")
	if proposed == nil || len(plain.Fields) != 0 || cmd.intentHash(d.Start.CSV.Pin, false) == (CSVCommand{Reading: *proposed}).intentHash(d.Start.CSV.Pin, false) {
		t.Fatal("missing explicit choice")
	}
	d.Start.CSV.Pin.AccessPolicyRef = ""
	if offer() != nil {
		t.Fatal("offered without policy")
	}
	if _, err := BuildCSV(d, items, reading, nil); err != ErrLocalKeyInvalid {
		t.Fatal("no policy", err)
	}
	d.Start.CSV.Pin.AccessPolicyRef = testPolicy
	for _, kind := range []string{"EXCLUDE", "PROPOSE", "CODELIST", "GROUP", "NATIVE_KEY", "CANDIDATE", "PUBLISHED", "OPEN"} {
		disp := TableDisposition{Kind: kind}
		if kind == "PUBLISHED" {
			disp.Publication = items[1].Disposition.Publication
		}
		disp.Preferred = &TableCandidate{TermRef: "urn:ignored"}
		disp.Alternatives = []TableCandidate{{TermRef: "urn:ignored"}}
		items[0].Disposition = disp
		rev, e := BuildCSV(d, items, reading, nil)
		allowed := kind == "CANDIDATE" || kind == "PUBLISHED" || kind == "OPEN"
		if (e == nil) != allowed || strings.Contains(string(rev.Basis), "ignored") || strings.Contains(string(rev.Basis), "assessment-0") {
			t.Errorf("%s %v", kind, e)
		}
	}
}

func TestCSV130MixedAndCorrection(t *testing.T) {
	t.Setenv(localSetting, "true")
	d, items, r := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V2"])))
	pub := *items[2].Disposition.Publication
	pub.SemanticID = "urn:fixture:prisma:zona"
	items[0].Disposition = TableDisposition{Kind: "PUBLISHED", Publication: &pub}
	fixtureMeaning(&items[0])
	field := r.Fields["zona"]
	delete(r.Fields, "zona")
	first, e := BuildCSV(d, items, r, nil)
	if e != nil {
		t.Fatal(e)
	}
	first.State, first.Feedback = "CHANGES_REQUESTED", []CSVFeedback{{Section: "FIELD", Target: "titolo", Comment: "Controlla."}}
	r.Answer = "Uso i due codici locali."
	r.Fields["zona"] = field
	next, e := BuildCSV(d, items, r, &first)
	if e != nil || len(next.Recheck) != 3 {
		t.Fatal(e, next.Recheck)
	}
	change := previewObject(next.Basis)["plan"].(csvObject)["change"].(csvObject)
	if len(change["newCollisions"].([]any)) != 0 {
		t.Fatal("technical collision")
	}
	if _, _, e = next.accessBasis(3, []int{0}); e == nil {
		t.Fatal("technical opening")
	}
	if _, _, e = next.accessBasis(3, []int{2}); e != nil {
		t.Fatal(e)
	}
}

func TestCSV130Refusals(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Setenv(localSetting, strconv.FormatBool(on))
		csvFixture(t)
		for _, reason := range []error{ErrLocalKeyInvalid, ErrLocalKeyUsage, ErrRecordPropertyRequired} {
			for _, unknown := range []bool{false, true} {
				d := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Propose, PriorUnknown: unknown, Result: orchestration.Result{Observation: orchestration.OwnerObservation{Status: 422, Code: reason.Error()}}})
				if (d.Action() == orchestration.Correct) != (on && !unknown) || d.Uncertain() != (!on || unknown) || on && d.Diagnosis() != reason {
					t.Error(on, reason, unknown, d)
				}
			}
			if CSVRejection(orchestration.RowRead, 422, reason.Error()) != nil || CSVRejection(orchestration.RowPropose, 409, reason.Error()) != nil {
				t.Fatal("wrong boundary")
			}
		}
	}
}
