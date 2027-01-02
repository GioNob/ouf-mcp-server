package analysis

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/contracts"
	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"os"
	"strings"
	"testing"
	"time"
)

func example934(t *testing.T, name string) []byte {
	t.Helper()
	v, e := os.ReadFile("../testdata/chatbot/" + name + ".json")
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func TestChatbotExamples(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(manifest.CodelistV3Setting, "true")
	t.Setenv(readerSetting, "true")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	raw, e := os.ReadFile("../testdata/chatbot/SHA256SUMS")
	if e != nil {
		t.Fatal(e)
	}
	names := strings.Fields(string(raw))
	if len(names) != 132 {
		t.Fatal(len(names))
	}
	for i := 1; i < len(names); i += 2 {
		name := strings.TrimSuffix(names[i], ".json")
		t.Run(name, func(t *testing.T) {
			body := example934(t, name)
			if fmt.Sprintf("%x", sha256.Sum256(body)) != names[i-1] {
				t.Fatal("digest")
			}
			obj := previewObject(body)
			switch name {
			case "csv-destinations":
				lists, e := readCSVLists(body)
				if e != nil || len(lists) != 1 {
					t.Fatal(e)
				}
			case "csv-source", "xlsx-confirmed-source", "csv-proposal-typed":
				schema, e := contracts.ChatSourceSchema()
				if name == "xlsx-confirmed-source" {
					testExcel934(t, body)
				}
				if name == "csv-proposal-typed" {
					schema, e = contracts.ChatBasisSchema()
					obj = obj["basis"].(csvObject)
				}
				if e != nil {
					t.Fatal(e)
				}
				var v any
				data, _ := json.Marshal(obj)
				json.Unmarshal(data, &v)
				if e = schema.Validate(v); e != nil {
					t.Fatal(e)
				}
			case "picker":
				if Digest(fileprivacy.Handoff(obj, "https://ouf.example/trusted-human/managed-files/")) != Digest(obj) {
					t.Fatal("handoff")
				}
			default:
				if strings.HasPrefix(name, "csv-") && obj["format"] == nil && obj["view"] == nil && obj["units"] == nil || name == "create" || name == "review-prepare" || name == "service-wait" {
					exerciseOwner(t, name, body)
					return
				}
				waiting := name == "csv-header-pending"
				expected := previewObject(body)
				if waiting {
					// The rail composes the message and the next step for the person.
					delete(expected, "next")
					delete(expected, "userMessage")
				}
				want := Digest(expected)
				var inject func(any)
				inject = func(v any) {
					switch val := v.(type) {
					case csvObject:
						for _, x := range val {
							inject(x)
						}
						val["unlisted"] = "SENTINEL"
					case []any:
						for _, x := range val {
							inject(x)
						}
					}
				}
				inject(obj)
				got := fileprivacy.Profile(obj)
				if waiting {
					got = fileprivacy.ProfileRead(obj, csvObject{"assetId": obj["assetId"], "profileId": obj["profileId"]},
						"https://ouf.example/trusted-human/managed-files/")
				}
				if Digest(got) != want {
					t.Error("profile lost fields or exposed unknown fields")
				}
			}
		})
	}
}
func TestChatbotBinding(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(readerSetting, "true")
	for _, suffix := range []string{"", "-typed"} {
		t.Run("pin"+suffix, func(t *testing.T) {
			t.Setenv(manifest.CodelistV3Setting, fmt.Sprint(suffix != ""))
			var b CSVBinding
			b.PracticeVersion = 1
			if e := json.Unmarshal(example934(t, "csv-pin"+suffix), &b.Pin); e != nil {
				t.Fatal(e)
			}
			pin := b.Pin
			u := pin.Unit
			p := Profile{AssetID: pin.AssetID, ProfileID: u.ProfileID, Version: u.Version, UnitRef: u.UnitRef, SchemaHash: u.SchemaHash, ColumnCount: 3}
			b.Source = example934(t, "csv-source"+suffix)
			if suffix != "" {
				var env struct{ Source, ReaderProofs json.RawMessage }
				json.Unmarshal(b.Source, &env)
				b.Source, b.ReaderProofs, b.ReaderRevision = env.Source, env.ReaderProofs, new(int64)
			}
			args := previewObject(example934(t, "csv-proposal-typed"))
			b.ModelID = args["analysisId"].(string)
			if e := b.Validate(pin.Tenant, p); e != nil {
				t.Error(e)
			}
			start := BatchStart{ID: args["batchId"].(string), CSV: &b, Profile: p}
			basis, _ := json.Marshal(args["basis"])
			h, _ := rowHash(args["basis"])
			for _, state := range []string{"wait", "verified", "blocked"} {
				rev := CSVRevision{Revision: 1, Basis: basis, BasisHash: h, State: "VERIFYING", OwnerVersion: 2, Delivery: CSVReceived}
				if e := rev.verified(start, example934(t, "csv-row-"+state)); e != nil {
					t.Error(state, e)
				}
			}
			// The person approves and ouf publishes while the chat is closed.
			model := previewObject(example934(t, "csv-row-verified"))
			page := previewObject(example934(t, "csv-visible-reviewed"))
			for _, k := range []string{"sourceId", "onboardingVersionId", "practiceRef", "profileHash", "basisHash", "receiptRef", "revision"} {
				page[k] = model[k]
			}
			page["version"], page["lockVersion"] = model["version"], model["version"]
			rev := CSVRevision{Revision: 1, Basis: basis, BasisHash: h, State: "VERIFYING", OwnerVersion: 2, Delivery: CSVReceived}
			if e := rev.review(pin, wire255(page)); e != errCSVAttestation || !rev.Continuation.Terminal {
				t.Fatal("published practice not read", e)
			}
			if e := rev.verifiedBehind(nil, start, pin.Catalog, wire255(model)); e != nil || rev.State != "PASS" {
				t.Fatal("attestation behind the publication", e, rev.State)
			}
			if e := rev.reviewProgress(pin, wire255(page), true); e != nil || rev.State != "VISIBLE" || !rev.Continuation.Terminal {
				t.Error("publication not reached", e, rev.State)
			}
		})
	}
}

// Convert the older synthetic owner fixtures at the producer boundary.
// Only the fake owner retains the observations used to decide a reader.
func publicFixture(pin, src csvObject, proofs ...csvObject) {
	delete(src, "observed")
	for _, k := range []string{"fileHash", "sharedLists", "points"} {
		delete(pin, k)
	}
	proj := src["projection"].(csvObject)
	header := previewObject(wire255(proj))["header"].([]any)
	cols := csvObject{}
	var keys []KeyDecision
	for i, v := range header {
		cols[v.(string)] = csvObject{"type": "string"}
		keys = append(keys, KeyDecision{i, "COMPLETE_UNIQUE"})
	}
	proj["columns"] = cols
	pn := previewObject(wire255(proj))
	unit := pin["unitProfileRef"].(csvObject)
	unit["schemaHash"], _ = rowHash([]any{"TABLE", pn["delimiter"], pn["header"]})
	src["unitProfileRef"] = unit
	if name, _ := pin["sourceId"].(string); !csvSourceID(name) {
		pin["sourceId"] = "csv-" + pin["practiceRef"].(string)
	}
	src["sourceId"] = pin["sourceId"]
	src["schemaHash"], _ = rowHash(csvObject{"schemaVersion": src["schemaVersion"], "projection": pn})
	pin["profileHash"], _ = rowHash(previewObject(wire255(src)))
	pin["verification"], pin["columnCount"], pin["keyDecisions"] = "PROFILE_VERIFIED", len(header), keys
	pin["accessPolicyRef"] = csvAccessPolicy
	if generation, _ := pin["generation"].(string); !generationIRI.MatchString(generation) {
		pin["generation"] = "urn:fixture:catalog"
	}
	for _, proof := range proofs {
		var p readerProofs
		json.Unmarshal(wire255(proof), &p)
		var decisions []csvObject
		for i, c := range p.Columns {
			id := c.reader()
			d := csvObject{"ordinal": i, "reader": id}
			if rd, ok := findReader(csvReaders[p.Contract], id); ok {
				d["partial"] = c.Partial
				if rd.counts(c).AmbiguousCount > 0 {
					d["requiresConfirmation"] = true
				}
				if c.Integer.OutsideIntCount > 0 && id == integerReader {
					d["requiresBigInteger"] = true
				}
			}
			decisions = append(decisions, d)
		}
		clear(proof)
		proof["columns"], proof["columnCount"], proof["contract"], proof["profileHash"] = decisions, len(header), p.Contract, pin["profileHash"]
		h, _ := rowHash(previewObject(wire255(proof)))
		pin["typedColumns"] = csvObject{"contract": p.Contract, "proofHash": h}
	}
}

func exerciseOwner(t *testing.T, name string, raw []byte) {
	t.Helper()
	get := func(key string) csvObject { return previewObject(example934(t, key)) }
	var b CSVBinding
	json.Unmarshal(example934(t, "csv-pin-typed"), &b.Pin)
	b.Source = example934(t, "csv-source")
	b.MeaningReview = true
	b.ReaderRevision = new(int64)
	args := get("csv-proposal-typed")
	b.ModelID = args["analysisId"].(string)
	start := BatchStart{ID: args["batchId"].(string), CSV: &b}
	h, _ := rowHash(args["basis"])
	request, _ := rowHash([]any{"PROPOSE", args})
	rev := CSVRevision{State: "PASS", Delivery: CSVReceived, OwnerVersion: 3, Revision: 1, Basis: wire255(args["basis"]), BasisHash: h, Receipt: get("csv-row-verified")["verifiedReceiptRef"].(string), RequestHash: request}
	obj := previewObject(raw)
	switch name {
	case "csv-open", "csv-read", "csv-source-typed", "csv-pin", "csv-pin-typed", "csv-pin-keys":
		testOpening934(t, name, raw)
	case "csv-row-verified", "csv-row-wait", "csv-row-blocked":
		rev.State, rev.OwnerVersion, rev.Receipt = "VERIFYING", 2, ""
		initial := rev
		if err := rev.verified(start, raw); err != nil {
			t.Fatal(err)
		}
		if name == "csv-row-blocked" && (len(rev.FailedRules) != 1 || rev.FailedRules[0].Ordinals[0] != 1) || name == "csv-row-verified" && (rev.RowOutcome == nil || rev.RowOutcome.Status != "NONE") {
			t.Fatal("outcome")
		}
		obj["unknown"] = "SENTINEL"
		if model, ok := obj["model"].(csvObject); ok {
			model["internal"] = "SENTINEL"
			model["result"].(csvObject)["binding"].(csvObject)["internal"] = "SENTINEL"
			obj["verifiedCatalog"].(csvObject)["internal"] = "SENTINEL"
		}
		if rules, ok := obj["failedRules"].([]any); ok && len(rules) > 0 {
			rules[0].(csvObject)["private"] = "SENTINEL"
		}
		if err := initial.verified(start, wire255(obj)); err != nil || Digest(initial) != Digest(rev) {
			t.Fatal(err)
		}
	case "csv-review-note", "csv-review-renew", "csv-meaning-change":
		rev.State = "IN_REVIEW"
		if name == "csv-meaning-change" {
			freezeOffers934(t, &rev, args)
		}
		if err := rev.review(b.Pin, raw); err != nil {
			t.Fatal(err)
		}
		if name == "csv-review-note" && (len(rev.Feedback) != 3 || rev.Feedback[0].SearchHint != "COUNT" || rev.Feedback[0].Note != "Numero di persone") || name == "csv-review-renew" && (!rev.ChallengeRenewable || rev.ReviewURL != "") || name == "csv-meaning-change" && (rev.Revision != 2 || rev.BasisHash != obj["basisHash"]) {
			t.Fatal("review")
		}
	case "csv-propose":
		rev.State, rev.OwnerVersion = CSVUncertain, 1
		reply, e := rowCommandReply(raw, RowProgress{ModelID: b.ModelID, PracticeRef: b.Pin.PracticeRef, OwnerVersion: 1})
		if e != nil || rev.accept(start, reply) != nil || rev.State != "VERIFYING" {
			t.Fatal(e)
		}
	case "csv-reconcile", "csv-reconcile-unknown":
		rev.State, rev.OwnerVersion = CSVUncertain, 1
		e := rev.reconcile(start, raw)
		if name == "csv-reconcile-unknown" {
			if !errors.Is(e, ErrUnavailable) || rev.State != CSVUncertain {
				t.Fatal(e)
			}
		} else if e != nil || rev.OwnerVersion != 3 {
			t.Fatal(e)
		}
	case "csv-key-alternative", "csv-quarantine-total":
		code := obj["code"].(string)
		card := orchestration.RefusalCard(orchestration.RowPropose, 422, code, raw)
		rev.State = CSVRefused
		rev.Reading = &CSVReading{Key: []string{"Codice"}}
		rev.keyReturned(code, card, nil, &b)
		if rev.RowOutcome == nil || rev.RowOutcome.Status != "ALL" {
			t.Fatal("rows")
		}
		if name == "csv-key-alternative" && (rev.KeyReturn == nil || rev.KeyReturn.Keys[0].Better != "Quantita") {
			t.Fatal("alternative")
		}
		if name == "csv-quarantine-total" && !CSVReasonsLink(b.Pin.PracticeRef, previewObject(card)["reviewUrl"].(string)) {
			t.Fatal("link")
		}
	case "csv-quarantine-partial":
		if !rev.publicOutcomes(raw, 2) || rev.RowOutcome.Status != "PARTIAL" || rev.RowOutcome.Questions[0].AnsweredIn != "THS" {
			t.Fatal("quarantine")
		}
		if s := ReadCSVPracticeState(raw); s.Link != obj["reviewUrl"] {
			t.Fatal("challenge")
		}
	case "csv-visible-anomalies", "csv-visible-reviewed":
		if !rev.publicOutcomes(raw, 3) || rev.LoadOutcome == nil || rev.LoadOutcome.HasPending == nil || !*rev.LoadOutcome.HasPending || len(rev.LoadOutcome.AnomalyOrdinals) != 2 {
			t.Fatal("load")
		}
	case "csv-vocabulary-abstain":
		ref, e := abstention(raw, map[string]bool{"f1": true}, true, true)
		if e != nil || ref.Summary.Public.Reason != "INCOMPATIBLE" {
			t.Fatal(e)
		}
	case "csv-row-vocabulary":
		// The example belongs to another catalog. Exercise the receipt with
		// its own selector and verify the scheme against the frozen target.
		var reply rowReadReply
		json.Unmarshal(raw, &reply)
		rev.BasisHash = obj["basisHash"].(string)
		rev.Revision = 2
		rev.State = "VERIFYING"
		rev.Basis = []byte(`{"plan":{"leaves":[{"field":"titolo","codelist":{"contract":"ouf.codelist.proposal.v3","target":{"schemeIri":"urn:ouf:test:s"}}}]}}`)
		if err := rev.verifySummaries(raw, reply, map[string]bool{"titolo": true}, b.Pin); err != nil || rev.State != "PASS" {
			t.Fatal(err)
		}
	case "service-wait":
		now := time.Now()
		obs := orchestration.ObserveOwner(orchestration.GatewayResponse{Body: raw, Status: 503}, nil, now)
		if obs.Due.Before(now.Add(15 * time.Second)) {
			t.Fatal("lost Retry-After")
		}
	case "create", "review-prepare":
		if obj["onboardingVersionId"] != b.Pin.PracticeRef || obj["sourceId"] != b.Pin.SourceID {
			t.Fatal("practice")
		}
	default:
		t.Fatal("missing consumer", name)
	}
}
func freezeOffers934(t *testing.T, r *CSVRevision, args csvObject) {
	t.Helper()
	if err := json.Unmarshal(wire255(args["meaningOffers"]), &r.MeaningOffers); err != nil {
		t.Fatal(err)
	}
	r.MeaningOffersHash, _ = meaningHash(r.MeaningOffers)
	r.MeaningReview = &CSVMeaningProgress{Total: len(r.MeaningOffers.Columns)}
	for _, col := range r.MeaningOffers.Columns {
		for _, opt := range col.Options {
			h, e := opt.hash()
			if e != nil || h != opt.OptionID {
				t.Fatal("option")
			}
		}
	}
}
func TestChatbotProposal(t *testing.T) {
	args := previewObject(example934(t, "csv-proposal-typed"))
	var b CSVBinding
	json.Unmarshal(example934(t, "csv-pin-typed"), &b.Pin)
	b.ModelID = args["analysisId"].(string)
	b.MeaningReview = true
	b.ReaderRevision = new(int64)
	s := BatchStart{ID: args["batchId"].(string), CSV: &b}
	h, _ := rowHash(args["basis"])
	rev := CSVRevision{Revision: 1, OwnerVersion: 1, BasisHash: h, Basis: wire255(args["basis"]), CommandKey: args["commandKey"].(string)}
	freezeOffers934(t, &rev, args)
	proposal := rev.proposal(s)
	if Digest(previewObject(wire255(proposal))) != Digest(args) {
		t.Fatal("proposal changed")
	}
	got, e := mutationHash("PROPOSE", proposal)
	if e != nil || got != previewObject(example934(t, "csv-reconcile"))["requestHash"] {
		t.Fatal("request hash")
	}
}
func testOpening934(t *testing.T, name string, raw []byte) {
	d, _, m, i, ctx := interactiveCSV(t)
	var pin CSVPin
	suffix := ""
	if name == "csv-pin-typed" || name == "csv-source-typed" {
		suffix = "-typed"
	}
	pinName := "csv-pin" + suffix
	if name == "csv-pin-keys" {
		pinName = name
	}
	json.Unmarshal(example934(t, pinName), &pin)
	i.TenantID = pin.Tenant
	i.Scopes = append(i.Scopes, csvOpen, csvRead)
	u := pin.Unit
	p := Profile{AssetID: pin.AssetID, ProfileID: u.ProfileID, Version: u.Version, SchemaHash: u.SchemaHash, UnitRef: u.UnitRef, ColumnCount: pin.ColumnCount}
	bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
	c := Coordinator{Manifest: m, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32)}}
	epoch := decisionEpoch(bridge.decision)
	bridge.execute = func(q orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		var key string
		switch {
		case q.RowOperation == orchestration.RowPin:
			key = pinName
		case q.RowOperation == orchestration.RowSource:
			key = "csv-source" + suffix
		case q.CapabilityID == csvOpen:
			key = "csv-open"
		case q.CapabilityID == csvRead:
			key = "csv-read"
		case q.CapabilityID == "ouf.managed-source.preview":
			page := previewObject(example934(t, "csv-unit-0"))
			page["columns"] = page["columns"].([]any)[:1]
			page["nextOffset"] = 1
			return liveResponse(page), nil
		default:
			t.Fatal("unexpected operation")
		}
		body := example934(t, key)
		if key == name {
			body = raw
		}
		return orchestration.GatewayResponse{Status: 200, Body: body}, nil
	}
	if name == "csv-pin-keys" {
		got, e := c.csvPin(ctx, i, p, epoch, "sum")
		if e != nil || got.KeyDecisions[0].Code != "MISSING_AND_REPEATED" || got.KeyDecisions[1].Code != "COMPLETE_UNIQUE" {
			t.Fatal(e)
		}
		return
	}
	contract := ""
	if suffix != "" {
		contract = readerContractV3
	}
	b, e := c.openCSV(ctx, i, d.Start.ID, p, epoch, "sum", contract)
	if e != nil || !sameCSVPin(b.Pin, pin) {
		t.Fatal("open", len(bridge.calls), e)
	}
	cls, _ := b.classes(d.Start.ID)
	if strings.Contains(string(cls), "Count") {
		t.Fatal("synthetic counts")
	}
}

func testExcel934(t *testing.T, body []byte) {
	t.Helper()
	var src csvSource
	json.Unmarshal(body, &src)
	u := src.UnitProfileRef
	inventory := previewObject(example934(t, "xlsx-confirmed-units"))
	asset := inventory["origin"].(csvObject)["assetId"].(string)
	if inventory["profileId"] != u.ProfileID || u.UnitRef != "table:0" || asset == previewObject(example934(t, "xlsx-profile"))["assetId"] {
		t.Fatal("old Excel references")
	}
	p, cols, e := verifiedProfilePage(example934(t, "xlsx-confirmed-unit-0"), asset, u.ProfileID, &u, Profile{}, 0, 128, true)
	if e != nil || len(cols) != 2 || cols[1].Name != src.Projection.Header[1] {
		t.Fatal("Excel", e)
	}
	var b CSVBinding
	b.Source = body
	b.PracticeVersion = 1
	json.Unmarshal(example934(t, "csv-pin"), &b.Pin)
	b.Pin.Unit, b.Pin.AssetID, b.Pin.SourceID, b.Pin.ColumnCount, b.Pin.KeyDecisions = u, asset, src.SourceID, 2, []KeyDecision{{0, "UNKNOWN"}, {1, "UNKNOWN"}}
	b.ModelID = previewObject(example934(t, "csv-proposal-typed"))["analysisId"].(string)
	b.Pin.ProfileHash, _ = rowHash(previewObject(body))
	if e = b.Validate("tenant", p); e != nil {
		t.Fatal(e)
	}
}
func TestChatbotPages(t *testing.T) {
	for _, prefix := range []string{"csv-columns", "csv-unit", "geopackage-unit"} {
		raw := example934(t, prefix+"-0")
		o := previewObject(raw)
		id := o["profileId"].(string)
		asset, _ := o["assetId"].(string)
		var u *UnitProfileRef
		if o["view"] == "UNIT" {
			asset = o["origin"].(csvObject)["assetId"].(string)
			json.Unmarshal(raw, &u)
		}
		p, first, e := verifiedProfilePage(raw, asset, id, u, Profile{}, 0, 2, true)
		if e != nil {
			t.Fatal(prefix, e)
		}
		tail := example934(t, prefix+"-2")
		_, last, e := verifiedProfilePage(tail, asset, id, u, p, 2, 2, true)
		if e != nil || len(first)+len(last) != p.ColumnCount {
			t.Fatal(prefix, e)
		}
		bad := previewObject(tail)
		bad["schemaHash"] = "sha256:" + strings.Repeat("a", 64)
		if _, _, e = verifiedProfilePage(wire255(bad), asset, id, u, p, 2, 2, true); e == nil {
			t.Fatal("page drift")
		}
	}
}
func TestChatbotUntrusted(t *testing.T) {
	t.Setenv(manifest.RowModelSetting, "true")
	t.Setenv(manifest.RowModelV2Setting, "true")
	t.Setenv(readerSetting, "true")
	t.Setenv(manifest.CodelistSetting, "false")
	t.Setenv(manifest.CodelistV3Setting, "false")
	if !negotiateReaders() {
		t.Error("typed opening depends on vocabularies")
	}
	for _, name := range []string{"csv-profile", "csv-unit-0", "csv-columns-0"} {
		obj := previewObject(example934(t, name))
		obj["headerConfirmed"] = true
		delete(obj, "schemaHash")
		if !HeaderPending(obj) {
			t.Error("missing hash", name)
		}
	}
	for _, test := range []string{"order", "case", "private", "flag", "wrong hash", "typed without vocabulary"} {
		t.Run(test, func(t *testing.T) {
			var b CSVBinding
			json.Unmarshal(example934(t, "csv-pin-typed"), &b.Pin)
			b.Pin.Extensions = nil
			env := previewObject(example934(t, "csv-source-typed"))
			proof := env["readerProofs"].(csvObject)
			col := proof["columns"].([]any)[0].(csvObject)
			switch test {
			case "case":
				col["Reader"] = col["reader"]
				delete(col, "reader")
			case "order":
				col["ordinal"] = 1
			case "private":
				col["rowCount"] = 42
			case "flag":
				proof["columns"].([]any)[1].(csvObject)["requiresBigInteger"] = false
			case "wrong hash":
				proof["columns"].([]any)[2].(csvObject)["partial"] = true
			}
			b.ReaderProofs = wire255(proof)
			b.ReaderRevision = new(int64)
			if test != "wrong hash" {
				b.Pin.TypedColumns.ProofHash, _ = rowHash(previewObject(b.ReaderProofs))
			}
			b.Source = wire255(env["source"])
			b.ModelID = previewObject(example934(t, "csv-proposal-typed"))["analysisId"].(string)
			b.PracticeVersion = 1
			u := b.Pin.Unit
			err := b.Validate(b.Pin.Tenant, Profile{AssetID: b.Pin.AssetID, ProfileID: u.ProfileID, Version: u.Version, SchemaHash: u.SchemaHash, UnitRef: u.UnitRef, ColumnCount: 3})
			if (err == nil) != (test == "typed without vocabulary") {
				t.Fatal(err)
			}
		})
	}
}
func TestChatbotRefresh(t *testing.T) {
	args := previewObject(example934(t, "csv-proposal-typed"))
	h, _ := rowHash(args["basis"])
	rev := CSVRevision{State: "IN_REVIEW", Revision: 1, OwnerVersion: 3, Delivery: CSVReceived, Basis: wire255(args["basis"]), BasisHash: h}
	freezeOffers934(t, &rev, args)
	retired := []retiredColumn{{Ordinal: 2, OptionIDs: []string{rev.MeaningOffers.Columns[2].Options[0].OptionID}}}
	want := args["basis"].(csvObject)
	want["revision"] = json.Number("2")
	want["plan"].(csvObject)["leaves"].([]any)[2] = excludedMeaning("Data", refreshReason)
	want["evidence"] = want["evidence"].([]any)[:2]
	hash, _ := rowHash(want)
	m := csvMeaningChange{OriginRevision: 1, OriginBasisHash: h, Revision: 2, BasisHash: h}
	if rev.adoptMeaning(m, 4, retired) == nil || rev.Revision != 1 {
		t.Fatal("wrong refresh hash")
	}
	m.BasisHash = hash
	if e := rev.adoptMeaning(m, 4, retired); e != nil || rev.BasisHash != hash {
		t.Fatal("retirement", e)
	}
}
func TestChatbotPrivateEvidence(t *testing.T) {
	schema, e := contracts.ChatBasisSchema()
	if e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{"observed", "nullable", "file", "csv-typed-v1", "reader-2", "assessment-2"} {
		doc := previewObject(example934(t, "csv-proposal-typed"))["basis"].(csvObject)
		src := doc["source"].(csvObject)
		switch key {
		case "observed":
			src[key] = csvObject{}
		case "nullable":
			src["projection"].(csvObject)["columns"].(csvObject)["Codice"].(csvObject)[key] = true
		default:
			for _, v := range doc["evidence"].([]any) {
				proof := v.(csvObject)
				if proof["id"] == key {
					if key == "assessment-2" {
						delete(proof, "detail")
					} else {
						proof["detail"] = "SENTINEL"
					}
				}
			}
		}
		var input any
		json.Unmarshal(wire255(doc), &input)
		if schema.Validate(input) == nil {
			t.Error(key)
		}
	}
}
func TestChatbotNoCode(t *testing.T) {
	src := csvSource{Keys: map[string]string{"Codice": "UNKNOWN", "Quantita": "COMPLETE_UNIQUE"}}
	items := []TableReviewItem{{Name: "Codice"}, {Name: "Quantita"}}
	q := src.codeQuestion(items).Question
	if !q.NoCode || q.Decision != "COMPLETE_UNIQUE" || q.Other != "Quantita" || src.unique("Codice") {
		t.Error(q)
	}
}
