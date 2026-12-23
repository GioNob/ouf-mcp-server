package analysis

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// An owner that has already received the proposal. It keeps the pin, the
// practice page and the attestation that the real step reads.
type cardOwner struct {
	*linkedRun
	origin  CSVRevision
	pin     csvObject
	page    csvObject
	verdict csvObject
	// The basis and the offers of the last command, as the owner reads them.
	proposal csvObject
}

func newCardOwner(t *testing.T, vocabulary bool) *cardOwner {
	t.Helper()
	var r *linkedRun
	if vocabulary {
		r = cityRun(t, "urn:geo:Office")
	} else {
		w := linkedWorld{root: "urn:geo:Office", key: "urn:geo:key"}
		for n, p := range []string{"urn:geo:fullAddress", "urn:geo:postCode", "urn:geo:notes"} {
			w.columns = append(w.columns, linkedColumn{[]string{"indirizzo", "CAP", "note"}[n], addressLink, addressClass, []string{p}, []string{p}})
		}
		r = newLinkedRun(t, w, true)
		r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	}
	d := &r.store.draft
	d.Start.CSV.MeaningReview = true
	p := newPipeline(*d, time.Now())
	p.Stage = 8
	d.RowClass.Pipeline = p
	for n := 1; n <= 3; n++ {
		item := &r.store.items[n]
		src := item.Search.Sources[0]
		a := liveAssessment(p.Root, src.TermRef, r.active)
		h := liveAssessment(addressClass, addressLink, r.active)
		h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
		a.Terms = []CSVTerm{a.Terms[0], h.Terms[1], h.Terms[0], a.Terms[1]}
		if vocabulary && n == 3 {
			a = cityProof(p.Root, r.active)
		}
		c := TableCandidate{TermRef: src.TermRef, SubjectRef: p.Root, Path: []string{addressLink, src.TermRef}, Origin: TableCandidateRef{TermRef: src.Publication.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, p.Root, d.CatalogHash), Transform: tableTarget(n, p.Root, src.TermRef).Transform}
		c.Transform.ID = "IDENTITY"
		raw, _ := json.Marshal(a)
		if !c.decodeAssessment(raw, d.Start.CSV, n, item.Name, src.Publication, time.Now()) {
			t.Fatal("assessment")
		}
		s := &csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
		s.addFit(c, item.Name, []csvCatalogHop{{addressLink, addressClass}})
		p.Columns[n] = s
		item.Disposition = s.disposition(*item)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal(err)
	}
	requireMeaningDelivery(t, r, 1)
	o := &cardOwner{linkedRun: r, origin: *r.store.rev}
	bridge := r.c.Service.Gateway.(*tableAdoptionBridge)
	send := bridge.execute
	first, err := send(orchestration.GatewayRequest{RowOperation: orchestration.RowPin})
	if err != nil {
		t.Fatal(err)
	}
	o.pin = previewObject(first.Body)
	bridge.execute = func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
		switch {
		case req.RowOperation == orchestration.RowPin:
			return liveResponse(o.pin), nil
		case req.RowOperation == orchestration.RowRead:
			return liveResponse(o.verdict), nil
		case req.RowOperation == orchestration.RowPropose && o.page != nil:
			r.proposals++
			o.proposal = previewObject(req.Arguments)
			version := o.page["version"].(int) + 1
			return liveResponse(csvObject{"practiceRef": o.pin["practiceRef"], "state": "VERIFYING", "version": version,
				"next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
		case req.CapabilityID == csvRead:
			return liveResponse(o.page), nil
		}
		return send(req)
	}
	return o
}

// next is a later read, after any saved wait.
func (o *cardOwner) next() (CSVRevision, error) {
	o.store.rev.Due = time.Time{}
	return o.step(nil)
}

// A new publication always advances the pin in the same transaction.
func (o *cardOwner) publish() {
	o.pin["version"] = json.Number(uuidVersion(o.pin))
	o.pin["generation"] = "urn:release:" + uuid.NewString()
	id := uuid.NewString()
	o.pin["catalog"] = csvObject{"hash": "sha256:" + Digest(id), "version": id, "publicationSetId": id}
}

func uuidVersion(pin csvObject) string {
	n, _ := pin["version"].(json.Number).Int64()
	raw, _ := json.Marshal(n + 1)
	return string(raw)
}

func meaningEvent(p CSVPin, origin CSVRevision, rev, ver int, doc csvObject, kind string, extra csvObject) []byte {
	doc["revision"] = rev
	raw, _ := json.Marshal(doc)
	h, _ := rowHash(previewObject(raw))
	m := csvObject{"originRevision": 1, "originBasisHash": origin.BasisHash, "revision": rev, "basisHash": h, "basis": doc}
	for k, v := range extra {
		m[k] = v
	}
	out, _ := json.Marshal(csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": rev, "basisHash": h, "state": "VERIFYING", kind: m, "meaningReview": CSVMeaningProgress{len(origin.MeaningOffers.Columns), 0, false}, "version": ver, "lockVersion": ver, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")})
	return out
}

// recheck advances the revision. Columns is nil for an automatic check.
func (o *cardOwner) recheck(doc csvObject, columns []meaningSelection) {
	p := o.store.draft.Start.CSV.Pin
	last, version := o.origin.Revision, o.origin.OwnerVersion
	if o.page != nil {
		last, version = int64(o.page["revision"].(int)), int64(o.page["version"].(int))
	}
	kind, extra := "meaningRefresh", csvObject{"retired": []any{}}
	if columns != nil {
		kind, extra = "meaningChange", csvObject{"columns": columns}
	}
	raw := meaningEvent(p, o.origin, int(last+1), int(version+1), doc, kind, extra)
	var page csvObject
	_ = json.Unmarshal(raw, &page)
	page["revision"], page["version"] = int(last+1), int(version+1)
	o.page = page
}

// attest closes the current check, as the owner does with its own pin.
func (o *cardOwner) attest(t *testing.T, state string) {
	t.Helper()
	d := o.store.draft
	receipt := uuid.NewString()
	version := o.page["version"].(int) + 1
	o.page["state"], o.page["version"], o.page["lockVersion"], o.page["receiptRef"] = state, version, version, receipt
	var m csvObject
	for _, k := range []string{"meaningRefresh", "meaningChange"} {
		if v, ok := o.page[k].(map[string]any); ok {
			m = v
		}
	}
	o.verdict = csvObject{"analysisId": d.Start.ID, "practiceRef": d.Start.CSV.Pin.PracticeRef, "state": "PASS", "version": version, "next": practiceDone("ROW_MODEL_RECORDED", "Verifica della tabella."), "evidenceVerified": true, "verifiedReceiptRef": receipt, "verifiedCatalog": o.pin["catalog"]}
	raw, _ := json.Marshal(m["basis"])
	if o.origin.HasProposals() {
		var v struct{ Summary csvObject }
		_ = json.Unmarshal(frozenBytes(t, "vectors/01-notation-new-code/case.json"), &v)
		v.Summary["field"] = o.store.items[3].Name
		o.verdict["revision"], o.verdict["basisHash"], o.verdict["codelistSummaries"] = o.page["revision"], o.page["basisHash"], []any{v.Summary}
		return
	}
	// The verified model names the current catalog, unlike the proposal.
	doc := previewObject(raw)
	doc["catalog"] = o.pin["catalog"]
	raw, _ = json.Marshal(doc)
	hash, _ := rowHash(previewObject(raw))
	reply := previewObject(csvReply(t, d.Start, CSVRevision{Basis: raw, BasisHash: hash}, true))
	o.verdict["model"] = reply["model"]
}

func (o *cardOwner) keep() []meaningSelection {
	var out []meaningSelection
	for n, col := range o.origin.MeaningOffers.Columns {
		c := meaningSelection{Ordinal: new(n), Action: "SELECT", OptionID: col.Options[0].OptionID, Open: new(false)}
		if col.Use == "KEY" {
			c.Action, c.OptionID = "KEEP", ""
		}
		out = append(out, c)
	}
	return out
}

func TestMeaningPinThroughStep(t *testing.T) {
	for _, vocabulary := range []bool{true, false} {
		for _, person := range []bool{false, true} {
			name := map[bool]string{true: "vocabulary", false: "literal"}[vocabulary] + map[bool]string{true: "/choice", false: "/refresh"}[person]
			t.Run(name, func(t *testing.T) {
				o := newCardOwner(t, vocabulary)
				var columns []meaningSelection
				if person {
					columns = o.keep()
				}
				o.publish()
				o.recheck(previewObject(o.origin.Basis), columns)
				step, err := o.step(nil)
				if err != nil || step.State != "VERIFYING" || step.Revision != 2 || o.store.rev.Revision != 2 {
					t.Fatal("not adopted", err, step.State, step.Revision)
				}
				// A second publication before the card opens.
				o.publish()
				o.recheck(previewObject(o.origin.Basis), columns)
				o.attest(t, "IN_REVIEW")
				// The closed analysis reads the same page without saving it.
				seen, err := o.c.CSVObserve(o.ctx, o.i, o.store.draft.Start, o.origin)
				if err != nil || seen.State != "IN_REVIEW" || seen.Revision != 3 || o.store.rev.Revision != 2 {
					t.Fatal("not observed", err, seen.State, seen.Revision)
				}
				step, err = o.next()
				if err != nil || step.State != "IN_REVIEW" || step.Revision != 3 || o.store.rev.State != "IN_REVIEW" || o.store.rev.Receipt != o.page["receiptRef"] {
					t.Fatal("not verified", err, step.State, step.Revision)
				}
				if origin := o.store.draft.Start.CSV.Pin.Catalog; step.MeaningOffers.PublicationSetID != origin.PublicationSetID || o.pin["catalog"].(csvObject)["publicationSetId"] == origin.PublicationSetID {
					t.Fatal("origin catalog lost")
				}
			})
		}
	}
}

func TestMeaningPinRefused(t *testing.T) {
	for name, edit := range map[string]func(csvObject){
		"older":    func(pin csvObject) { pin["version"] = json.Number("1") },
		"asset":    func(pin csvObject) { pin["profileHash"] = "sha256:" + Digest("other") },
		"policy":   func(pin csvObject) { delete(pin, "accessPolicyRef") },
		"practice": func(pin csvObject) { pin["practiceRef"] = uuid.NewString() },
	} {
		t.Run(name, func(t *testing.T) {
			o := newCardOwner(t, true)
			o.publish()
			edit(o.pin)
			o.recheck(previewObject(o.origin.Basis), nil)
			before := o.store.rev.BasisHash
			if _, err := o.step(nil); !errors.Is(err, ErrEpochChanged) && !errors.Is(err, ErrProfile) {
				t.Fatal("accepted pin", err)
			}
			if o.store.rev.Revision != 1 || o.store.rev.BasisHash != before {
				t.Fatal("saved another pin")
			}
		})
	}
}

// The page, the attestation and the pin are separate reads. A publication
// between them is neither a refusal nor a verified card.
func TestMeaningPinRace(t *testing.T) {
	o := newCardOwner(t, true)
	before := o.store.rev.BasisHash
	p := o.store.draft.Start.CSV.Pin
	version := int(o.origin.OwnerVersion)
	o.page = csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "revision": 1, "basisHash": o.origin.BasisHash, "state": "VERIFYING", "meaningReview": CSVMeaningProgress{4, 0, false}, "version": version, "lockVersion": version, "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}
	o.publish()
	if step, err := o.step(nil); err != nil || step.Revision != 1 || o.store.rev.Revision != 1 || o.store.rev.BasisHash != before {
		t.Fatal("page older than the pin", err)
	}
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "IN_REVIEW")
	o.publish()
	if step, err := o.next(); err != nil || step.State != "VERIFYING" || o.store.rev.Revision != 1 || o.store.rev.BasisHash != before {
		t.Fatal("attestation older than the pin", err, step.State)
	}
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "IN_REVIEW")
	if step, err := o.next(); err != nil || step.State != "IN_REVIEW" || step.Revision != 3 {
		t.Fatal("final card", err, step.State)
	}
}

// The person confirms the provisional plan. The owner keeps the revision
// and its receipt, and shows the complete selection from then on.
func (o *cardOwner) confirm(state string, columns []meaningSelection) {
	version := o.page["version"].(int) + 1
	m := maps.Clone(o.page["meaningRefresh"].(map[string]any))
	delete(m, "retired")
	m["columns"] = columns
	delete(o.page, "meaningRefresh")
	o.page["meaningChange"] = m
	o.page["state"], o.page["version"], o.page["lockVersion"] = state, version, version
	o.page["meaningReview"] = CSVMeaningProgress{len(columns), len(columns), true}
	o.verdict["version"] = version
}

func TestMeaningConfirmsProvisional(t *testing.T) {
	for _, seen := range []string{"VERIFYING", "IN_REVIEW"} {
		for _, state := range []string{"IN_REVIEW", "APPROVED"} {
			t.Run(seen+"/"+state, func(t *testing.T) {
				o := newCardOwner(t, true)
				o.publish()
				o.recheck(previewObject(o.origin.Basis), nil)
				if seen == "VERIFYING" {
					if _, err := o.step(nil); err != nil {
						t.Fatal(err)
					}
				}
				o.attest(t, "IN_REVIEW")
				if seen == "IN_REVIEW" {
					if _, err := o.step(nil); err != nil {
						t.Fatal(err)
					}
				}
				receipt := o.page["receiptRef"]
				page := maps.Clone(o.page)
				wrong := o.keep()
				wrong[1] = meaningSelection{Ordinal: new(1), Action: "EXCLUDE", Open: new(false)}
				o.confirm(state, wrong)
				if _, err := o.next(); err == nil || o.store.rev.Meaning.Columns != nil {
					t.Fatal("selection of another plan", err)
				}
				o.page = maps.Clone(page)
				o.confirm(state, o.keep())
				observed, err := o.c.CSVObserve(o.ctx, o.i, o.store.draft.Start, *o.store.rev)
				if err != nil || observed.State != state || observed.Meaning.Columns == nil {
					t.Fatal("not observed", err)
				}
				step, err := o.next()
				if err != nil || step.State != state || step.Revision != 2 || step.Receipt != receipt {
					t.Fatal("not confirmed", err, step.State)
				}
				saved := o.store.rev
				if saved.MeaningRefreshing() || len(saved.Meaning.Columns) != 4 || !saved.MeaningReview.Settled || saved.State != state {
					t.Fatal("choice lost at restart")
				}
				if step, err = o.next(); err != nil || step.State != state {
					t.Fatal("repeated read", err)
				}
				// A confirmed selection never becomes provisional again.
				o.page = page
				o.page["version"], o.page["lockVersion"] = 99, 99
				if _, err = o.next(); err == nil {
					t.Fatal("selection withdrawn at the same revision")
				}
			})
		}
	}
}

// The owner removes the note of an earlier correction from its own check.
func TestMeaningRefreshAfterCorrection(t *testing.T) {
	o := newCardOwner(t, true)
	doc := previewObject(o.origin.Basis)
	doc["plan"].(csvObject)["change"] = csvObject{"previousRevision": 1, "kind": "UNKNOWN", "source": "HUMAN"}
	raw, _ := json.Marshal(doc)
	o.origin.Basis = raw
	o.origin.BasisHash, _ = rowHash(previewObject(raw))
	saved := o.origin
	o.store.rev = &saved
	o.publish()
	doc = previewObject(raw)
	doc["plan"].(csvObject)["change"].(csvObject)["kind"] = "ERROR"
	o.recheck(doc, nil)
	if _, err := o.step(nil); err == nil {
		t.Fatal("altered note")
	}
	o.page = nil
	doc = previewObject(raw)
	delete(doc["plan"].(csvObject), "change")
	o.recheck(doc, nil)
	o.attest(t, "IN_REVIEW")
	if step, err := o.step(nil); err != nil || step.State != "IN_REVIEW" || step.Revision != 2 {
		t.Fatal("not adopted", err, step.State)
	}
}

// A closed practice no longer exposes its pin.
func TestMeaningPinClosedPractice(t *testing.T) {
	o := newCardOwner(t, true)
	o.publish()
	o.recheck(previewObject(o.origin.Basis), o.keep())
	o.attest(t, "APPROVED")
	o.pin = csvObject{}
	if step, err := o.step(nil); err != nil || step.State != "APPROVED" || step.Revision != 2 {
		t.Fatal(err, step.State)
	}
}

// A new catalog arrives while one column is being corrected. The columns
// that nobody reopened get fresh offers, not the ones of the old catalog.
func TestMeaningCorrectionNewCatalog(t *testing.T) {
	for _, vocabulary := range []bool{true, false} {
		t.Run(map[bool]string{true: "vocabulary", false: "literal"}[vocabulary], func(t *testing.T) {
			o := newCardOwner(t, vocabulary)
			o.publish()
			o.recheck(previewObject(o.origin.Basis), nil)
			o.attest(t, "CHANGES_REQUESTED")
			target := o.store.items[2].Name
			o.page["reviewFeedback"] = []csvObject{{"section": "FIELD", "target": target, "reason": "CHANGES_REQUESTED"}}
			rev, err := o.step(nil)
			if err != nil || rev.State != "CHANGES_REQUESTED" || rev.TableScope() == nil {
				t.Fatal("request", err, rev.State)
			}
			d := &o.store.draft
			d.CSVState = rev.State
			d.RowClass.Pipeline.Review = &meaningReopen{Version: rev.OwnerVersion, Rejected: map[int][]string{2: {}}}
			// An alternative that the correction does not verify again.
			first := d.RowClass.Pipeline.Columns[1]
			other := first.Fits[0].Candidate
			other.TermRef, other.AssessRef = "urn:geo:other", uuid.NewString()
			other.Path = []string{addressLink, other.TermRef}
			old := o.active["urn:geo:key"]
			old.SemanticID = other.TermRef
			other.Published = publicationJSON(old)
			first.addFit(other, "Altra proposta", []csvCatalogHop{{addressLink, addressClass}})
			if len(first.Fits) != 2 {
				t.Fatal("fixture")
			}
			// Semantic now answers only from the current publication.
			set := o.pin["catalog"].(csvObject)["publicationSetId"].(string)
			for id, p := range o.active {
				p.PublicationSetID = set
				o.active[id] = p
			}
			cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: meaningContinuation()}
			step, err := o.step(cmd)
			for range 40 {
				if err != nil || o.proposals == 2 {
					break
				}
				if j := o.store.draft.Terms; j != nil {
					j.Due = time.Time{}
				}
				step, err = o.next()
			}
			if err != nil || o.proposals != 2 || step.State != "VERIFYING" {
				t.Fatal("correction not sent", err, step.State, step.Reasons, o.proposals)
			}
			saved := o.store.rev
			if saved.Revision != 3 || saved.MeaningOffers.PublicationSetID != set || d.Start.CSV.Pin.Catalog.PublicationSetID != set {
				t.Fatal("offers of another catalog", saved.Revision)
			}
			raw, _ := json.Marshal(o.proposal)
			if strings.Contains(string(raw), o.origin.MeaningOffers.PublicationSetID) {
				t.Fatal("proof of the old catalog")
			}
			for n, col := range saved.MeaningOffers.Columns {
				if len(col.Options) != 1 || col.Complete != (n != 1) {
					t.Fatal("wrong offers", n, len(col.Options), col.Complete)
				}
			}
		})
	}
}
