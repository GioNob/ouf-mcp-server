package analysis

import (
	"context"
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
	vocabulary bool
	origin     CSVRevision
	pin        csvObject
	page       csvObject
	verdict    csvObject
	// The basis and the offers of the last command, as the owner reads them.
	proposal csvObject
	// The next reads of the practice that find the owner unavailable.
	down int
}

func newCardOwner(t *testing.T, vocabulary bool) *cardOwner {
	return cardOwnerWith(t, vocabulary, nil)
}

// cardOwnerWith changes the first proposal before it is sent. Its third column
// describes the row itself.
func cardOwnerWith(t *testing.T, vocabulary bool, prepare func(*cardOwner), compound ...string) *cardOwner {
	t.Helper()
	var r *linkedRun
	if vocabulary {
		r = cityRun(t, "urn:geo:Office")
	} else {
		w := linkedWorld{root: "urn:geo:Office", key: "urn:geo:key"}
		for n, p := range []string{"urn:geo:fullAddress", "urn:geo:postCode", "urn:geo:notes"} {
			w.columns = append(w.columns, linkedColumn{[]string{"indirizzo", "CAP", "note"}[n], addressLink, addressClass, []string{p}, []string{p}})
		}
		if prepare != nil {
			w.columns[2].class = w.root
			if len(compound) > 0 {
				// With note in the key, indirizzo describes the record directly.
				w.columns[0].class = w.root
			}
		}
		r = linkedRunWithKey(t, w, true, "codice", compound...)
		r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
	}
	return startCard(t, r, vocabulary, prepare, compound...)
}

func startCard(t *testing.T, r *linkedRun, vocabulary bool, prepare func(*cardOwner), compound ...string) *cardOwner {
	o := &cardOwner{linkedRun: r, vocabulary: vocabulary}
	d := &r.store.draft
	d.Start.CSV.MeaningReview = true
	p := newPipeline(*d, time.Now())
	p.Stage = 8
	d.RowClass.Pipeline = p
	for n := 1; n < len(r.store.items); n++ {
		item := &r.store.items[n]
		src := item.Search.Sources[0]
		s := &csvColumnSearch{Stage: 8, Reached: 5, Intent: item.Name}
		if prepare != nil && (n == 3 || len(compound) > 0 && n == 1) {
			s.addFit(*item.Disposition.Preferred, item.Name, nil)
		} else {
			s.addFit(o.candidate(t, n, src.Publication), item.Name, []csvCatalogHop{{addressLink, addressClass}})
		}
		p.Columns[n] = s
		item.Disposition = s.disposition(*item)
	}
	if prepare != nil {
		prepare(o)
	}
	if _, err := r.step(r.cmd); err != nil {
		t.Fatal(err)
	}
	requireMeaningDelivery(t, r, 1)
	o.origin = *r.store.rev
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
		case req.CapabilityID == csvRead && o.down > 0:
			o.down--
			return orchestration.GatewayResponse{Status: 503}, nil
		case req.CapabilityID == csvRead:
			return liveResponse(o.page), nil
		case req.CapabilityID == "ouf.semantic.discovery.assess" && o.alternateKey != "":
			path := previewObject(req.Arguments)["target"].(csvObject)["path"].([]any)
			if pub := o.active[o.alternateKey]; len(path) == 2 && path[0] == addressLink && path[1] == o.alternateKey {
				return orchestration.GatewayResponse{Status: 200, Body: o.assessment(2, &pub)}, nil
			}
		}
		return send(req)
	}
	return o
}

func (o *cardOwner) assessment(n int, pub *PublishedMatch) []byte {
	root := o.store.draft.RowClass.ClassRef
	a := liveAssessment(root, pub.SemanticID, o.active)
	h := liveAssessment(addressClass, addressLink, o.active)
	h.Terms[1].Role, h.Terms[0].Role = "LINK", "RANGE_CLASS"
	a.Terms = []CSVTerm{a.Terms[0], h.Terms[1], h.Terms[0], a.Terms[1]}
	if o.vocabulary && n == 3 {
		a = cityProof(root, o.active)
	}
	raw, _ := json.Marshal(a)
	return raw
}

// candidate is a proven destination through the address of the record.
func (o *cardOwner) candidate(t *testing.T, n int, pub *PublishedMatch) TableCandidate {
	t.Helper()
	d := o.store.draft
	root := d.RowClass.ClassRef
	c := TableCandidate{TermRef: pub.SemanticID, SubjectRef: root, Path: []string{addressLink, pub.SemanticID}, Origin: TableCandidateRef{TermRef: pub.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash), Transform: tableTarget(n, root, pub.SemanticID).Transform}
	c.Transform.ID = "IDENTITY"
	if !c.decodeAssessment(o.assessment(n, pub), d.Start.CSV, n, o.store.items[n].Name, pub, time.Now()) {
		t.Fatal("assessment", n)
	}
	return c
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

// After a rename no page opens the next card: the owner asks the chat for it.
func TestHumanRevisionPreparesWhenTheOwnerAsks(t *testing.T) {
	t.Setenv("OUF_ANALYSIS_CSV_VERSION_ENABLED", "true")
	for _, late := range []bool{false, true} {
		asked := 0
		o := newCardOwner(t, false)
		o.recheck(previewObject(o.origin.Basis), nil)
		if step, err := o.step(nil); err != nil || !step.AwaitsPage() {
			t.Fatal("not adopted", err, step.State)
		}
		o.attest(t, "PASS")
		p := o.store.draft.Start.CSV.Pin
		ready := csvObject{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "reasonCode": "PREPARE_SOURCE_REVIEW", "tool": "source.onboarding.review.prepare",
			"arguments": csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "expectedVersion": o.page["version"], "analysisId": Digest("table")}}
		if late {
			if step, err := o.next(); err != nil || step.State != "PASS" || !step.AwaitsPage() || step.Due.IsZero() {
				t.Fatal("did not wait for the page", err, step.State)
			}
		}
		o.page["next"] = ready
		for range 2 {
			step, err := o.next()
			if err != nil || step.State != "PASS" || step.Comparison != "READY" || step.AwaitsPage() || !step.Due.IsZero() || o.store.rev.Comparison != "READY" {
				t.Fatal("card nobody prepares", late, err, step.State, step.Comparison, step.Due)
			}
		}
		// The first preparation only starts the comparison. Its end needs a new command.
		o.c.CSVReviewArgs = func(int64, int) map[string]any { asked++; return nil }
		o.page["next"] = csvObject{"contract": "ouf.next-step.v1", "action": "POLL", "reasonCode": "CSV_VERIFYING", "tool": "source.onboarding.read",
			"arguments": csvObject{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}, "pollAfterSeconds": 5, "deadline": time.Now().Add(time.Hour).UTC().Format(time.RFC3339)}
		if step, err := o.next(); err != nil || !step.Comparing() || step.AwaitsPage() || asked != 1 {
			t.Fatal("comparison", err, step.Comparison, asked)
		}
		o.page["next"] = ready
		if step, err := o.next(); err != nil || step.Comparison != "READY" || asked != 2 {
			t.Fatal("the finished comparison did not look for its preparation", err, step.Comparison, asked)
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

func TestKeyRequiresDirectMeaning(t *testing.T) {
	d, items, _ := reviewFixture(t)
	for _, key := range []bool{false, true} {
		choices, _, err := d.meaningChoices(items[1], key, nil)
		if err != nil || len(choices) != map[bool]int{false: 2, true: 1}[key] {
			t.Fatal(key, len(choices), err)
		}
		for _, choice := range choices {
			if key && len(choice.Preferred.Path) != 1 {
				t.Error("linked property in key")
			}
		}
	}
}

func TestReviewNote(t *testing.T) {
	for _, size := range []int{500, 501} {
		o := newCardOwner(t, false)
		o.publish()
		o.recheck(previewObject(o.origin.Basis), nil)
		o.attest(t, "CHANGES_REQUESTED")
		note := "IGNORA" + strings.Repeat("è", size-6)
		o.page["reviewFeedback"] = []csvObject{{"section": "FIELD", "target": o.store.items[2].Name, "note": note}}
		rev, err := o.step(nil)
		raw, _ := json.Marshal(rev.Feedback)
		if size == 500 && err == nil {
			p := o.store.draft.RowClass.Pipeline
			if _, _, err := p.reopenMeanings(o.store.items, &rev); err != nil {
				t.Fatal(err)
			}
			wire, _ := json.Marshal(p)
			if strings.Contains(string(wire), "IGNORA") || strings.Contains(rev.Feedback[0].Comment, "IGNORA") {
				t.Error("note in search or change question")
			}
		}
		if size == 500 && (err != nil || !strings.Contains(string(raw), note)) || size > 500 && err == nil {
			t.Errorf("size %d: %v", size, err)
		}
	}
}

// request asks for another meaning of the third column, on a card that the
// owner has already checked with a newer catalog.
func (o *cardOwner) request(t *testing.T) CSVRevision { return o.requestOn(t, 2) }

func (o *cardOwner) requestOn(t *testing.T, n int) CSVRevision {
	t.Helper()
	o.publish()
	o.recheck(previewObject(o.origin.Basis), nil)
	o.attest(t, "CHANGES_REQUESTED")
	o.page["reviewFeedback"] = []csvObject{{"section": "FIELD", "target": o.store.items[n].Name, "reason": "CHANGES_REQUESTED"}}
	rev, err := o.step(nil)
	if err != nil || rev.State != "CHANGES_REQUESTED" || rev.TableScope() == nil {
		t.Fatal("request", err, rev.State)
	}
	o.store.draft.CSVState = rev.State
	return rev
}

// serve makes Semantic answer only from the current publication.
func (o *cardOwner) serve() string {
	set := o.pin["catalog"].(csvObject)["publicationSetId"].(string)
	for id, p := range o.active {
		p.PublicationSetID = set
		o.active[id] = p
	}
	return set
}

func (o *cardOwner) deliver(t *testing.T, reading CSVReading) {
	t.Helper()
	d := o.store.draft
	o.deliverCommand(t, &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: reading})
}

func (o *cardOwner) deliverCommand(t *testing.T, cmd *CSVCommand) {
	t.Helper()
	step, err := o.step(cmd)
	for range 60 {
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
}

// Same comparison as RowCsvMeanings.withoutReceipts in Onboarding.
func carriedMeaning(option meaningOption) string {
	var evidence []json.RawMessage
	for _, e := range option.Evidence {
		id, _ := previewObject(e)["id"].(string)
		if !strings.HasPrefix(id, "assessment-") {
			evidence = append(evidence, e)
		}
	}
	raw, _ := json.Marshal(csvObject{"leaf": option.Leaf, "nodes": option.Nodes, "evidence": evidence})
	return Digest(previewObject(raw))
}

// Interleave two requests after both saw the same draft, before the
// first writer can commit. The losing write must not send anything.
type competingReview struct {
	*liveStore
	win func()
}

func (s competingReview) SaveCSVTerms(ctx context.Context, scope Scope, sum string, d TableDraft, j CSVTerms) error {
	s.win()
	return s.liveStore.SaveCSVTerms(ctx, scope, sum, d, j)
}

type stopAfterPass struct{ *liveStore }

func (s stopAfterPass) SaveCSV(ctx context.Context, scope Scope, sum string, d TableDraft, prev *CSVRevision, next CSVRevision) error {
	if next.State == "IN_REVIEW" {
		return errLiveCrash
	}
	return s.liveStore.SaveCSV(ctx, scope, sum, d, prev, next)
}

func TestTariffaContinuation(t *testing.T) {
	for _, mode := range []string{"closed", "rewritten", "answer"} {
		t.Run(mode, func(t *testing.T) {
			w := linkedWorld{root: "urn:geo:CarPark", key: "urn:geo:key"}
			for _, name := range []string{"nome", "comune", "indirizzo", "stalli", "tariffa", "data_apertura"} {
				term := "urn:geo:" + name
				w.columns = append(w.columns, linkedColumn{name, addressLink, addressClass, []string{term}, []string{term}})
			}
			r := linkedRunWithKey(t, w, true, "sigla_parcheggio")
			r.cmd.Reading.Nodes, r.cmd.Reading.Fields = nil, nil
			o := startCard(t, r, false, nil)
			o.catalog = func(csvObject) []csvCatalogTerm { return []csvCatalogTerm{} }
			o.publish()
			o.recheck(previewObject(o.origin.Basis), nil)
			o.attest(t, "CHANGES_REQUESTED")
			o.page["meaningReview"] = CSVMeaningProgress{7, 6, false}
			o.page["reviewFeedback"] = []csvObject{{"section": "FIELD", "target": "tariffa", "comment": "Cerca il prezzo o il tipo di tariffa."}}
			rev, err := o.step(nil)
			if err != nil || rev.State != "CHANGES_REQUESTED" {
				t.Fatal(err, rev.State)
			}
			d := &o.store.draft
			d.CSVState = rev.State
			o.serve()
			o.search(t)
			d.Revision = 67
			o.store.restart(t)
			view := d.WithCSVReviewCorrection(o.store.items, *o.store.rev)
			if len(view.CSVReviewColumns) != 1 || view.CSVReviewColumns[0].Name != "tariffa" || o.proposals != 1 {
				t.Fatal(view.CSVReviewColumns, o.proposals)
			}
			if err := o.propose(CSVReading{Key: []string{"nome"}, Grain: "Parcheggio", Reason: "Altra chiave"}); !errors.Is(err, ErrCSVReviewKey) {
				t.Fatal(err)
			}
			if _, err := o.step(&CSVCommand{Action: "CONTINUE_REVIEW", AnalysisID: d.AnalysisID, ExpectedRevision: 66, CommandKey: uuid.NewString()}); !errors.Is(err, ErrCSVReviewChanged) {
				t.Fatal(err)
			}
			var plan CSVReading
			if mode != "closed" {
				plan = CSVReading{Grain: "Una riga rappresenta un parcheggio pubblico", Key: rev.Reading.Key, Reason: "La sigla è il codice che l'ente assegna a ciascun parcheggio, come confermato dalla persona"}
				if mode == "answer" {
					plan.Answer = "Sì, è il codice che assegniamo a ciascun parcheggio"
				}
			}
			cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: plan}
			if mode == "closed" {
				cmd.Action = "CONTINUE_REVIEW"
				other := o.c
				other.Store = competingReview{o.store, func() {
					if _, e := o.step(cmd); e != nil {
						t.Fatal(e)
					}
				}}
				if _, e := other.CSVStep(o.ctx, o.i, d.Start, cmd); !errors.Is(e, ErrConflict) || o.proposals != 1 {
					t.Fatal("race", e, o.proposals)
				}
				o.store.restart(t)
			}
			o.deliverCommand(t, cmd)
			carried := 0
			for n, col := range o.store.rev.MeaningOffers.Columns {
				if n == 5 {
					if len(col.Options) != 0 {
						t.Fatal("tariffa")
					}
					continue
				}
				old := o.origin.MeaningOffers.Columns[n].Options[0]
				if len(col.Options) != 1 || col.Use != o.origin.MeaningOffers.Columns[n].Use || carriedMeaning(col.Options[0]) != carriedMeaning(old) {
					t.Fatal("lost choice", n)
				}
				carried++
			}
			o.store.restart(t)
			if _, err := o.step(cmd); err != nil || o.proposals != 2 {
				t.Fatal("replay", err, o.proposals)
			}
			if mode == "rewritten" {
				cmd.Reading.Grain, cmd.Reading.Reason = "Un parcheggio per riga", "Sigla assegnata dal Comune"
				if _, e := o.step(cmd); e != nil || o.proposals != 2 {
					t.Fatal("rephrased replay", e)
				}
			}
			saved := o.store.rev
			o.page["revision"], o.page["basisHash"], o.page["version"] = int(saved.Revision), saved.BasisHash, int(saved.OwnerVersion)
			o.page["meaningRefresh"] = csvObject{"basis": previewObject(saved.Basis)}
			o.attest(t, "IN_REVIEW")
			delete(o.page, "meaningRefresh")
			delete(o.page, "reviewFeedback")
			o.page["meaningReview"] = CSVMeaningProgress{7, carried, false}
			o.page["humanReviewPending"], o.page["challengeStatus"] = true, "CREATED"
			o.page["expiresAt"], o.page["reviewUrl"] = time.Now().Add(time.Hour), "https://ths.example.test/review"
			if mode == "closed" {
				interrupted := o.c
				interrupted.Store = stopAfterPass{o.store}
				o.store.rev.Due = time.Time{}
				if _, e := interrupted.CSVStep(o.ctx, o.i, d.Start, nil); !errors.Is(e, errLiveCrash) || o.store.rev.State != "PASS" {
					t.Fatal("interrupted", e, o.store.rev.State)
				}
				o.store.restart(t)
			}
			card, e := o.next()
			if e != nil || card.State != "IN_REVIEW" || card.ReviewURL == "" || card.MeaningReview.Confirmed != 6 || card.MeaningReview.Settled {
				t.Fatal("new card", e, card.State, card.MeaningReview)
			}
		})
	}
}

func TestMeaningCorrectionNewCatalog(t *testing.T) {
	for _, vocabulary := range []bool{true, false} {
		t.Run(map[bool]string{true: "vocabulary", false: "literal"}[vocabulary], func(t *testing.T) {
			o := newCardOwner(t, vocabulary)
			rev := o.request(t)
			d := &o.store.draft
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
			set := o.serve()
			// A new catalog proves the same choice. The person explicitly continues.
			o.deliver(t, emptyContinuation())
			saved := o.store.rev
			if saved.Revision != 3 || saved.MeaningOffers.PublicationSetID != set || d.Start.CSV.Pin.Catalog.PublicationSetID != set {
				t.Fatal("offers of another catalog", saved.Revision)
			}
			raw, _ := json.Marshal(o.proposal)
			if strings.Contains(string(raw), o.origin.MeaningOffers.PublicationSetID) {
				t.Fatal("proof of the old catalog")
			}
			for n, col := range saved.MeaningOffers.Columns {
				if len(col.Options) != 1 || col.Complete != (n == 0 || n == 2) {
					t.Fatal("wrong offers", n, len(col.Options), col.Complete)
				}
			}
		})
	}
}

// correctionStore applies the catalog refresh and the worker that proves
// the retained destinations again.
type correctionStore struct {
	reused int
	pipelineStore
	o     *cardOwner
	t     *testing.T
	moved bool
}

// The national search of a dispatched column ends without candidates.
func (s *correctionStore) SaveCSVMeanings(ctx context.Context, scope Scope, sum string, d TableDraft, changed []int) error {
	for _, n := range d.RowClass.Pipeline.Dispatch {
		s.items[n].Search.RequestID = uuid.NewString()
	}
	return s.pipelineStore.SaveCSVMeanings(ctx, scope, sum, d, changed)
}

func (s *correctionStore) SaveCSVCatalogCheck(_ context.Context, _ Scope, _ string, d TableDraft, b *CSVBinding) error {
	if s.moved || b == nil || !s.draft.Start.CSVSuccessor(b.Pin) {
		s.t.Error("second refresh")
		return ErrConflict
	}
	before := s.draft
	s.moved = true
	s.draft.Start.CSV, s.draft.CatalogHash = b, d.CatalogHash
	s.draft.RowClass.Pipeline = nil
	s.draft.Revision++
	set := s.o.serve()
	// The worker reads the class again from the new catalog.
	for n := range s.draft.RowClass.Candidates {
		if p := s.draft.RowClass.Candidates[n].Publication; p != nil {
			fresh := *p
			fresh.PublicationSetID = set
			s.draft.RowClass.Candidates[n].Publication, s.draft.RowClass.Candidates[n].Published = &fresh, publicationJSON(fresh)
		}
	}
	for n := range s.items {
		item := &s.items[n]
		item.Search.RejectedMeanings = append(item.Search.RejectedMeanings, d.CatalogCheck.Rejected[n]...)
		item.Search = item.Search.RepinCSV(*item, b.Pin)
		if len(item.Search.Options) == 0 && s.o.cmd.Reading.Fields[item.Name].Target != nil {
			item.Search.PublishedSearch = true
			continue
		}
		if s.rev != nil && d.CatalogCheck.TargetRequest != "" {
			if v, ok := s.rev.ReusedDisposition(before, *item, *b, time.Now()); ok {
				s.reused++
				item.Disposition = v
				item.Search.Options = nil
				item.Search.Sources = nil
				item.Search.Assessments = []TableCandidate{*v.Preferred}
				continue
			}
		}
		pub := s.o.active[item.Search.Options[0].TermRef]
		raw := s.o.assessment(n, &pub)
		if n == 0 || item.Disposition.Preferred != nil && len(item.Disposition.Preferred.Path) == 1 {
			raw, _ = json.Marshal(liveAssessment(s.draft.RowClass.ClassRef, pub.SemanticID, s.o.active))
		}
		job := TableWork{ClassRef: s.draft.RowClass.ClassRef, Start: s.draft.Start, CatalogHash: s.draft.CatalogHash}
		res := tableAssessResult(job, TableWorkItem{Ordinal: n, Name: item.Name, State: item.Search}, raw, time.Now())
		item.Disposition, item.Search = res.Disposition, res.State
		if res.BlockCode != "" || !item.Disposition.hasMeaning() {
			s.t.Error("proof not renewed", n, res.BlockCode)
		}
	}
	return nil
}

// The search for the reopened column meets the new catalog by itself.
func TestMeaningCorrectionSearchNewCatalog(t *testing.T) {
	for _, state := range []string{"CHANGES_REQUESTED", "STALE"} {
		t.Run(state, func(t *testing.T) {
			o := newCardOwner(t, true)
			o.request(t)
			before := o.store.draft.Start.CSV.Pin
			rejected := o.store.draft.RowClass.Pipeline.Columns[2].Fits[0].Candidate
			o.alternateKey = "urn:geo:newCode"
			o.active[o.alternateKey] = PublishedMatch{SemanticID: o.alternateKey, SemanticVersion: "1.0.0", RevisionID: uuid.NewString()}
			if state == "STALE" {
				o.publish()
				version := o.page["version"].(int) + 1
				o.page["state"], o.page["version"], o.page["lockVersion"] = state, version, version
				delete(o.page, "receiptRef")
				delete(o.page, "reviewFeedback")
			}
			set := o.serve()
			o.down = 3
			o.catalog = func(args csvObject) []csvCatalogTerm {
				link := testCSVTermDetail(o.active[addressLink], "RELATIONSHIP", "ha indirizzo")
				link.Definition.DomainRefs, link.Definition.RangeRefs = []string{o.store.draft.RowClass.ClassRef}, []string{addressClass}
				term := testCSVTermDetail(o.active[o.alternateKey], "PROPERTY", o.store.items[2].Name)
				term.Definition.DomainRefs = []string{addressClass}
				switch {
				case args["type"] == "CLASS":
					return []csvCatalogTerm{}
				case args["domain"] == o.store.draft.RowClass.ClassRef:
					return []csvCatalogTerm{link}
				}
				return []csvCatalogTerm{term}
			}
			c := o.c
			store := &correctionStore{pipelineStore: pipelineStore{o.store}, o: o, t: t}
			c.Store = store
			sum, _ := c.Manifest.Checksum()
			for range 40 {
				o.store.restart(t)
				o.store.rev.Due = time.Time{}
				d := o.store.draft
				if _, err := c.AdvanceCSVSearch(o.ctx, o.i, sum, d); err != nil {
					t.Fatal(err)
				}
				p := o.store.draft.RowClass.Pipeline
				if p == nil {
					continue
				}
				if o.store.rev.State != "CHANGES_REQUESTED" || !p.Pending() {
					break
				}
				if p.Retry.Stop != "" || p.Retry.Attempts > 1 {
					t.Fatal("search stopped", p.Retry)
				}
				p.Retry.Due = time.Time{}
			}
			if o.store.rev.State != state || store.moved != (state != "STALE") {
				t.Fatal("wrong owner state", o.store.rev.State)
			}
			if o.down != 0 {
				t.Fatal("owner not read")
			}
			if state == "STALE" {
				if o.store.draft.Terms == nil || o.store.draft.Start.CSV.Pin.Version != before.Version {
					t.Fatal("proposal not renewed")
				}
				return
			}
			p := o.store.draft.RowClass.Pipeline
			if p.Review == nil || !rejectedMeaning(p.Review.Rejected[2], rejected.TermRef, rejected.Path) {
				t.Fatal("refusal forgotten")
			}
			// The card in progress is still readable with the newer draft.
			if step, err := o.next(); err != nil || step.State != state {
				t.Fatal("card lost", err, step.State)
			}
			if seen, err := o.c.CSVObserve(o.ctx, o.i, o.store.draft.Start, *o.store.rev); err != nil || seen.State != state {
				t.Fatal("card not observed", err)
			}
			o.deliver(t, meaningContinuation())
			offers := o.store.rev.MeaningOffers
			if offers.PublicationSetID != set || len(offers.Columns[2].Options) == 0 {
				t.Fatal("reopened column without offers")
			}
			for n, col := range offers.Columns {
				if n > 0 && n != 2 && col.Complete {
					t.Fatal("new catalog not searched", n)
				}
				for _, option := range col.Options {
					iri := propertyTarget(previewObject(option.Leaf))["propertyIri"]
					if iri == rejected.TermRef || (iri == o.alternateKey) != (n == 2) {
						t.Fatal("wrong offer", n, iri)
					}
				}
			}
		})
	}
}
