package analysis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

var errLiveCrash = errors.New("stop before checkpoint")

type liveStore struct {
	interrupt bool
	Store
	draft TableDraft
	items []TableReviewItem
	rev   *CSVRevision
}

func (s *liveStore) CSVSnapshot(context.Context, Scope, string, string) (TableDraft, []TableReviewItem, *CSVRevision, error) {
	return s.draft, s.items, s.rev, nil
}
func (s *liveStore) SaveCSVKey(_ context.Context, _ Scope, _ string, d TableDraft) error {
	if d.Revision != s.draft.Revision {
		return ErrConflict
	}
	s.draft.ConfirmedKey = d.ConfirmedKey
	return nil
}
func (s *liveStore) DropCSVPlan(_ context.Context, _ Scope, _ string, plan CSVPlanRef) error {
	if s.interrupt {
		return errLiveCrash
	}
	if s.draft.HasCSVPlan(plan) {
		s.draft.DropCSVPlan()
	}
	return nil
}
func (s *liveStore) SaveCSVTerms(_ context.Context, _ Scope, _ string, d TableDraft, j CSVTerms) error {
	if s.interrupt {
		return errLiveCrash
	}
	if old := s.draft.Terms; old != nil && (j.Serial != old.Serial+1 || !j.Started.Equal(old.Started) || j.Attempts < old.Attempts || old.Active() && j.Intent != old.Intent) {
		return ErrConflict
	}
	s.draft.TakeCSVPlan(j)
	if j.Installs(s.draft.Terms) {
		if err := j.Install(&s.draft, s.items); err != nil {
			return err
		}
		j.Refreshed, j.Linked, j.Renewed = nil, nil, nil
	}
	raw, _ := json.Marshal(j)
	s.draft.Terms = nil
	return json.Unmarshal(raw, &s.draft.Terms)
}
func (s *liveStore) SaveCSV(_ context.Context, _ Scope, _ string, d TableDraft, prev *CSVRevision, next CSVRevision) error {
	if s.interrupt && next.NewProposal() {
		return errLiveCrash
	}
	if !CSVCanSave(s.rev, prev, next) {
		return ErrConflict
	}
	if next.Terms != nil {
		if s.draft.Terms != nil || !CSVOpensTerms(s.rev, next) {
			return ErrConflict
		}
		s.draft.Terms = next.Terms
	}
	if next.NewProposal() {
		if j := s.draft.Terms; j != nil && (j.Stage != "READY" || j.Command.CommandKey != next.CommandKey || j.Intent != next.Intent) {
			return ErrConflict
		}
		s.draft.Terms = nil
		s.draft.Revision++
	}
	raw, _ := json.Marshal(next)
	s.rev = nil
	return json.Unmarshal(raw, &s.rev)
}

func liveAssessment(iri, property string, active map[string]PublishedMatch) TableAssessment {
	term := func(id, kind, role string) CSVTerm {
		p := json.RawMessage("null")
		if value, ok := active[id]; ok {
			p = publicationJSON(value)
		}
		return CSVTerm{SemanticID: id, ArtifactType: kind, Role: role, Published: p, AssessRef: uuid.NewString(), BindingHash: Digest(id)}
	}
	root, col := term(iri, "CLASS", "ROW_CLASS"), term(property, "PROPERTY", "COLUMN")
	return TableAssessment{Published: col.Published, Terms: []CSVTerm{root, col}, Verdict: "FIT", AssessRef: col.AssessRef, BindingHash: col.BindingHash, ExpiresAt: time.Now().UTC().Add(10 * time.Minute), Evidence: []json.RawMessage{json.RawMessage("{}")}}
}

type termTrace struct {
	stage  string
	events []string
}

// Cross every reachable checkpoint with every event, alone and followed by
// another. The second event rotates with the stage, so every ordered pair
// (including repeats) runs at two checkpoints and every checkpoint meets every
// event in both places. OUF_TEST_CSV_FULL=1 runs all pairs at all checkpoints.
// TestCSVLiveTransitionMatrix covers every stage and event of the machine.
// The simulated owners keep their admissions across restarts.
// Expiry and succession affect only a live card, never a decided one.
func TestCSVLiveExternalEvents(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	events := []string{"pin", "catalog", "expiry", "successor", "practice", "lost", "restart"}
	for s, stage := range []string{"PIN", "ASSESS", "CONTEXT", "ADOPT", "VALIDATE", "ADD", "CHECK", "REMOVE", "SUBMIT", "RESUBMIT", "REVIEW", "READY", "CHANGE", "HELD"} {
		for n, first := range events {
			for m, second := range append([]string{""}, events...) {
				if second != "" && (n+s)%len(events) != m-1 && os.Getenv("OUF_TEST_CSV_FULL") == "" {
					continue
				}
				trace := termTrace{stage, []string{first}}
				if second != "" {
					trace.events = append(trace.events, second)
				}
				runCSVLive(t, trace)
			}
		}
	}
}

func TestCSVLiveRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	runCSVLive(t, termTrace{})
}

func TestCSVLiveCommandLoss(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	for _, stage := range []string{"ADOPT", "VALIDATE", "ADD", "REMOVE", "SUBMIT", "RESUBMIT"} {
		for _, events := range [][]string{{"before"}, {"after"}, {"before", "after"}, {"before", "before"}} {
			runCSVLive(t, termTrace{stage, events})
		}
	}
}

func runCSVLive(t *testing.T, trace termTrace) {
	active := map[string]PublishedMatch{}
	var catalog RowCatalog
	domains := []string{"Collegata", "AssessDue409", "ScadutaPoiBlocked", "GroupOverlap", "Innesto", "Sismogramma", "Chiave", "Ordinaria", "Parziale", "ParzialeConResiduo", "Rifiuto", "Pubblicata", "Conflitto", "Piano", "Scaduta", "Rinnovata", "Bloccata", "Avviso", "Alternativa", "Rimosso", "Concorrente", "INCOMPATIBLE", "INSUFFICIENT_EVIDENCE", "ACTIVE", "UNDER_REVIEW"}
	generated := trace.stage != ""
	if generated {
		switch trace.stage {
		case "REMOVE":
			domains = []string{"Rimosso"}
		case "CHANGE", "RESUBMIT":
			domains = []string{"Scaduta"}
		default:
			domains = []string{"Generata"}
		}
	}
	for _, domain := range domains {
		name := domain
		if generated {
			name = trace.stage + "/" + strings.Join(trace.events, "-")
		}
		t.Run(name, func(t *testing.T) {
			partial := domain == "Parziale" || domain == "ParzialeConResiduo"
			d, items, snap, i, ctx := interactiveCSV(t)
			_, _, reading := csvFixture(t)
			// Every step signs the whole manifest. Keep what these owners serve.
			snap.Capabilities = slices.DeleteFunc(snap.Capabilities, func(c manifest.Capability) bool {
				return !strings.HasPrefix(c.CapabilityID, "ouf.semantic.") && !strings.HasPrefix(c.CapabilityID, "ouf.managed-source.") && !strings.HasPrefix(c.CapabilityID, "ouf.onboarding.")
			})
			snap.NextErrors, snap.NextPolicies = nil, nil
			i.Scopes = append(i.Scopes, csvOpen, csvRead, csvReview, "ouf.semantic.consultation.read", "ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare")
			d.Start.Authority = BatchAuthorityBinding(i)
			d.Start.ID = Digest(domain)
			d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, d.Start.ID, time.Now())
			ctx = WithBatchMandateGateway(ctx, tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}})
			d.AnalysisID = d.Start.ID
			// Retain the canonical source shape but vary the complete CSV
			// projection, observed header and file identity between domains.
			src := previewObject(d.Start.CSV.Source)
			projection, sourceObserved := src["projection"].(csvObject), src["observed"].(csvObject)
			for n, field := range []string{"sigla", "misura", "nota"} {
				name := field + domain
				for _, section := range []csvObject{projection, sourceObserved} {
					columns := section["columns"].(csvObject)
					columns[name] = columns[items[n].Name]
					delete(columns, items[n].Name)
				}
				projection["header"].([]any)[n] = name
				items[n].Name = name
			}
			reading.Key = []string{items[0].Name}
			reading.Grain = "Una riga per " + domain
			d.Start.CSV.Pin.FileHash = "sha256:" + Digest(domain+"-file")
			sourceObserved["fileHash"] = d.Start.CSV.Pin.FileHash
			src["schemaHash"], _ = rowHash(csvObject{"schemaVersion": src["schemaVersion"], "projection": projection})
			d.Start.CSV.Pin.ProfileHash, _ = rowHash(src)
			d.Start.CSV.Source, _ = json.Marshal(src)
			d.Start.CSV.Pin.AccessPolicyRef = testPolicy
			pin := d.Start.CSV.Pin
			if catalog.Hash == "" {
				catalog = pin.Catalog
			}
			pin.Catalog = catalog
			d.Start.CSV.Pin = pin
			d.CatalogHash = d.Start.CSV.catalog()
			root := "urn:specimen:" + domain
			props := []string{root + ":sigla", root + ":misura"}
			publish := func(id string) {
				active[id] = PublishedMatch{SemanticID: id, SemanticVersion: "1.0.0", RevisionID: uuid.NewString(), PublicationSetID: catalog.PublicationSetID}
			}
			if len(active) == 0 {
				publish("urn:specimen:Base")
			}
			if domain == "Chiave" || domain == "Ordinaria" || domain == "Rifiuto" {
				publish(root)
				publish(props[map[string]int{"Chiave": 1, "Ordinaria": 0, "Rifiuto": 0}[domain]])
			}
			if generated || domain == "GroupOverlap" || domain == "Rimosso" || domain == "ScadutaPoiBlocked" {
				publish(root)
				publish(props[0])
			}
			if domain == "Pubblicata" || domain == "INCOMPATIBLE" || domain == "INSUFFICIENT_EVIDENCE" {
				publish(root)
				publish(props[0])
				publish(props[1])
			}
			cl := TableClassCandidate{ClassRef: root, Definition: json.RawMessage(`{"text":"Un oggetto di prova."}`), Published: json.RawMessage("null")}
			if p, ok := active[root]; ok {
				cl.Publication = &p
				cl.Published = publicationJSON(p)
			}
			d.RowClass = TableRowClass{ClassRef: root, Candidates: []TableClassCandidate{cl}, State: "SELECT"}
			bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(bridge.decision)
			if domain == "Parziale" {
				publicPin := previewObject(wire255(pin))
				publicFixture(publicPin, src)
				pin = CSVPin{}
				json.Unmarshal(wire255(publicPin), &pin)
				d.ConfirmedKey = reading.Key
				d.Start.Profile.SchemaHash = pin.Unit.SchemaHash
				d.Start.CSV.Source = wire255(src)
				d.Start.CSV.Pin = pin
				sum, _ := snap.Checksum()
				open := Coordinator{Manifest: snap, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
				bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
					switch {
					case r.CapabilityID == csvOpen:
						return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": 1, "state": "DRAFT", "next": practiceDone("ROW_DRAFT_OPEN", "Pratica aperta. Avvia la verifica della tabella.")}), nil
					case r.RowOperation == orchestration.RowPin:
						return liveResponse(pin), nil
					case r.RowOperation == orchestration.RowSource:
						return liveResponse(d.Start.CSV.Source), nil
					case r.CapabilityID == csvRead && r.RowOperation == 0:
						return liveResponse(openedPractice(csvObject{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "profileHash": pin.ProfileHash})), nil
					case r.CapabilityID == "ouf.managed-source.preview":
						u := pin.Unit
						return liveResponse(csvObject{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "headerConfirmed": true, "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": csvObject{"assetId": pin.AssetID}, "unitRef": u.UnitRef, "profileId": u.ProfileID, "profileVersion": u.Version, "schemaHash": u.SchemaHash, "offset": 0, "columnCount": 3, "hasMore": true, "nextOffset": 1, "columns": []csvObject{{"ordinal": 0, "name": items[0].Name}}}), nil
					}
					t.Fatal("unexpected opening", r.CapabilityID)
					return orchestration.GatewayResponse{}, ErrScope
				}
				opened, err := open.openCSV(ctx, i, BatchIDForVersion(IdentityScope(i), d.Start.Profile, d.Start.Epoch, 1), d.Start.Profile, d.Start.Epoch, sum, "")
				if err != nil {
					t.Fatal("opening", err)
				}
				d.Start.CSV = opened
				raw, _ := json.Marshal(opened)
				d.Start.CSV = nil
				if json.Unmarshal(raw, &d.Start.CSV) != nil {
					t.Fatal("restart after opening")
				}
			}
			for n, prop := range props {
				option := TableWorkOption{TermRef: prop, RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
				if p, ok := active[prop]; ok {
					option = TableWorkOption{TermRef: prop, Publication: &p}
				}
				raw, _ := json.Marshal(liveAssessment(root, prop, active))
				res := tableAssessResult(TableWork{ClassRef: root, Start: d.Start, CatalogHash: d.CatalogHash}, TableWorkItem{Ordinal: n, State: TableWorkState{Options: []TableWorkOption{option}}}, raw, time.Now())
				if res.BlockCode != "" {
					t.Fatal(res.BlockCode)
				}
				if (partial || domain == "Alternativa") && n == 1 {
					other := TableWorkOption{TermRef: root + ":lettura", RequestID: option.RequestID, CandidateID: uuid.NewString()}
					res.State.Options = []TableWorkOption{other}
					raw, _ = json.Marshal(liveAssessment(root, other.TermRef, active))
					res = tableAssessResult(TableWork{ClassRef: root, Start: d.Start, CatalogHash: d.CatalogHash}, TableWorkItem{Ordinal: n, State: res.State}, raw, time.Now())
					if res.BlockCode != "" || len(res.Disposition.Alternatives) != 1 {
						t.Fatal("missing alternative", res.BlockCode)
					}
				}
				option.Meaning = &CSVMeaningText{Label: items[n].Name}
				res.State.Sources = []TableWorkOption{option}
				for _, alt := range res.Disposition.Alternatives {
					res.State.Sources = append(res.State.Sources, TableWorkOption{TermRef: alt.TermRef, RequestID: alt.Origin.RequestID, CandidateID: alt.Origin.CandidateID, Meaning: &CSVMeaningText{Label: "Altra proprietà"}})
				}
				items[n].Search = res.State
				items[n].Disposition = matchingLabel(t, d, items[n].Name, res.Disposition, res.State.Sources)
				items[n].InvalidCount = new(int64)
			}
			items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Nota tecnica di esportazione"}
			if domain == "Collegata" {
				// The property was found, but only on the class of the row.
				found := *items[1].Disposition.Preferred
				found.Verdict, found.Terms = "INCOMPATIBLE", nil
				items[1].Search.Assessments = []TableCandidate{found}
				items[1].Disposition = TableDisposition{Kind: "OPEN", ReasonCode: "NO_FIT_CANDIDATE", Alternatives: items[1].Search.Assessments}
				reading.Nodes = json.RawMessage(`[{"id":"parte","parent":"record","portion":"","reason":"Una parte.","evidenceRefs":["file"],"path":[{"propertyIri":"` + root + `:link","classIri":"` + root + `:Parte","direction":"FORWARD","key":[],"optionalKey":false}]}]`)
				reading.Fields = map[string]CSVField{items[1].Name: {Node: "parte"}}
			}
			if domain == "Ordinaria" {
				items[0].Search = TableWorkState{Intent: "descrizione", Attempts: 2, Reformulations: 1}.onCSVCatalog(d.Start.CSV.Pin)
				items[0].Search.SearchedIntents = []string{"descrizione"}
				items[0].Search.PublishedSearch = true
			}
			store := &liveStore{draft: d, items: items}
			cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: reading}
			batch := uuid.NewString()
			limit := 100
			if domain == "Sismogramma" || domain == "ParzialeConResiduo" {
				limit = 2
			}
			if domain == "Piano" {
				cmd.Reading.Key = nil
				cmd.Reading.Groups = []CSVGroup{{ID: "all", Action: "INCLUDE", When: []CSVCondition{}, ClassIRI: root + ":Gruppo", Key: reading.Key, Scope: "LOT", Reason: reading.Reason}}
			}
			conflicts := 0
			var residual []CSVTermUse
			end := time.Now().UTC().Add(time.Hour)
			rest := uuid.NewString()
			removed := 0
			var collection, card []CSVTermUse
			if domain == "Rimosso" {
				// Reload after a rejected LINK in the first card. Its terminal
				// property still belongs to the collecting tail.
				link := CSVTermUse{CSVTerm: CSVTerm{SemanticID: root + ":link", Role: "LINK", ArtifactType: "PROPERTY"}, Ordinal: 1, Outcome: "REJECTED", RevisionID: uuid.NewString(), Version: "1"}
				col := CSVTermUse{CSVTerm: items[1].Disposition.Preferred.Terms[1], Ordinal: 1, RevisionID: uuid.NewString(), Version: "1"}
				residual = []CSVTermUse{col}
				store.draft.Terms = &CSVTerms{Stage: "CHANGE", Reason: "CSV_TERMS_REJECTED", Pin: &pin, RowClass: root, Started: time.Now().UTC(), Command: CSVCommand{CommandKey: uuid.NewString(), ExpectedRevision: d.Revision, Reading: reading}, BatchNumber: 1, RemainingBatchID: rest, Remaining: 1, Limit: limit, Missing: []CSVTermUse{link, col}, Index: 1}
				store.draft.Terms.Intent = store.draft.Terms.Command.intentHash(pin, true)
				store.draft.Revision++
				cmd.ExpectedRevision = store.draft.Revision
				items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "misura non pertinente"}
			}
			var firstDecision csvObject
			receipts := map[string]TableAssessment{}
			expired := false
			get404 := false
			var validated csvObject
			submits, proposals, adopts, adds := 0, 0, 0, 0
			approved := domain == "Pubblicata" || domain == "Rimosso"
			delayed := false
			paused := false
			pins := 0
			changedBeforeSend := false
			var initial time.Time
			ownerVersion := int(d.Start.CSV.PracticeVersion)
			var corrected TableDisposition
			if domain == "GroupOverlap" {
				corrected = items[1].Disposition
				items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "misura non pertinente"}
				approved = true
			}
			if domain == "Bloccata" {
				ownerVersion += 2
				store.rev = &CSVRevision{CommandKey: uuid.NewString(), Revision: 1, Serial: 4, OwnerVersion: int64(ownerVersion), State: "BLOCKED", Delivery: CSVReceived, BasisHash: "sha256:" + Digest(domain), Started: time.Now().UTC(), Reading: &reading}
			}
			var inFlight bool
			var renewals, stalePins int
			var oldBatch string
			var expiredAt time.Time
			repinned := false
			var receipt json.RawMessage
			var verified csvObject
			lost := map[string]bool{}
			saved := map[string]json.RawMessage{}
			next := practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")
			assessmentReplay := false
			pending := map[string]PublishedMatch{}
			var armed, exhausted bool
			var observed, lastFault, cycle int
			var event, manifested string
			var timeout *orchestration.GatewayRequest
			var latest csvObject
			var ownerRevision int64
			var ownerBasis string
			practiceState := "PINNED"
			effects := map[string]bool{}
			// An event is consumed only by the owner operation that can
			// expose it. The next event cannot fire in this same CSVStep.
			manifestEvent := func(name string) {
				if event != name || manifested != "" {
					t.Fatal("unexpected observation", name, event)
				}
				manifested = name
				event = ""
			}
			var decisions = map[string]csvObject{}
			var mutations = map[string]string{}
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(r.Arguments)
				j := store.draft.Terms
				// An expired receipt is renewed on its own, without leaving ADOPT.
				assessing := r.CapabilityID == "ouf.semantic.discovery.assess"
				if generated && !assessing && j != nil && !j.Effect.Sent && (j.Stage == "ADOPT" || j.Stage == "SUBMIT" || j.Stage == "RESUBMIT" || j.Stage == "ADD" || j.Stage == "REMOVE" || j.Stage == "VALIDATE") && r.RowOperation == 0 && r.CapabilityID != csvRead {
					if trace.stage == "HELD" && !exhausted && j.Stage == "ADOPT" {
						exhausted = true
						return semanticProblem(429, "RATE_LIMITED"), nil
					}
					if timeout != nil && timeout.CapabilityID == r.CapabilityID {
						if timeout.IdempotencyKey != r.IdempotencyKey || timeout.RequestHash != r.RequestHash || timeout.AttemptID == r.AttemptID || !bytes.Equal(timeout.Arguments, r.Arguments) || !bytes.Equal(timeout.TableContext, r.TableContext) {
							t.Fatal("changed retry")
						}
						timeout = nil
					}
					if event == "before" || event == "lost" && (j.Stage == "SUBMIT" || j.Stage == "RESUBMIT") {
						manifestEvent(event)
						timeout = &r
						return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
					}
					scope := j.Stage + fmt.Sprint(cycle)
					if j.Stage == "RESUBMIT" {
						scope += j.ExpiredID
					}
					if prev := mutations[scope]; prev != "" || effects[r.IdempotencyKey] {
						t.Fatal("duplicate effect", scope)
					}
					mutations[scope] = r.IdempotencyKey
					effects[r.IdempotencyKey] = true
				}
				reply := func(v any) (orchestration.GatewayResponse, error) {
					raw, _ := json.Marshal(v)
					if j != nil && !j.Effect.Sent && (j.Stage == "ADOPT" || j.Stage == "VALIDATE") {
						saved[j.Stage] = raw
					}
					return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
				}
				switch r.RowOperation {
				case orchestration.RowPin:
					pins++
					if event == "pin" || event == "catalog" {
						pin.Version++
						ownerVersion++
						practiceState = "STALE"
						if event == "catalog" {
							catalog.PublicationSetID = uuid.NewString()
							catalog.Hash = "sha256:" + Digest(pin.Version)
							pin.Catalog = catalog
							for id, p := range active {
								p.PublicationSetID = catalog.PublicationSetID
								active[id] = p
							}
						}
						manifestEvent(event)
					}
					if inFlight {
						if stalePins == 0 || domain == "AssessDue409" && stalePins < 2 || domain == "Conflitto" && stalePins < conflicts {
							stalePins++
							return semanticProblem(409, "ROW_STALE_VERSION"), nil
						}
						inFlight = false
						pin.Version++
						pin.Catalog = catalog
						ownerVersion++
					}
					if approved && domain == "Chiave" && !delayed {
						delayed = true
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "90", Problem: &orchestration.Problem{Status: 503, Code: "SERVICE_UNAVAILABLE"}}, nil
					}
					return reply(pin)
				case orchestration.RowRead:
					if verified == nil {
						t.Fatal("missing verification receipt")
					}
					return reply(verified)
				case orchestration.RowPropose:
					proposals++
					if generated {
						if store.rev.Revision != ownerRevision+1 || (previewObject(store.rev.Basis)["plan"].(csvObject)["change"] != nil) != (practiceState == "CHANGES_REQUESTED") {
							t.Fatal("owner revision or CHANGE_NOT_REQUESTED")
						}
						ownerRevision, ownerBasis, practiceState = store.rev.Revision, store.rev.BasisHash, "VERIFYING"
					}
					var model struct{ Plan ownerPlan }
					if json.Unmarshal(store.rev.Basis, &model) != nil {
						t.Fatal("basis")
					}
					required, err := model.Plan.required(pin.Catalog.PublicationSetID)
					if err != nil {
						t.Fatal(err)
					}
					if status, _ := termsReply(pin, required, active); status != 200 {
						t.Fatal("Onboarding would get SEM_TERM_NOT_IN_RELEASE")
					}
					if !approved || fmt.Sprint(args["expectedVersion"]) != fmt.Sprint(ownerVersion) {
						t.Fatalf("bad proposal %v", args["expectedVersion"])
					}
					if domain == "GroupOverlap" && proposals == 1 {
						return semanticProblem(422, "GROUP_OVERLAP"), nil
					}
					ownerVersion++
					verified = nil
					return reply(csvObject{"practiceRef": pin.PracticeRef, "state": "VERIFYING", "version": ownerVersion, "next": practiceDone("ROW_MODEL_RECORDED", "Rileggi lo stato della pratica.")})
				}
				if r.CapabilityID == csvRead {
					view := csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": ownerVersion, "lockVersion": ownerVersion, "state": "STALE", "next": next}
					view["revision"] = 0
					if store.rev != nil && (store.rev.State == "BLOCKED" || store.rev.State == "STALE") {
						view["revision"], view["basisHash"] = store.rev.Revision, store.rev.BasisHash
					}
					if pin.Version == 1 {
						view["state"] = "PINNED"
						if store.rev != nil && store.rev.State == "BLOCKED" {
							view["state"] = "BLOCKED"
						}
					}
					if generated {
						if event == "practice" {
							ownerVersion++
							practiceState = "STALE"
							manifestEvent(event)
						}
						view["state"], view["version"], view["lockVersion"], view["revision"] = practiceState, ownerVersion, ownerVersion, ownerRevision
						if ownerRevision > 0 {
							view["basisHash"] = ownerBasis
						}
					}
					if store.rev != nil && store.rev.State == "VERIFYING" {
						if verified == nil {
							ownerVersion++
							pass := (!generated || observed == len(trace.events)) && (domain != "ScadutaPoiBlocked" || proposals != 1)
							verified = previewObject(csvReply(t, store.draft.Start, *store.rev, pass))
							if pin.public() {
								model := verified["model"].(csvObject)
								verified["model"] = csvObject{"contract": rowV2, "analysisId": model["analysisId"], "revision": model["revision"], "result": csvObject{"status": verified["state"], "binding": csvObject{"basisHash": store.rev.BasisHash, "profileHash": pin.ProfileHash}}}
							}
							verified["next"] = practiceDone("ROW_MODEL_RECORDED", "Verifica della tabella.")
							verified["version"] = ownerVersion
						}
						practiceState = "VERIFIED"
						if verified["state"] == "BLOCKED" {
							practiceState = "BLOCKED"
							view["rules"] = verified["model"].(csvObject)["result"].(csvObject)["rules"]
						}
						view["state"], view["version"], view["lockVersion"] = practiceState, ownerVersion, ownerVersion
						view["receiptRef"], view["configurationHash"] = verified["verifiedReceiptRef"], "sha256:"+Digest(verified["model"])
					}
					if store.rev != nil && (store.rev.State == "PASS" || store.rev.State == "VERIFYING") {
						view["revision"] = store.rev.Revision
						view["basisHash"] = store.rev.BasisHash
					}
					return reply(view)
				}
				if args["semanticId"] != nil {
					id := args["semanticId"].(string)
					if domain == "Ordinaria" && !changedBeforeSend && store.rev != nil && store.rev.State == CSVPrepared {
						changedBeforeSend = true
						ownerVersion++
						catalog.PublicationSetID = uuid.NewString()
						catalog.Hash = "sha256:" + Digest("pre-dispatch")
						pin.Version++
						pin.Catalog = catalog
						for id, v := range active {
							v.PublicationSetID = catalog.PublicationSetID
							active[id] = v
						}
					}
					if args["publicationSetId"] != catalog.PublicationSetID || args["revisionId"] != active[id].RevisionID || active[id].SemanticID != id {
						get404 = true
						return semanticProblem(404, "SEMANTIC_REFERENCE_NOT_FOUND"), nil
					}
					typ := "PROPERTY"
					if id == root || id == root+":Parte" {
						typ = "CLASS"
					}
					v := previewObject(publicationJSON(active[id]))
					v["artifactType"], v["status"] = typ, "ACTIVE"
					if !r.CSVPublication {
						return reply(testCSVTermDetail(active[id], typ, "Definizione di prova"))
					}
					return reply(v)
				}
				if j == nil {
					t.Fatal("unexpected", r.CapabilityID)
				}
				var body csvObject
				if j.Effect.Sent {
					if r.CapabilityID != "ouf.semantic.proposal.read" {
						t.Fatal("command replay instead of receipt")
					}
					if j.Stage == "ADOPT" || j.Stage == "VALIDATE" {
						if args["commandKey"] != j.Effect.CommandKey {
							t.Fatal("wrong receipt key")
						}
						if timeout != nil {
							return semanticProblem(404, "PROPOSAL_RECEIPT_NOT_FOUND"), nil
						}
						return reply(receiptObservation(j.Stage, receipt, validated))
					}
					switch j.Stage {
					case "REMOVE":
						if timeout != nil && args["reviewBatchId"] == rest {
							return reply(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, residual, "", 0, limit, "", 0))
						}
						if args["reviewBatchId"] != rest || removed != 1 || len(residual) != 0 {
							t.Fatal("not reading the removed collection")
						}
						return reply(reviewPage(d.AnalysisID, rest, "DISCARDED", "", end, nil, "", 0, limit, "", 0))
					case "RESUBMIT":
						if generated && timeout != nil {
							return reply(firstDecision)
						}
						if args["reviewBatchId"] != oldBatch || !generated && renewals != 1 {
							t.Fatal("missing parent read")
						}
						return reply(reviewPage(d.AnalysisID, oldBatch, "EXPIRED", "", expiredAt, card, "", 0, limit, "", 0, batch))
					case "ADD":
						if args["reviewContextRef"] != d.AnalysisID {
							t.Fatal("missing context")
						}
						if timeout != nil && len(collection) == 0 {
							return reply(reviewPage(d.AnalysisID, "", "NONE", "", end, nil, "", 0, limit, "", 0))
						}
						return reply(reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, collection, "", 0, limit, "", 0))
					case "SUBMIT":
						if generated && timeout != nil {
							return reply(reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, collection, "", 0, limit, "", 0))
						}
						if args["reviewBatchId"] != batch {
							t.Fatal("wrong submitted batch")
						}
						return reply(reviewPage(d.AnalysisID, batch, "UNDER_REVIEW", "", end, card, "", 0, limit, rest, len(collection)))
					default:
						t.Fatal("unexpected reconciliation")
					}
				}
				stage, ordinal := j.Stage, j.Index
				if assessing && j.RenewProof {
					stage, ordinal = "ASSESS", j.Missing[j.Index].Ordinal
				}
				switch stage {
				case "CONTEXT":
					if args["reviewBatchId"] != nil && args["reviewBatchId"] != oldBatch {
						t.Fatal("foreign parent")
					}
					if args["reviewBatchId"] != nil {
						return reply(firstDecision)
					}
					if len(collection) > 0 && (generated || domain == "Conflitto") {
						return reply(reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, collection, "", 0, limit, "", 0))
					}
					if len(residual) > 0 {
						return reply(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, residual, "", 0, limit, "", 0))
					}
					if generated && latest != nil {
						return reply(latest)
					}
					if firstDecision != nil {
						return reply(firstDecision)
					}
					return reply(reviewPage(d.AnalysisID, "", "NONE", "", end, nil, "", 0, limit, "", 0))
				case "ADOPT":
					if domain == "Conflitto" && conflicts < 3 && adds == 1 {
						conflicts++
						inFlight = true
						catalog.Hash = "sha256:" + Digest(conflicts)
						catalog.PublicationSetID = uuid.NewString()
						for id, p := range active {
							p.PublicationSetID = catalog.PublicationSetID
							active[id] = p
						}
						return semanticProblem(409, "SEM_ASSESS_BINDING_STALE"), nil
					}
					adopts++
					term := j.Missing[j.Index]
					candidate := items[term.Ordinal].Disposition.Preferred
					if linked, ok := j.Linked[term.Ordinal]; ok {
						candidate = &linked
					}
					req, cid := candidate.Origin.RequestID, candidate.Origin.CandidateID
					if term.Role != "COLUMN" {
						req, cid = uuid.NewString(), uuid.NewString()
					}
					if args["assessRef"] != term.AssessRef || args["commandKey"] != r.IdempotencyKey {
						t.Fatal("binding")
					}
					p := PublishedMatch{SemanticID: term.SemanticID, RevisionID: uuid.NewString(), SemanticVersion: "1.0.0"}
					if domain == "ACTIVE" || domain == "UNDER_REVIEW" {
						v := commandReceipt(csvObject{"requestId": req, "candidateId": cid, "artifactId": uuid.NewString(), "revisionId": p.RevisionID, "semanticVersion": p.SemanticVersion, "semanticId": p.SemanticID, "targetOrdinal": term.Ordinal, "bindingHash": term.BindingHash, "assessRef": term.AssessRef, "expectedRowVersion": 0, "status": domain})
						if domain == "ACTIVE" {
							v["origin"], v["publicationSetId"] = "PUBLISHED", catalog.PublicationSetID
						} else {
							v["origin"], v["challengeId"], v["challengeStatus"] = "DISCOVERY", uuid.NewString(), "OPEN"
						}
						return reply(v)
					}
					pending[p.SemanticID] = p
					return reply(commandReceipt(csvObject{"requestId": req, "candidateId": cid, "artifactId": uuid.NewString(), "revisionId": p.RevisionID, "semanticVersion": p.SemanticVersion, "semanticId": p.SemanticID, "origin": "DISCOVERY", "status": "DRAFT", "targetOrdinal": term.Ordinal, "bindingHash": term.BindingHash, "assessRef": term.AssessRef, "expectedRowVersion": 0, "provenance": csvObject{"providerId": "ONTOPIA_MIRROR", "canonicalUri": p.SemanticID, "sourceLocation": "urn:ouf:ontopia:checkout:" + Digest(domain) + "/Ontologie/Fixture/v1.0/model.ttl", "publisher": "https://example.test/fixture", "license": nil, "licenseWarning": "licenza mancante", "snapshotId": uuid.NewString(), "rdfSha256": Digest(p.SemanticID), "ontologySha256": Digest(domain)}}))
				case "VALIDATE":
					id := args["revisionId"].(string)
					run := csvCommandKey([]any{"run", id})
					validated = commandReceipt(csvObject{"revision_id": id, "validated_row_version": 0, "status": "PASS", "validation_run_id": run, "issues": []any{}, "error_count": 0, "warning_count": 0, "validator_version": "1", "validated_content_hash": Digest(id), "created_at": time.Now().UTC(), "created_by_subject": i.PrincipalID})
					body = proposalObservation(id, run)
					for k, v := range validated {
						body[k] = v
					}
				case "REMOVE":
					item := args["item"].(csvObject)
					if args["batchAction"] != "REMOVE" || args["reviewContextRef"] != d.AnalysisID || len(item) != 1 || len(residual) != 1 || item["revisionId"] != residual[0].RevisionID || removed > 0 {
						t.Fatal("wrong REMOVE")
					}
					removed++
					residual = nil
					return reply(reviewPage(d.AnalysisID, rest, "DISCARDED", "", end, nil, "", 0, limit, "", 0))
				case "ADD":
					adds++
					row := args["item"].(csvObject)
					term := j.Missing[j.Index]
					if row["revisionId"] != pending[term.SemanticID].RevisionID || row["validationRunId"] != csvCommandKey([]any{"run", term.RevisionID}) {
						t.Fatal("invalid draft reuse")
					}
					collection = append(collection, term)
					body = reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, collection, "", 0, limit, "", 0)
				case "CHECK":
					if j.BatchID == rest && j.Submitted == 0 && adds == 3 {
						return reply(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, residual, "", j.Offset, limit, "", 0))
					}
					body = reviewPage(d.AnalysisID, j.BatchID, "COLLECTING", "", end, collection, "", j.Offset, limit, "", 0)
				case "RESUBMIT":
					if args["batchAction"] != "RESUBMIT" || args["reviewBatchId"] != oldBatch || !generated && renewals > 0 {
						t.Fatal("wrong resubmission")
					}
					renewals++
					batch = uuid.NewString()
					if domain == "Concorrente" {
						return semanticProblem(409, "SEM_REVIEW_BATCH_ALREADY_RESUBMITTED"), nil
					}
					return reply(reviewPage(d.AnalysisID, batch, "UNDER_REVIEW", "", end, card, "", 0, limit, "", 0))
				case "SUBMIT", "REVIEW":
					stop := min(j.Submitted+limit, len(j.Missing))
					if j.Stage == "SUBMIT" {
						card = append([]CSVTermUse(nil), collection[:min(len(collection), limit)]...)
						collection = collection[len(card):]
					}
					terms := card
					if j.Stage == "SUBMIT" {
						submits++
						if args["reviewBatchId"] != j.BatchID {
							t.Fatal("batch")
						}
						return reply(reviewPage(d.AnalysisID, j.BatchID, "UNDER_REVIEW", "", end, terms, "", 0, limit, rest, len(j.Missing)-stop))
					}
					if generated && decisions[j.BatchID] != nil {
						return reply(decisions[j.BatchID])
					}
					if event == "expiry" || event == "successor" || (domain == "ScadutaPoiBlocked" || domain == "Scaduta" || domain == "Rinnovata" || domain == "Alternativa" || domain == "Concorrente") && oldBatch == "" {
						collection = nil
						oldBatch = batch
						expiredAt = time.Now().UTC().Add(-time.Minute)
						firstDecision = reviewPage(d.AnalysisID, batch, "EXPIRED", "", expiredAt, terms, "", 0, limit, "", 0)
						if domain == "Rinnovata" || event == "successor" {
							batch = uuid.NewString()
							firstDecision = reviewPage(d.AnalysisID, oldBatch, "EXPIRED", "", expiredAt, terms, "", 0, limit, "", 0, batch)
							latest = reviewPage(d.AnalysisID, batch, "UNDER_REVIEW", "", end, terms, "", 0, limit, "", 0)
						} else {
							latest = firstDecision
						}
						if generated && (event == "expiry" || event == "successor") {
							manifestEvent(event)
						}
						return reply(firstDecision)
					}
					if generated && oldBatch != "" && j.BatchID == oldBatch {
						return reply(firstDecision)
					}
					if oldBatch != "" && j.BatchID != batch {
						t.Fatal("wrong batch")
					}
					if domain != "Rifiuto" {
						catalog.Hash = "sha256:" + Digest([]any{domain, submits})
						catalog.PublicationSetID = uuid.NewString()
					}
					reject := ""
					for _, term := range terms {
						if (domain == "Rifiuto" || partial) && term.SemanticID == root+":misura" {
							reject = term.RevisionID
							continue
						}
						active[term.SemanticID] = pending[term.SemanticID]
					}
					for k, v := range active {
						v.PublicationSetID = catalog.PublicationSetID
						active[k] = v
					}
					if domain == "Avviso" {
						inFlight = true
					} else if domain != "Rifiuto" {
						pin.Version++
						ownerVersion++
					}
					if !inFlight {
						pin.Catalog = catalog
					}

					approved = reject == "" && stop == len(j.Missing)
					body = reviewPage(d.AnalysisID, j.BatchID, "DECIDED", catalog.PublicationSetID, end, terms, reject, j.Offset, limit, rest, len(j.Missing)-stop)
					decisions[j.BatchID] = body
					latest = body
					practiceState = "STALE"
					if reject != "" {
						firstDecision = body
						residual = append(residual, collection...)
					}
				case "ASSESS":
					if domain == "AssessDue409" && conflicts == 0 {
						conflicts++
						inFlight = true
						catalog.Hash = "sha256:" + Digest(domain)
						catalog.PublicationSetID = uuid.NewString()
						for id, p := range active {
							p.PublicationSetID = catalog.PublicationSetID
							active[id] = p
						}
						return semanticProblem(409, "SEM_ASSESS_BINDING_STALE"), nil
					}
					if domain == "INCOMPATIBLE" || domain == "INSUFFICIENT_EVIDENCE" {
						return reply(csvObject{"verdict": domain, "assessRef": uuid.NewString(), "bindingHash": Digest(domain), "expiresAt": end, "gaps": []string{"DOMAIN"}, "reasonCodes": []string{"DOMAIN_MISMATCH"}})
					}
					key := Digest([]any{i.TenantID, i.PrincipalID, args["analysisId"], args["expectedRevision"], args["target"].(csvObject)["ordinal"], args["candidate"], pin, props[ordinal]})
					if a, ok := receipts[key]; ok {
						if !time.Now().Before(a.ExpiresAt) {
							return semanticProblem(409, "SEM_ASSESS_BINDING_STALE"), nil
						}
						assessmentReplay = true
						return reply(fitResponse(a, r.TableContext))
					}
					a := liveAssessment(root, props[ordinal], active)
					if domain == "Collegata" && ordinal == 1 {
						part := liveAssessment(root+":Parte", root+":link", active)
						part.Terms[0].Role, part.Terms[1].Role = "RANGE_CLASS", "LINK"
						a.Terms = []CSVTerm{a.Terms[0], part.Terms[1], part.Terms[0], a.Terms[1]}
					}
					receipts[key] = a
					return reply(fitResponse(a, r.TableContext))
				default:
					t.Fatal("unexpected stage", j.Stage, r.CapabilityID)
				}
				return reply(body)
			}
			owner := bridge.execute
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				beforePin, beforeVersion := pin, ownerVersion
				response, err := owner(r)
				if !generated || err != nil {
					return response, err
				}
				if manifested != "" && response.Status == 200 {
					// Verify what crossed the gateway, independently of
					// the flag that requested a fault.
					switch manifested {
					case "pin", "catalog":
						if r.RowOperation == orchestration.RowPin {
							var got CSVPin
							if json.Unmarshal(response.Body, &got) != nil || got.Version <= beforePin.Version || manifested == "catalog" && got.Catalog == beforePin.Catalog {
								t.Fatal("unchanged pin")
							}
						}
					case "practice":
						if r.CapabilityID == csvRead && (ownerVersion <= beforeVersion || previewObject(response.Body)["state"] != "STALE") {
							t.Fatal("unchanged practice")
						}
					case "expiry", "successor":
						page := previewObject(response.Body)
						if page["state"] != "EXPIRED" || page["reviewBatchId"] != oldBatch || (manifested == "successor") != (page["successorBatchId"] == batch) || decisions[oldBatch] != nil {
							t.Fatal("not a live card transition")
						}
					}
				}
				if event == "restart" && response.Status == 200 && len(response.Body) > 0 {
					store.interrupt = true
				}
				if (event == "lost" || event == "after" && effects[r.IdempotencyKey]) && response.Status == 200 && len(response.Body) > 0 {
					manifestEvent(event)
					if j := store.draft.Terms; j != nil {
						receipt = saved[j.Stage]
					}
					return semanticProblem(504, "GATEWAY_TIMEOUT"), nil
				}
				return response, err
			}
			const recoveryRounds = 64
			for round := 0; round < 160; round++ {
				if !generated {
					store.restart(t)
				}
				if generated && observed == len(trace.events) && round-lastFault > recoveryRounds {
					t.Fatal("recovery bound exceeded", round)
				}
				if j := store.draft.Terms; domain == "Bloccata" && j != nil && j.Stage == "READY" && (store.rev.State != "STALE" || store.rev.OwnerVersion != int64(ownerVersion)) {
					t.Fatal("unreconciled head")
				}
				if checkpoint := store.draft.Terms; checkpoint != nil && checkpoint.Intent != checkpoint.Command.intentHash(store.draft.Start.CSV.Pin, true) {
					t.Fatal("checkpoint intent changed")
				}
				items = store.items
				c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
				event, manifested = "", ""
				callsBefore := len(bridge.calls)
				if j := store.draft.Terms; generated && j != nil {
					if trace.stage == "HELD" && !exhausted && j.Stage == "ADOPT" {
						j.Attempts = MaxRetryAttempts - 1
					}
					if j.Stage == trace.stage {
						armed = true
					}
					if armed && observed < len(trace.events) {
						event = trace.events[observed]
					}
				}
				before, _ := json.Marshal(store.draft.Terms)
				rev, err := c.CSVStep(ctx, i, store.draft.Start, cmd)
				if errors.Is(err, errLiveCrash) {
					if !store.interrupt || len(bridge.calls) == callsBefore || priorStage(before) == "" || rev.Terms == nil && rev.State != "" {
						t.Fatal("unobserved crash")
					}
					// The owner retains admissions and receipts. MCP loses
					// the response and any in-memory page/assessment updates.
					store.interrupt = false
					var prior CSVTerms
					if json.Unmarshal(before, &prior) != nil {
						t.Fatal("lost prior checkpoint")
					}
					if rev.Terms != nil {
						after := *rev.Terms
						after.Serial = prior.Serial
						if Digest(after) == Digest(prior) {
							t.Fatal("crash lost no work")
						}
					} else if prior.Stage != "READY" {
						t.Fatal("unexpected proposal crash")
					}
					receipt = saved[prior.Stage]
					store.draft.Terms = &prior
					store.restart(t)
					manifestEvent("restart")
					observed++
					lastFault = round
					continue
				}
				if store.interrupt {
					t.Fatal("crash failed to interrupt a checkpoint", priorStage(before), err)
				}
				if err == nil && cmd != nil && rev.Terms != nil {
					prior := Digest(store.draft.Terms)
					calls := len(bridge.calls)
					replayed, e := c.CSVStep(ctx, i, store.draft.Start, cmd)
					if e != nil || replayed.Terms == nil || Digest(store.draft.Terms) != prior || len(bridge.calls) != calls {
						t.Fatal("command replay advanced work", e)
					}
				}
				if generated && err == nil {
					if manifested != "" {
						var prior CSVTerms
						if json.Unmarshal(before, &prior) != nil || len(bridge.calls) == callsBefore || manifested != trace.events[observed] {
							t.Fatal("missing owner event")
						}
						if next := store.draft.Terms; next != nil {
							if next.Serial <= prior.Serial {
								t.Fatal("no checkpoint change", manifested)
							}
							nextCopy := *next
							nextCopy.Serial = prior.Serial
							if Digest(nextCopy) == Digest(prior) {
								t.Fatal("only serial changed", manifested)
							}
						} else if store.rev == nil {
							t.Fatal("lost progress")
						}
						if (manifested == "lost" || manifested == "before" || manifested == "after") && rev.Due.IsZero() && (rev.Terms == nil || !rev.Terms.Effect.Sent) {
							t.Fatal("lost reply did not interrupt work")
						}
						lastFault = round
						observed++
					}
					if rev.State == "HELD" && rev.Terms != nil && rev.Terms.RecoveryKey() != "" && len(rev.Terms.Recoveries) == 0 {
						if !exhausted || rev.Terms.StoppedAt != "ADOPT" {
							t.Fatal("unexpected exhaustion")
						}
						last := bridge.calls[len(bridge.calls)-1]
						if last.CapabilityID != "ouf.semantic.discovery.adopt" || bridge.Attempt(uuid.MustParse(last.AttemptID)).Observation.Status != 429 {
							t.Fatal("no owner refusal")
						}
						bridge.Attempt(uuid.MustParse(last.AttemptID)).Observation.Due = time.Now().Add(-time.Second)
						items[rev.Terms.Missing[rev.Terms.Index].Ordinal].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Minute)
						idle, e := c.CSVStep(ctx, i, store.draft.Start, nil)
						if e != nil || idle.State != "HELD" || idle.Terms.Serial != rev.Terms.Serial {
							t.Fatal("automatic recovery")
						}
						retry := rev.Terms.Command
						retry.CommandKey = rev.Terms.RecoveryKey()
						changed := retry
						changed.Reading.Grain = "altro"
						if _, e := c.CSVStep(ctx, i, store.draft.Start, &changed); e != ErrKeyReuse {
							t.Fatal("changed budget intent", e)
						}
						cmd = &retry
						continue
					}
					if rev.Terms != nil && Digest(rev.Terms.Command.Reading) != Digest(reading) {
						t.Fatal("lost reading")
					}
					if !rev.Due.IsZero() && rev.Terms != nil {
						if !rev.Due.After(time.Now()) {
							t.Fatal("invalid pause")
						}
						// Advance both journal clocks by the same simulated wait.
						if e := &store.draft.Terms.Effect; !e.ResendAt.IsZero() {
							e.ResendAt = e.ResendAt.Add(-time.Until(rev.Due))
						}
						store.draft.Terms.Due = time.Time{}
						last := bridge.Attempt(uuid.MustParse(bridge.calls[len(bridge.calls)-1].AttemptID))
						if last.Observation.Due.After(time.Now()) {
							last.Observation.Due = time.Now().Add(-time.Second)
							if last.AttemptState == "RUNNING" {
								last.AttemptState = "UNKNOWN" // simulate maintenance after lease expiry
							}
						}
					}
				}
				if partial && !lost["ASSESS"] && priorStage(before) == "ASSESS" && err == nil && rev.Terms.Index == 1 {
					lost["ASSESS"] = true
					store.draft.Terms = nil
					if json.Unmarshal(before, &store.draft.Terms) != nil {
						t.Fatal("restore assessment")
					}
					continue
				}
				if stage := priorStage(before); !generated && err == nil && !lost[stage] && (domain == "Innesto" || domain == "Rimosso" && stage == "REMOVE" || domain == "Scaduta" && stage == "RESUBMIT") {
					var prior *CSVTerms
					if json.Unmarshal(before, &prior) != nil {
						t.Fatal("checkpoint")
					}
					if stage == "ADOPT" && prior.Index == len(prior.Missing)-1 || stage == "REMOVE" || stage == "VALIDATE" || stage == "ADD" || stage == "SUBMIT" || stage == "RESUBMIT" {
						// Owner committed, process stopped before the local save.
						lost[stage] = true
						if stage == "ADOPT" {
							items[prior.Missing[prior.Index].Ordinal].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Minute)
						}
						receipt = saved[stage]
						store.draft.Terms = prior
						continue
					}
				}
				cmd = nil
				if (domain == "ACTIVE" || domain == "UNDER_REVIEW") && priorStage(before) == "ADOPT" {
					if err != nil || rev.State != "HELD" || adds+submits+proposals != 0 {
						t.Fatal("unbound publication or review", err, rev.State)
					}
					return
				}
				if (domain == "INCOMPATIBLE" || domain == "INSUFFICIENT_EVIDENCE") && priorStage(before) == "ASSESS" {
					if err != nil || rev.Terms.Stage != "CHANGE" || rev.Terms.Reason != "NO_FIT_CANDIDATE" || proposals != 0 {
						t.Fatal("invalid FIT", err)
					}
					return
				}
				if err != nil || rev.State == "HELD" {
					t.Fatalf("domain %s: %v %v prior %s", domain, err, rev.Reasons, priorStage(before))
				}
				if !generated && rev.Terms != nil && (domain == "Innesto" && rev.Terms.Stage == "SUBMIT" || domain == "Scaduta" && rev.Terms.Stage == "RESUBMIT") && rev.Terms.Effect.Sent && !rev.Due.IsZero() {
					// The saved SUBMIT includes Semantic's five-second poll floor.
					if rev.Attempts != 1 || !rev.Due.After(time.Now()) {
						t.Fatal("lost poll clock")
					}
					store.draft.Terms.Due = time.Time{}
				}
				if rev.Terms != nil && rev.Terms.Stage == "CHANGE" {
					if domain == "Collegata" && rev.Terms.Reason == CSVMeaningLookup {
						cmd = store.confirmOffers(t, 1)
						if cmd == nil {
							t.Fatal("missing linked offer")
						}
						continue
					}
					if domain == "ScadutaPoiBlocked" && rev.Terms.Reason == "CSV_TERMS_EXPIRED" {
						items[1].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "misura non pertinente"}
						approved = true
						store.draft.Revision++
						cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
						continue
					}
					if (generated || domain == "Scaduta" || domain == "Concorrente" || domain == "Alternativa") && rev.Terms.Reason == "CSV_TERMS_EXPIRED" {
						if domain == "Alternativa" {
							choice := items[1].Disposition.Alternatives[0]
							sel, ok := rev.Terms.SelectFIT(items[1].Search, 1, choice.AssessRef, time.Now())
							if !ok {
								t.Fatal("unavailable alternative")
							}
							items[1].Disposition = sel
							props[1] = choice.TermRef
							store.draft.Revision++
							batch = uuid.NewString()
						}
						cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
						continue
					}
					if domain == "Piano" {
						if rev.Terms.Reason != "CSV_TERM_PROOF_REQUIRED" || priorStage(before) != "" {
							t.Fatal("plan correction ignored", rev.Terms.Reason)
						}
						option := store.draft.CSVCorrection(items, nil).Terms.PlanOption
						if option == nil || option.Groups[0].ClassIRI != root || store.draft.Terms.Command.Reading.Groups[0].ClassIRI == root {
							t.Fatal("missing or destructive plan correction")
						}
						cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: rev.Terms.Command.CommandKey, Reading: *option}
						if _, e := c.CSVStep(ctx, i, store.draft.Start, cmd); e != ErrKeyReuse {
							t.Fatal("plan key reuse", e)
						}
						cmd.CommandKey = uuid.NewString()
						stale := *cmd
						stale.ExpectedRevision--
						if _, e := c.CSVStep(ctx, i, store.draft.Start, &stale); e != ErrConflict {
							t.Fatal("stale revision", e)
						}
						continue
					}
					if firstDecision == nil || proposals != 0 || submits != 1 || rev.Terms.Index != 1 {
						t.Fatal("wrong rejection", rev.Terms.Index, rev.Reasons)
					}
					if domain == "Rifiuto" {
						if len(rev.Terms.Missing) != 1 || rev.Terms.Missing[0].Outcome != "REJECTED" || pin.Version != 1 {
							t.Fatal("not a full refusal")
						}
						return
					}
					// The human selects a different FIT for the rejected property.
					rejected := &items[rev.Terms.Index]
					choice := rejected.Disposition.Alternatives[0]
					if choice.AssessRef != rejected.Search.Assessments[1].AssessRef || choice.Verdict != "FIT" || !time.Now().Before(choice.ExpiresAt) {
						t.Fatal("unavailable alternative")
					}
					props[1] = choice.TermRef
					selection, ok := rev.Terms.SelectFIT(rejected.Search, rejected.Ordinal, choice.AssessRef, time.Now())
					if !ok || selection.Preferred.TermRef != choice.TermRef {
						t.Fatal("unexecutable FIT")
					}
					rejected.Disposition = selection
					store.draft.Revision++
					cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
					batch = rest
					continue
				}
				if rev.Terms != nil && rev.Terms.Stage == "READY" && (partial || domain == "Pubblicata") && !expired {
					expired = true
					for k, a := range receipts {
						a.ExpiresAt = time.Now().Add(-time.Minute)
						receipts[k] = a
					}
					items[0].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Minute)
				}
				if inFlight && stalePins > 0 && (priorStage(before) == "PIN" || domain == "AssessDue409") {
					wantAttempts := stalePins
					if domain == "Conflitto" || domain == "AssessDue409" {
						wantAttempts += conflicts
					}
					if rev.Terms.Stage != "PIN" || rev.Attempts != wantAttempts || !rev.Due.After(time.Now()) {
						t.Fatal("not paused")
					}
					store.restart(t)
					count := pins
					if r, e := c.CSVStep(ctx, i, store.draft.Start, nil); e != nil || !r.Due.Equal(rev.Due) || pins != count {
						t.Fatal("early pin retry")
					}
					store.draft.Terms.Due = time.Time{}
				}
				if (domain == "Conflitto" || domain == "AssessDue409") && rev.Terms != nil && rev.Terms.Stage == "PIN" && !store.draft.Terms.Due.IsZero() {
					if rev.Attempts == 0 || !rev.Due.After(time.Now()) {
						t.Fatal("il conflitto deve spendere un tentativo e rinviare la lettura")
					}
					store.restart(t)
					store.draft.Terms.Due = time.Time{}
				}
				if delayed && !paused {
					if rev.Terms == nil || rev.Attempts != 1 || time.Until(rev.Due) < 85*time.Second {
						t.Fatal("Retry-After", rev.Attempts, rev.Due)
					}
					beforePins := pins
					resumed, err := c.CSVStep(ctx, i, store.draft.Start, nil)
					if err != nil || !resumed.Due.Equal(rev.Due) || beforePins != pins {
						t.Fatal("premature retry", err)
					}
					store.draft.Terms.Due = time.Time{}
					paused = true
				}
				if initial.IsZero() {
					initial = rev.Started
				}
				if !initial.Equal(rev.Started) {
					t.Fatal("budget restarted")
				}
				if domain == "GroupOverlap" && rev.State == CSVRefused && proposals == 1 {
					if rev.Delivery != DeliveryRefused || rev.NextRevision() != 1 {
						t.Fatal("unproven refusal")
					}
					items[1].Disposition = corrected
					store.draft.Revision++
					cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
					continue
				}
				if generated && rev.State == "BLOCKED" && observed < len(trace.events) {
					// A completed card cannot expire. A BLOCKED verification
					// permits a new choice and hence another live card.
					cycle++
					if cycle > 2 {
						t.Fatal("event never manifested", event)
					}
					if practiceState != "BLOCKED" || rev.OwnerVersion != int64(ownerVersion) {
						t.Fatal("missing owner block")
					}
					props[1] = fmt.Sprintf("%s:altra%d", root, cycle)
					opt := TableWorkOption{TermRef: props[1], RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
					raw, _ := json.Marshal(liveAssessment(root, props[1], active))
					item := tableAssessResult(TableWork{ClassRef: root, Start: store.draft.Start, CatalogHash: store.draft.CatalogHash}, TableWorkItem{Ordinal: 1, State: TableWorkState{Options: []TableWorkOption{opt}}}, raw, time.Now())
					items = store.items
					items[1].Disposition, items[1].Search = matchingLabel(t, store.draft, items[1].Name, item.Disposition, []TableWorkOption{opt}), item.State
					batch, oldBatch, firstDecision = uuid.NewString(), "", nil
					approved = false
					store.draft.Revision++
					cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
					continue
				}
				if domain == "ScadutaPoiBlocked" && rev.State == "BLOCKED" && proposals == 1 {
					if store.draft.Terms != nil {
						t.Fatal("journal survived")
					}
					if practiceState != "BLOCKED" {
						t.Fatal("missing owner refusal")
					}
					if hist, ok := store.rev.TermHistory[oldBatch]; !ok || hist.State != "EXPIRED" || len(hist.Items) != 1 || hist.Version != firstDecision["version"] {
						t.Fatal("expired identity not on revision")
					}
					props[1] = root + ":altra"
					opt := TableWorkOption{TermRef: props[1], RequestID: uuid.NewString(), CandidateID: uuid.NewString()}
					raw, _ := json.Marshal(liveAssessment(root, props[1], active))
					items[1].Disposition = tableAssessResult(TableWork{ClassRef: root, Start: store.draft.Start, CatalogHash: store.draft.CatalogHash}, TableWorkItem{Ordinal: 1, State: TableWorkState{Options: []TableWorkOption{opt}}}, raw, time.Now()).Disposition
					items[1].Disposition = matchingLabel(t, store.draft, items[1].Name, items[1].Disposition, []TableWorkOption{opt})
					batch = uuid.NewString()
					store.draft.Revision++
					cmd = &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: store.draft.Revision, CommandKey: uuid.NewString(), Reading: reading}
					continue
				}
				if rev.State == "PASS" {
					if generated {
						if observed != len(trace.events) || proposals != 1+cycle || timeout != nil || !strings.Contains(string(rev.Basis), props[0]) || !initial.Equal(rev.Started) {
							t.Fatal("trace incomplete", observed, proposals)
						}
						want := 1 + cycle
						if domain == "Rimosso" {
							want--
							if removed != 1 || strings.Contains(string(rev.Basis), root+":misura") {
								t.Fatal("lost exclusion")
							}
						}
						if adopts != want || adds != want || submits != want || want > 0 && (!strings.Contains(string(rev.Basis), props[1]) || len(rev.TermHistory) < want) {
							t.Fatal("wrong effects", adopts, adds, submits, renewals)
						}
						if exhausted && (rev.Attempts < MaxRetryAttempts || len(rev.Recoveries) != 1 || rev.Recoveries[0].Actor != i.PrincipalID) {
							t.Fatal("lost budget history")
						}
						return
					}
					if domain == "GroupOverlap" && rev.Revision != 1 || domain == "AssessDue409" && (stalePins != 2 || rev.Attempts != 3) {
						t.Fatal("lost budget or revision", rev.Revision, rev.Attempts, stalePins)
					}

					if domain == "Bloccata" && rev.Revision != 2 || domain == "Scaduta" && renewals != 1 || domain == "Rinnovata" && renewals != 0 || domain == "Avviso" && stalePins != 1 {
						t.Fatal("owner effect", rev.Revision, renewals, stalePins)
					}
					if domain == "Conflitto" && (conflicts != 3 || rev.Attempts != conflicts+stalePins) {
						t.Fatal("conflict budget", conflicts, rev.Attempts)
					}
					if domain == "Sismogramma" && !repinned {
						repinned = true
						ownerVersion = 11
						catalog.PublicationSetID = uuid.NewString()
						catalog.Hash = "sha256:" + Digest("concurrent")
						pin.Catalog = catalog
						pin.Version++
						for id, p := range active {
							p.PublicationSetID = catalog.PublicationSetID
							active[id] = p
						}
						continue
					}
					if domain == "Ordinaria" && (!changedBeforeSend || !get404 || rev.Revision != 1) {
						t.Fatal("proposal consumed before dispatch")
					}
					wantProposals := 1
					if repinned {
						wantProposals = 2
					}
					want := 3
					if domain == "Chiave" || domain == "Ordinaria" {
						want = 1
					}
					wantSubmits := 1
					if domain == "Sismogramma" {
						wantSubmits = 2
					}
					if partial {
						want, wantSubmits = 4, 2
						if !assessmentReplay || !expired || len(receipts) != 6 || !strings.Contains(string(rev.Basis), props[1]) {
							t.Fatal("missing renewal", len(receipts), assessmentReplay)
						}
					}
					if domain == "Pubblicata" {
						if !expired || len(receipts) != 4 {
							t.Fatal("assessment revision reused")
						}
						want, wantSubmits = 0, 0
					}
					if domain == "Chiave" && (!paused || rev.Attempts != 1) {
						t.Fatal("lost budget", rev.Attempts)
					}
					if domain == "ScadutaPoiBlocked" {
						want, wantProposals, wantSubmits = 2, 2, 2
					}
					if domain == "GroupOverlap" {
						want, wantProposals = 1, 2
					}
					if domain == "Collegata" {
						// The link and the class of the object are two more terms.
						want = 5
					}
					wantAdds := want
					if domain == "Alternativa" {
						want, wantAdds, wantSubmits = 4, 6, 2
						if !strings.Contains(string(rev.Basis), props[1]) {
							t.Fatal("missing replacement")
						}
					}
					if domain == "Rimosso" {
						want, wantAdds, wantSubmits = 0, 0, 0
						if !lost["REMOVE"] || removed != 1 || strings.Contains(string(rev.Basis), props[1]) {
							t.Fatal("removal not reconciled")
						}
					}
					if domain == "Ordinaria" {
						state := store.items[0].Search
						var out TableChangeOutcome
						next := state.CSVReformulate("descrizione", "descrizione", time.Now(), &out)
						if !state.PublishedSearch || out.ReasonCode != "" || next.Attempts != 2 || next.Reformulations != 2 || state.SearchCatalog != store.draft.Start.CSV.Pin.SearchVersion() {
							t.Fatal("history after publication", out.ReasonCode)
						}
					}
					if adopts != want || adds != wantAdds || submits != wantSubmits || proposals != wantProposals || store.draft.Start.CSV.Pin.Catalog != catalog || !strings.Contains(string(rev.Basis), props[0]) {
						t.Fatal(adopts, adds, submits, proposals)
					}
					return
				}
			}
			t.Fatal("no progress")
		})
	}
}

func TestCSVRevisionScopeByProducer(t *testing.T) {
	for _, stage := range []string{"ASSESS", "HELD"} {
		j := CSVTerms{Stage: stage}
		draft := TableDraft{Revision: 65}
		draft.Start.CSV = &CSVBinding{}
		if r := j.progress(draft); r.Revision != 65 || r.RevisionScope() != "TABLE_DRAFT" {
			t.Fatal(stage, r.Revision, r.RevisionScope())
		}
		model := CSVRevision{Revision: 1, Terms: &j}
		if model.RevisionScope() != "ROW_MODEL" {
			t.Fatal(stage, model.RevisionScope())
		}
	}
}
