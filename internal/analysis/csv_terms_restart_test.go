package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

type liveStore struct {
	Store
	draft TableDraft
	items []TableReviewItem
	rev   *CSVRevision
}

func (s *liveStore) CSVSnapshot(context.Context, Scope, string, string) (TableDraft, []TableReviewItem, *CSVRevision, error) {
	return s.draft, s.items, s.rev, nil
}
func (s *liveStore) SaveCSVTerms(_ context.Context, _ Scope, _ string, d TableDraft, j CSVTerms) error {
	if j.Stage == "READY" {
		if err := j.Install(&s.draft, s.items); err != nil {
			return err
		}
		j.Refreshed = nil
	}
	raw, _ := json.Marshal(j)
	s.draft.Terms = nil
	return json.Unmarshal(raw, &s.draft.Terms)
}
func (s *liveStore) SaveCSV(_ context.Context, _ Scope, _ string, d TableDraft, prev *CSVRevision, next CSVRevision) error {
	if next.Terms != nil {
		s.draft.Terms = next.Terms
	}
	if next.NewProposal() {
		s.draft.Terms = nil
		s.draft.Revision++
	} else if !prev.CanAdvance(next) {
		return ErrConflict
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

func TestCSVLiveRestart(t *testing.T) {
	t.Setenv(manifest.CSVMissingTermsSetting, "true")
	active := map[string]PublishedMatch{}
	var catalog RowCatalog
	for _, domain := range []string{"Innesto", "Sismogramma", "Chiave", "Ordinaria", "Rifiuto", "Pubblicata"} {
		t.Run(domain, func(t *testing.T) {
			d, items, snap, i, ctx := interactiveCSV(t)
			_, _, reading := csvFixture(t)
			i.Scopes = append(i.Scopes, csvRead, csvReview, "ouf.semantic.consultation.read", "ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare")
			d.Start.Authority = BatchAuthorityBinding(i)
			d.Start.ID = Digest(domain)
			d.Start.Mandate.Binding = testCSVActiveBinding(d.Start.Mandate, d.Start.ID, time.Now())
			ctx = WithBatchMandateGateway(ctx, tableReviewMandateCheck{view: d.Start.Mandate.BoundView(), onRead: func() {}})
			d.AnalysisID = d.Start.ID
			// Retain the canonical source shape but vary the complete CSV
			// projection, observed header and file identity between domains.
			src := previewObject(d.Start.CSV.Source)
			projection, observed := src["projection"].(csvObject), src["observed"].(csvObject)
			for n, field := range []string{"sigla", "misura", "nota"} {
				name := field + domain
				for _, section := range []csvObject{projection, observed} {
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
			observed["fileHash"] = d.Start.CSV.Pin.FileHash
			src["schemaHash"], _ = rowHash(csvObject{"schemaVersion": src["schemaVersion"], "projection": projection})
			d.Start.CSV.Pin.ProfileHash, _ = rowHash(src)
			d.Start.CSV.Source, _ = json.Marshal(src)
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
			if domain == "Chiave" || domain == "Ordinaria" {
				publish(root)
				publish(props[map[string]int{"Chiave": 1, "Ordinaria": 0}[domain]])
			}
			if domain == "Pubblicata" {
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
				items[n].Disposition = res.Disposition
				items[n].InvalidCount = new(int64)
			}
			items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Nota tecnica di esportazione"}
			bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(bridge.decision)
			store := &liveStore{draft: d, items: items}
			cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: reading}
			batch := uuid.NewString()
			submits, proposals, adopts, adds := 0, 0, 0, 0
			approved := domain == "Pubblicata"
			delayed := false
			paused := false
			pins := 0
			changedBeforeSend := false
			var initial time.Time
			ownerVersion := 8
			if approved {
				ownerVersion = int(d.Start.CSV.PracticeVersion)
			}
			repinned := false
			var receipt json.RawMessage
			lost := map[string]bool{}
			saved := map[string]json.RawMessage{}
			next := csvObject{"contract": "ouf.next-step.v1", "action": "DONE"}
			pending := map[string]PublishedMatch{}
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(r.Arguments)
				j := store.draft.Terms
				reply := func(v any) (orchestration.GatewayResponse, error) {
					raw, _ := json.Marshal(v)
					if j != nil && !j.Effect.Sent {
						saved[j.Stage] = raw
					}
					return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
				}
				switch r.RowOperation {
				case orchestration.RowPin:
					pins++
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
					if approved && domain == "Chiave" && !delayed {
						delayed = true
						return orchestration.GatewayResponse{Status: 503, RetryAfter: "90", Problem: &orchestration.Problem{Status: 503, Code: "SERVICE_UNAVAILABLE"}}, nil
					}
					return reply(pin)
				case orchestration.RowRead:
					return orchestration.GatewayResponse{Status: 200, Body: csvReply(t, store.draft.Start, *store.rev, true)}, nil
				case orchestration.RowPropose:
					proposals++
					if !approved || fmt.Sprint(args["expectedVersion"]) != fmt.Sprint(ownerVersion) {
						t.Fatalf("bad proposal %v", args["expectedVersion"])
					}
					return reply(csvObject{"practiceRef": pin.PracticeRef, "state": "VERIFYING", "version": ownerVersion + 1, "next": next})
				}
				if r.CapabilityID == csvRead {
					view := csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": ownerVersion, "lockVersion": ownerVersion, "state": "STALE", "next": next}
					if store.rev != nil {
						view["revision"] = store.rev.Revision
						view["basisHash"] = store.rev.BasisHash
					}
					return reply(view)
				}
				if args["semanticId"] != nil {
					id := args["semanticId"].(string)
					typ := "PROPERTY"
					if id == root {
						typ = "CLASS"
					}
					v := previewObject(publicationJSON(active[id]))
					v["artifactType"], v["status"] = typ, "ACTIVE"
					return reply(v)
				}
				if j == nil {
					t.Fatal("unexpected", r.CapabilityID)
				}
				body := csvObject{"kind": "REVIEW_BATCH", "reviewContextRef": d.AnalysisID, "maxItems": 100, "reviewBatchId": batch}
				if j.Effect.Sent {
					if r.CapabilityID != "ouf.semantic.proposal.read" {
						t.Fatal("command replay instead of receipt")
					}
					if j.Stage == "ADOPT" || j.Stage == "VALIDATE" {
						return reply(csvObject{"operation": j.Stage, "historicalSnapshot": true, "ownerStateMustBeRechecked": true, "result": receipt})
					}
					return reply(receipt)
				}
				switch j.Stage {
				case "CONTEXT":
					body["state"] = "NONE"
					body["allowedActions"] = []string{"ADD", "SUBMIT"}
				case "ADOPT":
					adopts++
					term := j.Missing[j.Index]
					candidate := items[term.Ordinal].Disposition.Preferred
					req, cid := candidate.Origin.RequestID, candidate.Origin.CandidateID
					if term.Role != "COLUMN" {
						req, cid = uuid.NewString(), uuid.NewString()
					}
					if args["assessRef"] != term.AssessRef || args["commandKey"] != r.IdempotencyKey {
						t.Fatal("binding")
					}
					p := PublishedMatch{SemanticID: term.SemanticID, RevisionID: uuid.NewString(), SemanticVersion: "1.0.0"}
					pending[p.SemanticID] = p
					return reply(csvObject{"requestId": req, "candidateId": cid, "artifactId": uuid.NewString(), "revisionId": p.RevisionID, "semanticVersion": p.SemanticVersion, "semanticId": p.SemanticID, "origin": "DISCOVERY", "status": "DRAFT", "targetOrdinal": term.Ordinal, "bindingHash": term.BindingHash, "assessRef": term.AssessRef, "expectedRowVersion": 0, "provenance": csvObject{"providerId": "ONTOPIA_MIRROR", "canonicalUri": p.SemanticID}})
				case "VALIDATE":
					return reply(csvObject{"revisionId": args["revisionId"], "rowVersion": 0, "status": "PASS", "validationRunId": uuid.NewString()})
				case "ADD":
					adds++
					body["itemCount"], body["state"] = adds, "COLLECTING"
				case "CHECK":
					body["state"], body["itemCount"] = "COLLECTING", adds
					var members []csvObject
					for _, term := range j.Missing {
						members = append(members, csvObject{"revisionId": term.RevisionID, "semanticId": term.SemanticID, "artifactType": term.ArtifactType, "itemState": "COLLECTED"})
					}
					body["items"] = members
				case "SUBMIT":
					submits++
					body["state"], body["itemCount"] = "UNDER_REVIEW", adds
					body["currentChallenge"] = csvObject{"challengeId": batch, "challengeStatus": "OPEN", "expiresAt": time.Now().Add(time.Hour)}
				case "REVIEW":
					body["state"], body["itemCount"] = "DECIDED", adds
					if domain == "Rifiuto" {
						body["counts"] = csvObject{"rejected": adds}
						break
					}
					body["counts"] = csvObject{"published": adds}
					var page []csvObject
					for _, term := range j.Missing {
						page = append(page, csvObject{"revisionId": term.RevisionID, "semanticId": term.SemanticID, "artifactType": term.ArtifactType, "itemState": "PUBLISHED"})
					}
					body["items"] = page
					catalog.Hash = "sha256:" + Digest(domain)
					catalog.PublicationSetID = uuid.NewString()
					for k, v := range pending {
						active[k] = v
					}
					for k, v := range active {
						v.PublicationSetID = catalog.PublicationSetID
						active[k] = v
					}
					pin.Version++
					pin.Catalog = catalog
					approved = true
				case "ASSESS":
					return reply(liveAssessment(root, props[j.Index], active))
				default:
					t.Fatal("unexpected stage", j.Stage, r.CapabilityID)
				}
				return reply(body)
			}
			for range 48 {
				c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
				before, _ := json.Marshal(store.draft.Terms)
				rev, err := c.CSVStep(ctx, i, store.draft.Start, cmd)
				if domain == "Innesto" && err == nil {
					var prior *CSVTerms
					if json.Unmarshal(before, &prior) != nil {
						t.Fatal("checkpoint")
					}
					if prior != nil && !lost[prior.Stage] && (prior.Stage == "ADOPT" && prior.Index == len(prior.Missing)-1 || prior.Stage == "VALIDATE" || prior.Stage == "ADD" || prior.Stage == "SUBMIT") {
						// Owner committed, process stopped before the local save.
						lost[prior.Stage] = true
						if prior.Stage == "ADOPT" {
							items[prior.Missing[prior.Index].Ordinal].Disposition.Preferred.ExpiresAt = time.Now().Add(-time.Minute)
						}
						receipt = saved[prior.Stage]
						store.draft.Terms = prior
						continue
					}
				}
				cmd = nil
				if err != nil || rev.State == "HELD" {
					t.Fatalf("domain %s: %v %v", domain, err, rev.Reasons)
				}
				if rev.Terms != nil && rev.Terms.Stage == "CHANGE" {
					if domain != "Rifiuto" || proposals != 0 || submits != 1 {
						t.Fatal("unexpected refusal")
					}
					return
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
				if rev.State == "PASS" {
					if domain == "Sismogramma" && !repinned {
						repinned = true
						ownerVersion = 11
						catalog.PublicationSetID = uuid.NewString()
						catalog.Hash = "sha256:" + Digest("concurrent")
						pin.Version++
						pin.Catalog = catalog
						for id, p := range active {
							p.PublicationSetID = catalog.PublicationSetID
							active[id] = p
						}
						continue
					}
					if domain == "Ordinaria" && (!changedBeforeSend || rev.Revision != 1) {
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
					if domain == "Pubblicata" {
						want, wantSubmits = 0, 0
					}
					if domain == "Chiave" && (!paused || rev.Attempts != 1) {
						t.Fatal("lost budget", rev.Attempts)
					}
					if adopts != want || adds != want || submits != wantSubmits || proposals != wantProposals || store.draft.Start.CSV.Pin.Catalog != catalog || !strings.Contains(string(rev.Basis), props[0]) {
						t.Fatal(adopts, adds, submits, proposals)
					}
					return
				}
			}
			t.Fatal("no progress")
		})
	}
}
