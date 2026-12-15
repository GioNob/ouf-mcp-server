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
	for _, domain := range []string{"Innesto", "Sismogramma", "Chiave", "Ordinaria", "Parziale", "ParzialeConResiduo", "Rifiuto", "Pubblicata", "Conflitto", "Piano"} {
		t.Run(domain, func(t *testing.T) {
			partial := domain == "Parziale" || domain == "ParzialeConResiduo"
			d, items, snap, i, ctx := interactiveCSV(t)
			_, _, reading := csvFixture(t)
			i.Scopes = append(i.Scopes, csvOpen, csvRead, csvReview, "ouf.semantic.consultation.read", "ouf.semantic.proposal.read", "ouf.semantic.approval.request", "ouf.semantic.review.prepare")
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
			bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(bridge.decision)
			if domain == "Parziale" {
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
					case r.CapabilityID == "ouf.managed-source.preview":
						u := pin.Unit
						return liveResponse(csvObject{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": csvObject{"assetId": pin.AssetID}, "unitRef": u.UnitRef, "profileId": u.ProfileID, "profileVersion": u.Version, "schemaHash": u.SchemaHash, "offset": 0, "columnCount": 3, "hasMore": true, "nextOffset": 1, "columns": []csvObject{{"ordinal": 0, "name": items[0].Name}}}), nil
					}
					t.Fatal("unexpected opening", r.CapabilityID)
					return orchestration.GatewayResponse{}, ErrScope
				}
				opened, err := open.openCSV(ctx, i, d.Start.Profile, d.Start.Epoch, sum)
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
				if partial && n == 1 {
					other := TableWorkOption{TermRef: root + ":lettura", RequestID: option.RequestID, CandidateID: uuid.NewString()}
					res.State.Options = []TableWorkOption{other}
					raw, _ = json.Marshal(liveAssessment(root, other.TermRef, active))
					res = tableAssessResult(TableWork{ClassRef: root, Start: d.Start, CatalogHash: d.CatalogHash}, TableWorkItem{Ordinal: n, State: res.State}, raw, time.Now())
					if res.BlockCode != "" || len(res.Disposition.Alternatives) != 1 {
						t.Fatal("missing alternative", res.BlockCode)
					}
				}
				items[n].Search = res.State
				items[n].Disposition = res.Disposition
				items[n].InvalidCount = new(int64)
			}
			items[2].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "Nota tecnica di esportazione"}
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
			var firstDecision csvObject
			receipts := map[string]TableAssessment{}
			expired := false
			get404 := false
			var validated csvObject
			submits, proposals, adopts, adds := 0, 0, 0, 0
			approved := domain == "Pubblicata"
			delayed := false
			paused := false
			pins := 0
			changedBeforeSend := false
			var initial time.Time
			ownerVersion := int(d.Start.CSV.PracticeVersion)
			repinned := false
			var receipt json.RawMessage
			var verified csvObject
			lost := map[string]bool{}
			saved := map[string]json.RawMessage{}
			next := practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")
			assessmentReplay := false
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
					var model struct{ Plan ownerPlan }
					if json.Unmarshal(store.rev.Basis, &model) != nil {
						t.Fatal("basis")
					}
					required, err := model.Plan.required()
					if err != nil {
						t.Fatal(err)
					}
					if status, _ := termsReply(pin, required, active); status != 200 {
						t.Fatal("Onboarding would get SEM_TERM_NOT_IN_RELEASE")
					}
					if !approved || fmt.Sprint(args["expectedVersion"]) != fmt.Sprint(ownerVersion) {
						t.Fatalf("bad proposal %v", args["expectedVersion"])
					}
					ownerVersion++
					verified = nil
					return reply(csvObject{"practiceRef": pin.PracticeRef, "state": "VERIFYING", "version": ownerVersion, "next": practiceDone("ROW_MODEL_RECORDED", "Rileggi lo stato della pratica.")})
				}
				if r.CapabilityID == csvRead {
					view := csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": ownerVersion, "lockVersion": ownerVersion, "state": "STALE", "next": next}
					view["revision"] = 0
					if pin.Version == 1 {
						view["state"] = "PINNED"
					}
					if store.rev != nil && store.rev.State == "VERIFYING" {
						if verified == nil {
							ownerVersion++
							verified = previewObject(csvReply(t, store.draft.Start, *store.rev, true))
							verified["next"] = practiceDone("ROW_MODEL_RECORDED", "Verifica della tabella.")
							verified["version"] = ownerVersion
						}
						view["state"], view["version"], view["lockVersion"] = "VERIFIED", ownerVersion, ownerVersion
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
				var body csvObject
				if j.Effect.Sent {
					if r.CapabilityID != "ouf.semantic.proposal.read" {
						t.Fatal("command replay instead of receipt")
					}
					if j.Stage == "ADOPT" || j.Stage == "VALIDATE" {
						return reply(receiptObservation(j.Stage, receipt, validated))
					}
					return reply(receipt)
				}
				switch j.Stage {
				case "CONTEXT":
					if domain == "Conflitto" && adds > 0 {
						return reply(reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, j.Missing[:adds], "", 0, limit, "", 0))
					}
					if len(residual) > 0 {
						return reply(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, residual, "", 0, limit, "", 0))
					}
					if firstDecision != nil {
						return reply(firstDecision)
					}
					return reply(reviewPage(d.AnalysisID, "", "NONE", "", end, nil, "", 0, limit, "", 0))
				case "ADOPT":
					if domain == "Conflitto" && conflicts < 3 && adds == 1 {
						conflicts++
						ownerVersion++
						pin.Version++
						catalog.Hash = "sha256:" + Digest(conflicts)
						catalog.PublicationSetID = uuid.NewString()
						pin.Catalog = catalog
						for id, p := range active {
							p.PublicationSetID = catalog.PublicationSetID
							active[id] = p
						}
						return orchestration.GatewayResponse{Status: 409}, nil
					}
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
					return reply(commandReceipt(csvObject{"requestId": req, "candidateId": cid, "artifactId": uuid.NewString(), "revisionId": p.RevisionID, "semanticVersion": p.SemanticVersion, "semanticId": p.SemanticID, "origin": "DISCOVERY", "status": "DRAFT", "targetOrdinal": term.Ordinal, "bindingHash": term.BindingHash, "assessRef": term.AssessRef, "expectedRowVersion": 0, "provenance": csvObject{"providerId": "ONTOPIA_MIRROR", "canonicalUri": p.SemanticID, "sourceLocation": "urn:ouf:ontopia:checkout:" + Digest(domain) + "/Ontologie/Fixture/v1.0/model.ttl", "publisher": "https://example.test/fixture", "license": nil, "licenseWarning": "licenza mancante", "snapshotId": uuid.NewString(), "rdfSha256": Digest(p.SemanticID), "ontologySha256": Digest(domain)}}))
				case "VALIDATE":
					id := args["revisionId"].(string)
					run := csvCommandKey([]any{"run", id})
					validated = commandReceipt(csvObject{"revision_id": id, "validated_row_version": 0, "status": "PASS", "validation_run_id": run, "issues": []any{}, "error_count": 0, "warning_count": 0, "validator_version": "1", "validated_content_hash": Digest(id), "created_at": time.Now().UTC(), "created_by_subject": i.PrincipalID})
					body = proposalObservation(id, run)
					for k, v := range validated {
						body[k] = v
					}
				case "ADD":
					adds++
					body = reviewPage(d.AnalysisID, batch, "COLLECTING", "", end, j.Missing[:j.Index+1], "", 0, limit, "", 0)
				case "CHECK":
					if j.BatchID == rest && j.Submitted == 0 && adds == 3 {
						return reply(reviewPage(d.AnalysisID, rest, "COLLECTING", "", end, residual, "", j.Offset, limit, "", 0))
					}
					body = reviewPage(d.AnalysisID, j.BatchID, "COLLECTING", "", end, j.Missing[j.Submitted:], "", j.Offset, limit, "", 0)
				case "SUBMIT", "REVIEW":
					stop := min(j.Submitted+limit, len(j.Missing))
					terms := j.Missing[j.Submitted:stop]
					if j.Stage == "SUBMIT" {
						submits++
						if args["reviewBatchId"] != j.BatchID {
							t.Fatal("batch")
						}
						return reply(reviewPage(d.AnalysisID, j.BatchID, "UNDER_REVIEW", "", end, terms, "", 0, limit, rest, len(j.Missing)-stop))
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
					if domain != "Rifiuto" {
						pin.Version++
						ownerVersion++
					}
					pin.Catalog = catalog
					approved = reject == "" && stop == len(j.Missing)
					body = reviewPage(d.AnalysisID, j.BatchID, "DECIDED", catalog.PublicationSetID, end, terms, reject, j.Offset, limit, rest, len(j.Missing)-stop)
					if reject != "" {
						firstDecision = body
						residual = append(residual, j.Missing[stop:]...)
					}
				case "ASSESS":
					key := Digest([]any{i.TenantID, i.PrincipalID, args["analysisId"], args["expectedRevision"], args["target"].(csvObject)["ordinal"], args["candidate"], pin, props[j.Index]})
					if a, ok := receipts[key]; ok {
						if !time.Now().Before(a.ExpiresAt) {
							return semanticProblem(409, "SEM_ASSESS_BINDING_STALE"), nil
						}
						assessmentReplay = true
						return reply(fitResponse(a, r.TableContext))
					}
					a := liveAssessment(root, props[j.Index], active)
					receipts[key] = a
					return reply(fitResponse(a, r.TableContext))
				default:
					t.Fatal("unexpected stage", j.Stage, r.CapabilityID)
				}
				return reply(body)
			}
			for range 80 {
				store.restart(t)
				if checkpoint := store.draft.Terms; checkpoint != nil && checkpoint.Intent != checkpoint.Command.intentHash(store.draft.Start.CSV.Pin, true) {
					t.Fatal("checkpoint intent changed")
				}
				items = store.items
				c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
				before, _ := json.Marshal(store.draft.Terms)
				rev, err := c.CSVStep(ctx, i, store.draft.Start, cmd)
				if err == nil && cmd != nil && rev.Terms != nil {
					prior := Digest(store.draft.Terms)
					calls := len(bridge.calls)
					replayed, e := c.CSVStep(ctx, i, store.draft.Start, cmd)
					if e != nil || replayed.Terms == nil || Digest(store.draft.Terms) != prior || len(bridge.calls) != calls {
						t.Fatal("command replay advanced work", e)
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
					t.Fatalf("domain %s: %v %v prior %s", domain, err, rev.Reasons, priorStage(before))
				}
				if domain == "Innesto" && rev.Terms != nil && rev.Terms.Stage == "SUBMIT" && rev.Terms.Effect.Sent && !rev.Due.IsZero() {
					// The saved SUBMIT includes Semantic's five-second poll floor.
					if rev.Attempts != 1 || !rev.Due.After(time.Now()) {
						t.Fatal("lost poll clock")
					}
					store.draft.Terms.Due = time.Time{}
				}
				if rev.Terms != nil && rev.Terms.Stage == "CHANGE" {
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
					selection, ok := rev.Terms.SelectFIT(rejected.Search, choice.AssessRef, time.Now())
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
					if domain == "Conflitto" && (conflicts != 3 || rev.Attempts != 0) {
						t.Fatal("conflict budget", conflicts, rev.Attempts)
					}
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
