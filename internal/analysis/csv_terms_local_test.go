package analysis

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
)

// A technical key has no property by definition. With both options on it
// must reach the proposal through every step of the terms journal.
func TestCSVLiveLocalKey(t *testing.T) {
	for _, mode := range []string{"target", "confirmed"} {
		t.Run(mode, func(t *testing.T) {
			base, _, snap, i, ctx := interactiveCSV(t)
			t.Setenv(localSetting, "true")
			t.Setenv(manifest.CSVMissingTermsSetting, "true")
			i.Scopes = append(i.Scopes, csvRead, csvReview, "ouf.semantic.consultation.read")
			d, items, reading := vectorDraft(t, previewObject(csv130File(t, "csv-130/"+vectors["V1"])))
			d.Start.Mandate, i.TenantID = base.Start.Mandate, d.Start.CSV.Pin.Tenant
			unit := d.Start.CSV.Pin.Unit
			d.Start.Profile.ProfileID, d.Start.Profile.Version, d.Start.Profile.UnitRef, d.Start.Profile.SchemaHash, d.Start.Profile.ColumnCount = unit.ProfileID, unit.Version, unit.UnitRef, unit.SchemaHash, len(items)
			// The shared vector has symbolic hashes: seal it as a live source.
			doc := previewObject(d.Start.CSV.Source)
			doc["schemaHash"], _ = rowHash(map[string]any{"schemaVersion": doc["schemaVersion"], "projection": doc["projection"]})
			d.Start.CSV.Source, _ = json.Marshal(doc)
			d.Start.CSV.Pin.ProfileHash, _ = rowHash(doc)
			d.Start.CSV.PracticeVersion, d.Start.CSV.ModelID = 1, uuid.NewString()
			d.Start.Authority = BatchAuthorityBinding(i)
			pin := d.Start.CSV.Pin
			root := d.RowClass.ClassRef
			published := func(id string) PublishedMatch {
				return PublishedMatch{SemanticID: id, SemanticVersion: "1", RevisionID: uuid.NewString(), PublicationSetID: pin.Catalog.PublicationSetID}
			}
			active := map[string]PublishedMatch{root: published(root)}
			class := active[root]
			d.RowClass.Candidates = []TableClassCandidate{{ClassRef: root, Publication: &class, Published: publicationJSON(class), Definition: json.RawMessage(`{"text":"Una sede."}`)}}
			local := -1
			for n := range items {
				items[n].InvalidCount = new(int64)
				p := items[n].Disposition.Publication
				if p == nil {
					if reading.Fields[items[n].Name].Target != nil {
						local = n
					} else {
						items[n].Disposition = TableDisposition{Kind: "EXCLUDE", Reason: "non serve"}
					}
					continue
				}
				active[p.SemanticID] = *p
				a := liveAssessment(root, p.SemanticID, active)
				items[n].Disposition.Preferred = &TableCandidate{TermRef: p.SemanticID, SubjectRef: root, Path: []string{p.SemanticID}, Transform: TableTransform{ID: "IDENTITY", Version: 1, Args: json.RawMessage(`{}`)}, TableAssessment: a, Origin: TableCandidateRef{TermRef: p.RevisionID}, AssessmentBinding: tableAssessmentBinding(d.Start, root, d.CatalogHash)}
			}
			if local < 0 {
				t.Fatal("fixture without a local key")
			}
			bridge := &tableAdoptionBridge{decision: orchestration.AuthorizationDecision{Allowed: true, DecisionRef: "verified"}}
			d.Start.Epoch = decisionEpoch(bridge.decision)
			bridge.execute = func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
				args := previewObject(r.Arguments)
				switch {
				case r.RowOperation == orchestration.RowPin:
					return liveResponse(pin), nil
				case r.RowOperation == orchestration.RowPropose:
					return semanticProblem(503, "SERVICE_UNAVAILABLE"), nil
				case r.CapabilityID == csvRead:
					return liveResponse(csvObject{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef, "profileHash": pin.ProfileHash, "version": 1, "lockVersion": 1, "revision": 0, "state": "PINNED", "next": practiceDone("ROW_MODEL_RECORDED", "Stato della pratica aggiornato.")}), nil
				case args["semanticId"] != nil:
					id := args["semanticId"].(string)
					v := previewObject(publicationJSON(active[id]))
					v["artifactType"], v["status"] = "PROPERTY", "ACTIVE"
					if id == root {
						v["artifactType"] = "CLASS"
					}
					if !r.CSVPublication {
						return liveResponse(testCSVTermDetail(active[id], v["artifactType"].(string), "Definizione di prova")), nil
					}
					return liveResponse(v), nil
				}
				path := args["target"].(csvObject)["path"].([]any)
				return liveResponse(liveAssessment(root, path[len(path)-1].(string), active)), nil
			}
			store := &liveStore{draft: d, items: items}
			c := Coordinator{Manifest: snap, Store: store, Service: &orchestration.Service{Auth: bridge, Admission: bridge, Gateway: bridge, FingerprintKey: make([]byte, 32), RequireDelegation: true}}
			cmd := &CSVCommand{Action: "PROPOSE", AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision, CommandKey: uuid.NewString(), Reading: reading}
			if mode == "confirmed" {
				// The plain plan asks the person, then the confirmation is enough.
				cmd.Reading.Fields = nil
				_, err := c.CSVStep(ctx, i, d.Start, cmd)
				var key *CSVKeyPropertyError
				if !errors.As(err, &key) || key.LocalPlan == nil || key.Ordinal != local || store.draft.Terms != nil {
					t.Fatal("no local choice", err)
				}
				cmd.Action, cmd.CommandKey = manifest.CSVProposeLocal, uuid.NewString()
			}
			step := cmd
			for range 20 {
				rev, err := c.CSVStep(ctx, i, store.draft.Start, step)
				if err != nil {
					t.Fatal(err)
				}
				if j := store.draft.Terms; j != nil && (j.Stage == "CHANGE" || j.Stage == "HELD") {
					t.Fatal(j.Stage, j.Reason, j.Index)
				}
				if step = nil; store.rev != nil {
					if replay, err := c.CSVStep(ctx, i, store.draft.Start, cmd); err != nil || replay.CommandKey != cmd.CommandKey {
						t.Fatal("replay", err)
					}
					if !strings.Contains(string(store.rev.Basis), "LOCAL_KEY") || !store.rev.Reading.hasLocalChoice() || store.items[local].Disposition.Kind != "OPEN" {
						t.Fatal("lost local key", string(store.rev.Basis))
					}
					return
				}
				if rev.Due.After(time.Now()) {
					t.Fatal("unexpected wait", rev.Due)
				}
			}
			t.Fatal("no proposal", store.draft.Terms.Stage)
		})
	}
}

func TestCSVRefusedCandidateMovesOn(t *testing.T) {
	now := time.Now()
	pub := PublishedMatch{SemanticID: "urn:a"}
	state := TableWorkState{Stage: TableAssess, Attempts: 7, AssessmentPending: true, AssessmentDigest: "x", Options: []TableWorkOption{{TermRef: "urn:a", Publication: &pub}, {TermRef: "urn:b", RequestID: "r", CandidateID: "c"}}}
	next := RefuseCSVCandidate(&CSVBinding{}, 2, state, now)
	if next.Ordinal != 2 || len(next.State.Options) != 1 || next.State.Options[0].TermRef != "urn:b" || !next.Due.Equal(now) || next.State.AssessmentPending || next.State.AssessmentDigest != "" || next.State.Attempts != 7 || len(state.Options) != 2 {
		t.Fatal("other candidate", next)
	}
	last := RefuseCSVCandidate(&CSVBinding{}, 2, next.State, now)
	if !last.Due.IsZero() || last.Disposition.Kind != "OPEN" || last.Disposition.ReasonCode != CSVCandidateRefused {
		t.Fatal("no truthful exit", last)
	}
	state.Options = state.Options[:1]
	if search := RefuseCSVCandidate(&CSVBinding{}, 2, state, now); search.State.Stage != BatchRequest || search.Due.IsZero() {
		t.Fatal("no new search", search)
	}
}
