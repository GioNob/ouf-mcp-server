package kernel

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/GioNob/ouf-mcp-server/internal/testutil/onboarding"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type discoveryStore struct {
	*csvStore
	serial int64
}

func (s *discoveryStore) CSVSnapshot(ctx context.Context, scope analysis.Scope, id, sum string) (analysis.TableDraft, []analysis.TableReviewItem, *analysis.CSVRevision, error) {
	d, items, head, err := s.csvStore.CSVSnapshot(ctx, scope, id, sum)
	if head != nil {
		d.CSVState = head.State
	}
	return d, items, head, err
}

func (s *discoveryStore) SaveCSVLive(_ context.Context, scope analysis.Scope, _ string, d analysis.TableDraft, owner *analysis.CSVRevision, changed []int) error {
	p := d.RowClass.Pipeline
	if scope != s.scope || owner.Serial != s.head.Serial || owner.OwnerVersion != s.head.OwnerVersion || p.LiveSerial != s.serial+1 || len(changed) != 0 {
		return analysis.ErrConflict
	}
	s.serial++
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	s.draft.RowClass.Pipeline = nil
	return json.Unmarshal(raw, &s.draft.RowClass.Pipeline)
}

// Start from an attested proposal. After prepare the chat only follows the
// returned waits, even when a partial save advances the owner's version.
func checkCSVDiscoveryWait(t *testing.T, svc *orchestration.Service, store *csvStore, i orchestration.Identity) {
	t.Setenv(manifest.LiveCatalogsSetting, "true")
	t.Setenv(manifest.ExternalDiscoverySetting, "true")
	t.Setenv("OUF_WAIT_DURATION_SECONDS", "11")
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://ouf.example")
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		fixture := func(name string) obj {
			raw, err := os.ReadFile("../analysis/testdata/d-" + name + ".json")
			var doc obj
			if err != nil || json.Unmarshal(raw, &doc) != nil {
				t.Fatal(name, err)
			}
			return doc
		}
		f, g := fixture("external-v2"), fixture("delivery-v2")
		st := &discoveryStore{csvStore: store}
		svc.Admission = st
		start := st.start
		start.CSV.Pin.EligibleFrom = time.Now().Add(-time.Hour)
		start.CSV.MeaningReview = true
		p := start.CSV.Pin
		r := st.head
		r.Started = time.Now()
		d := &st.draft
		d.Start = start
		var pipe analysis.CSVPipeline
		if json.Unmarshal([]byte(`{"Stage":8,"Columns":{"1":{"Stage":8,"Fits":[{"Generic":true}],"Live":{"Stage":"WAIT_CLASSIFICATION","V2":{"State":"WAIT_CLASSIFICATION"}}}}}`), &pipe) != nil {
			t.Fatal("pipeline")
		}
		pipe.Root, pipe.Version, pipe.Journal.AssessmentRevision = d.RowClass.ClassRef, p.SearchVersion(), d.Revision
		d.RowClass.Pipeline = &pipe
		st.items[1].Disposition = analysis.TableDisposition{Kind: "PUBLISHED", ReasonCode: "CSV_MEANING_PROVISIONAL"}
		offers := &analysis.CSVMeaningOffers{Contract: "ouf.csv-meaning-offers.v1", PublicationSetID: p.Catalog.PublicationSetID, RuleVersion: p.SearchVersion(), RowClassRef: pipe.Root}
		if json.Unmarshal([]byte(`[{"ordinal":0,"use":"KEY"},{"ordinal":1,"use":"VALUE"},{"ordinal":2,"use":"VALUE"}]`), &offers.Columns) != nil {
			t.Fatal("offers")
		}
		r.MeaningOffers, r.MeaningOffersHash = offers, onboarding.Hash(offers)
		r.MeaningReview = &analysis.CSVMeaningProgress{Total: 3, Confirmed: 1}
		card := chatbotJSON(t, "csv-quarantine-partial")
		card["sourceId"], card["onboardingVersionId"], card["practiceRef"] = p.SourceID, p.PracticeRef, p.PracticeRef
		card["profileHash"], card["basisHash"], card["receiptRef"], card["revision"] = p.ProfileHash, r.BasisHash, r.Receipt, r.Revision
		card["configurationHash"], card["meaningReview"] = r.BasisHash, r.MeaningReview
		card["resume"].(obj)["arguments"] = obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}
		step := card["next"].(obj)
		step["arguments"].(obj)["practiceRef"] = p.PracticeRef
		end := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
		card["expiresAt"], step["deadline"], step["human"].(obj)["expiresAt"] = end, end, end
		doc := g["metadata"].(obj)
		doc["tenant"], doc["sourceId"], doc["practiceRef"], doc["assetId"], doc["unitProfileRef"], doc["revision"] = p.Tenant, p.SourceID, p.PracticeRef, p.AssetID, p.Unit, r.Revision
		delete(doc, "evidenceHash")
		doc["evidenceHash"] = onboarding.Hash(doc)
		fit := fixture("owner-proof-tenant")["verified"].(obj)["assessment"].(obj)
		fit["expiresAt"] = time.Now().Add(time.Hour)
		root := fit["terms"].([]any)[0].(obj)
		root["semanticId"], root["published"].(obj)["semanticId"], root["published"].(obj)["publicationSetId"] = pipe.Root, pipe.Root, p.Catalog.PublicationSetID
		prepared := false
		reads, metadata, requests, posts := 0, 0, 0, 0
		svc.Gateway = worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var args obj
			if json.Unmarshal(req.Arguments, &args) != nil {
				t.Error("bad request")
			}
			switch req.CapabilityID {
			case "ouf.onboarding.row-model.pin.read":
				return batchDecisionOwnerReply(p)
			case "ouf.managed-source.onboarding.read":
				if args["view"] == "MEANING_METADATA_V2" {
					metadata++
					if reads < 2 || args["ordinal"] != float64(1) || req.Identity.Delegation != "wait-proof" {
						t.Error("metadata without stable review")
					}
					if st.head.OwnerVersion == 4 {
						return batchDecisionOwnerReply(g["human"])
					}
					if st.head.OwnerVersion != 5 {
						t.Error("wrong version")
					}
					return batchDecisionOwnerReply(doc)
				}
				if !prepared {
					return batchDecisionOwnerReply(obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "profileHash": p.ProfileHash, "basisHash": r.BasisHash, "receiptRef": r.Receipt, "revision": r.Revision, "state": "VERIFIED", "version": 3, "lockVersion": 3, "next": recordedCSVStep()})
				}
				reads++
				return batchDecisionOwnerReply(card)
			case "ouf.managed-source.onboarding.review.prepare":
				if update, ok := args["discoveryUpdate"].(obj); ok {
					if args["expectedVersion"] != float64(5) || update["challengeId"] != card["challengeId"] || update["operationId"] != doc["operationId"] {
						t.Error("wrong card")
					}
					receipt := g["recorded"].(obj)
					receipt["commandKey"], receipt["sequence"], receipt["practiceVersion"], receipt["revision"] = args["commandKey"], update["sequence"], args["expectedVersion"], r.Revision
					if update["state"] == "CANDIDATE_AVAILABLE" {
						posts++
						receipt["offerId"] = "00000000-0000-4000-8000-000000000051"
					} else {
						delete(receipt, "offerId")
					}
					return batchDecisionOwnerReply(receipt)
				}
				if prepared || args["rowModelBinding"].(obj)["batchId"] != start.ID {
					t.Error("unexpected preparation")
				}
				prepared = true
				return batchDecisionOwnerReply(card)
			case "ouf.semantic.discovery":
				requests++
				if args["intent"] != "colore" {
					t.Error("unverified request")
				}
				return batchDecisionOwnerReply(obj{"requestId": f["page"].(obj)["requestId"], "state": "PENDING", "recoveryState": "ACTIVE", "pollAfterSeconds": 5})
			case "ouf.semantic.discovery.status":
				return batchDecisionOwnerReply(obj{"requestId": args["requestId"], "state": "SUCCEEDED", "recoveryState": "ACTIVE", "candidateCount": 1})
			case "ouf.semantic.discovery.candidates":
				return batchDecisionOwnerReply(f["page"])
			case "ouf.semantic.discovery.assess":
				return batchDecisionOwnerReply(fit)
			}
			t.Error("unexpected", req.CapabilityID)
			return orchestration.GatewayResponse{}, analysis.ErrScope
		})
		scope := analysis.IdentityScope(i)
		granted := strings.Join(i.Scopes, " ")
		server, err := NewGovernedHTTPHandler(slog.New(slog.NewTextHandler(io.Discard, nil)), svc)
		if err != nil {
			t.Fatal(err)
		}
		open := func(who analysis.Scope, proof string) *mcp.ClientSession {
			grant := mandateTestIngress(t, csvMandate{&mandateTestIssuer{}, start.Mandate.BoundView()}, who, granted, true)
			handler := governedTestHandler(server, who, granted, grant, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					r.Header.Set("X-OUF-Delegation", proof)
					next.ServeHTTP(w, r)
				})
			})
			return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
		}
		session := open(scope, "prepare-proof")
		contract := nextContract(t)
		next := obj{"tool": "source.analysis.read", "arguments": obj{"analysisId": start.ID, "view": "ROW_MODEL"}}
		call := func(tool string) {
			t.Helper()
			if next["tool"] != tool {
				t.Fatal("wanted", tool, next["action"], next["reasonCode"], next["tool"])
			}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: next["arguments"]})
			if err != nil {
				t.Fatal(tool, err)
			}
			if res.IsError {
				t.Fatal(tool, res.StructuredContent)
			}
			next = checkNext(t, contract, res)
		}
		call("source.analysis.read")
		call("source.onboarding.review.prepare")
		if next["reasonCode"] != nextstep.CSVPartial || !prepared {
			t.Fatal("no partial review", next["reasonCode"])
		}
		session.Close()
		otherUser, otherTenant := scope, scope
		otherUser.Principal, otherTenant.Tenant = "other", "other"
		for _, who := range []analysis.Scope{otherUser, otherTenant} {
			other := open(who, "other-proof")
			res, err := other.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]})
			other.Close()
			if err != nil || !res.IsError || reads != 0 || st.serial != 0 {
				t.Fatal("foreign wait", err)
			}
		}
		session = open(scope, "wait-proof")
		defer session.Close()
		// Without a known analysis the same card keeps its owner read.
		linked := next
		st.savedPlan = func() error { return analysis.ErrScope }
		next = card["resume"].(obj)
		call("source.onboarding.read")
		call("ouf.wait")
		if next["reasonCode"] != nextstep.CSVPartial || reads == 0 || st.serial != 0 || st.head.State != "PASS" {
			t.Fatal("unlinked practice advanced the analysis")
		}
		st.savedPlan, next, reads = nil, linked, 0
		call("ouf.wait")
		if metadata != 1 || requests != 0 {
			t.Fatal("expected WAIT_HUMAN", reads, metadata, requests)
		}
		time.Sleep(5 * time.Second)
		card["version"], card["lockVersion"] = 5, 5
		card["meaningReview"] = &analysis.CSVMeaningProgress{Total: 3, Confirmed: 2}
		for range 12 {
			call("ouf.wait")
			if posts > 0 {
				break
			}
			time.Sleep(5 * time.Second)
		}
		l := st.draft.RowClass.Pipeline.Columns[1].Live
		if metadata != 2 || requests != 1 || posts != 1 || l.V2.Delivery == nil || l.V2.Delivery.Phase != "RECORDED" {
			t.Fatal("reads, metadata, searches, offers", reads, metadata, requests, posts, l.Stage, l.LocalOnlyReason, l.V2.State)
		}
	})
}
