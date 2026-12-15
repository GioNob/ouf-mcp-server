package kernel

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type pathMandate struct {
	*mandateTestIssuer
	store *csvStore
}

func (g pathMandate) Read(context.Context, analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	return g.store.start.Mandate.BoundView(), nil
}

// Simulate only the asynchronous worker and the persistence port. The client
// must obtain the review, revision and class references from the actual SDK.
func (s *csvStore) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, _, sum string, after, limit int, rev int64) (analysis.TableDraft, error) {
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		return analysis.TableDraft{}, err
	}
	d := s.draft
	if d.AnalysisID == "" {
		d.AnalysisID, d.Start, d.ReviewID, d.Phase, d.Created, d.Revision = id, start, uuid.NewString(), "ROW_CLASSES", time.Now(), 1
		d.CatalogHash = strings.TrimPrefix(start.CSV.Pin.Catalog.Hash, "sha256:")
		s.draft = d
		s.draft.Phase = "CLASS_CHOICE"
		s.draft.Revision++
	}
	if rev != 0 && rev != d.Revision {
		return d, analysis.ErrCursor
	}
	if s.head != nil {
		d.CSVState = s.head.State
	}
	if d.Phase == "DRAFT" && limit > 0 {
		for _, item := range s.items[after+1 : min(len(s.items), after+1+limit)] {
			d.Items = append(d.Items, analysis.TableItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition})
		}
	}
	return d, nil
}

func (s *csvStore) ApplyTableCommand(_ context.Context, scope analysis.Scope, id, _, _ string, cmd analysis.TableCommand, _ time.Time) (analysis.TableReceipt, error) {
	d := &s.draft
	if scope != s.scope || id != d.AnalysisID || cmd.Revision != d.Revision || cmd.Choice == nil || (cmd.Choice.Action != "ABSTAIN" && (cmd.Choice.Action != "SELECT" || cmd.Choice.ClassRef != d.RowClass.Candidates[0].ClassRef)) {
		return analysis.TableReceipt{}, analysis.ErrConflict
	}
	d.RowClass.ClassRef = cmd.Choice.ClassRef
	d.Phase = "DRAFT"
	d.Revision++
	return analysis.TableReceipt{AnalysisID: id, ReviewID: d.ReviewID, Revision: d.Revision, Phase: d.Phase}, nil
}

func checkCSVPath(t *testing.T, svc *orchestration.Service, store *csvStore, p *analysis.CSVPin, header []string, class, prop analysis.PublishedMatch, scopes []string) {
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		p.EligibleFrom = time.Now().Add(-time.Hour)
		store.draft.RowClass = analysis.TableRowClass{Candidates: []analysis.TableClassCandidate{{ClassRef: class.SemanticID, Publication: &class}}}
		for n, name := range header {
			disp := analysis.TableDisposition{Kind: "OPEN"}
			if n == 0 {
				disp = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &prop}
			}
			store.items = append(store.items, analysis.TableReviewItem{Ordinal: n, Name: name, Disposition: disp})
		}
		if p.HasColumnAccess() {
			store.items[1].Search.PublishedSearch = true
		}
		base := svc.Gateway
		issued := time.Now()
		handoff := uuid.NewString()
		version := 1
		state := "DRAFT"
		proposals, approvals := 0, 0
		var lostBody, lostKey string
		unknown := false
		publication := uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)
		done := obj{"action": "DONE", "contract": "ouf.next-step.v1"}
		svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var a obj
			json.Unmarshal(r.Arguments, &a)
			h := store.head
			switch r.CapabilityID {
			case orchestration.HandoffIssueCapability:
				return batchDecisionOwnerReply(obj{"handoffId": handoff, "state": "PENDING", "pickerUrl": "https://picker.invalid/choose", "issuedAt": issued, "waitUntil": issued.Add(time.Hour), "observationVersion": "1"})
			case "ouf.managed-source.file.upload":
				return batchDecisionOwnerReply(obj{"handoffId": handoff, "state": "STAGED", "assetId": unitAsset, "observationVersion": "2", "issuedAt": issued, "waitUntil": issued.Add(time.Hour)})
			case "ouf.managed-source.file.profile":
				return batchDecisionOwnerReply(obj{"status": "SUCCEEDED", "assetId": unitAsset, "profileId": p.Unit.ProfileID, "unitSummary": obj{"readyUnits": 1, "singleReadyUnitRef": "table:0"}})
			case "ouf.managed-source.preview":
				if a["view"] == "ASSETS" {
					return batchDecisionOwnerReply(obj{"scope": "VERIFIED_TENANT_OWNER", "items": []obj{{"assetId": unitAsset, "workLabel": "CSV · 12:00 · 100 B", "status": "PROFILED"}}, "hasMore": false})
				}
				if a["offset"] == nil {
					var cols []obj
					for n, name := range header {
						cols = append(cols, obj{"ordinal": n, "name": name})
					}
					return batchDecisionOwnerReply(obj{"schema": "ouf.source-unit-profile.v1", "sourceKind": "FILE", "view": "UNIT", "status": "READY", "unitKind": "TABLE", "origin": obj{"assetId": unitAsset}, "unitRef": "table:0", "profileId": p.Unit.ProfileID, "profileVersion": p.Unit.Version, "schemaHash": p.Unit.SchemaHash, "offset": 0, "columnCount": len(header), "columns": cols, "hasMore": false})
				}
			case "ouf.managed-source.onboarding.review.prepare":
				if r.RowOperation == orchestration.RowPropose {
					if h.Revision == 2 {
						if lostBody == "" {
							lostBody, lostKey = string(r.Arguments), r.IdempotencyKey
							return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
						}
						if !unknown || lostBody != string(r.Arguments) || lostKey != r.IdempotencyKey {
							t.Fatal("changed proposal after UNKNOWN")
						}
					}
					proposals++
					if a["expectedVersion"] != float64(version) || h.Revision != int64(proposals) {
						t.Error("wrong proposal version")
					}
					version++
					state = "VERIFYING"
					return batchDecisionOwnerReply(obj{"practiceRef": p.PracticeRef, "state": state, "version": version, "next": done})
				}
				if state != "PASS" || a["expectedVersion"] != float64(version) {
					t.Error("review before verification")
				}
				version++
				state = "IN_REVIEW"
				fallthrough
			case "ouf.managed-source.onboarding.read":
				if r.RowOperation == orchestration.RowReconcile {
					if h.Revision != 2 || a["commandKey"] != lostKey || a["requestHash"] != h.RequestHash {
						t.Fatal("bad receipt query")
					}
					unknown = true
					return batchDecisionOwnerReply(obj{"status": "UNKNOWN", "requestHash": h.RequestHash})
				}
				if r.RowOperation == orchestration.RowRead {
					version++
					state = "PASS"
					var model obj
					json.Unmarshal(h.Basis, &model)
					plan, _ := json.Marshal(model["plan"])
					model["result"] = obj{"status": "PASS", "rules": []obj{{"code": "CSV_MAPPING", "owner": "SEMANTIC", "phase": "FIELDS", "fields": []string{}, "status": "PASS", "severity": "INFO", "proof": []string{"file"}}}, "binding": obj{"planHash": "sha256:" + analysis.BatchEvidenceHash(plan), "basisHash": h.BasisHash, "profileHash": p.ProfileHash}}
					return batchDecisionOwnerReply(obj{"analysisId": store.start.ID, "practiceRef": p.PracticeRef, "model": model, "version": version, "next": done, "evidenceVerified": true, "verifiedReceiptRef": uuid.NewString(), "verifiedCatalog": p.Catalog, "state": state})
				}
				v := obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "state": state, "version": version, "lockVersion": version, "basisHash": h.BasisHash, "revision": h.Revision, "profileHash": p.ProfileHash, "receiptRef": h.Receipt, "next": done}
				switch state {
				case "IN_REVIEW":
					v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
				case "CHANGES_REQUESTED":
					v["reviewFeedback"] = []obj{{"section": "SEMANTIC", "target": "grain"}}
				case "VISIBLE":
					v["publicationRef"], v["canonicalType"] = publication, "MOD"
				}
				return batchDecisionOwnerReply(v)
			case "urban.object.search":
				if state != "VISIBLE" || a["publicationRef"] != publication || a["practiceRef"] != p.PracticeRef || a["limit"] != float64(1) {
					t.Error("unbound publication")
				}
				return batchDecisionOwnerReply(obj{"publicationRef": publication, "lotId": uuid.NewString(), "sequenceNo": 3, "count": 12, "visibleHash": "sha256:" + strings.Repeat("a", 64), "state": "VISIBLE"})
			}
			return base.Execute(t.Context(), r, time.Second)
		})
		scope := analysis.Scope{Principal: "actor", Service: "client", Tenant: p.Tenant}
		granted := strings.Join(append(scopes, "ouf.managed-source.file.upload", "ouf.managed-source.file.profile"), " ")
		open := func() *mcp.ClientSession {
			handler, err := NewGovernedHTTPHandlerWithFilePicker(slog.New(slog.NewTextHandler(io.Discard, nil)), svc, "https://picker.invalid/trusted-human/managed-files/")
			if err != nil {
				t.Fatal(err)
			}
			handler = governedTestHandler(handler, scope, granted, mandateTestIngress(t, pathMandate{&mandateTestIssuer{}, store}, scope, granted, true))
			return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
		}
		session := open()
		contract := nextContract(t)
		discover := func(resume bool) (obj, map[string]*jsonschema.Resolved) {
			list, err := session.ListTools(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			schemas := map[string]*jsonschema.Resolved{}
			var first obj
			for _, tool := range list.Tools {
				raw, _ := json.Marshal(tool.InputSchema)
				var schema jsonschema.Schema
				if json.Unmarshal(raw, &schema) != nil {
					t.Fatal(tool.Name)
				}
				schemas[tool.Name], err = schema.Resolve(nil)
				if err != nil {
					t.Fatal(tool.Name, err)
				}
				if !resume && tool.Name == "source.file.upload" && strings.Contains(tool.Description, "CSV") {
					first = obj{"tool": tool.Name, "arguments": obj{}}
				}
				if resume && tool.Name == "source.file.preview" && strings.Contains(tool.Description, "ASSETS") {
					first = obj{"tool": tool.Name, "arguments": obj{"view": "ASSETS"}}
				}
			}
			if first == nil {
				t.Fatal("no entry in manifest")
			}
			return first, schemas
		}
		step, schemas := discover(false)
		checkCSVContinuations(t, schemas, *p, publication)
		abstained, selected := false, false
		var opening string
		var firstPlan time.Time
		plans := 0
		resumed, feedback := false, false
		keys := map[string]bool{}
		for n := 0; n < 40; n++ {
			tool, _ := step["tool"].(string)
			args, _ := step["arguments"].(obj)
			raw, _ := json.Marshal(args)
			args = nil
			if err := json.Unmarshal(raw, &args); err != nil {
				t.Fatal(err)
			}
			if schemas[tool] != nil {
				if err := schemas[tool].Validate(args); err != nil {
					t.Fatalf("step %d %v: %v", n, step, err)
				}
			}
			if schemas[tool] == nil || args == nil {
				t.Fatalf("step %d not executable: %v", n, step)
			}
			if tool == "source.analysis.plan" {
				plans++
				if plans == 1 {
					opening = string(raw)
					firstPlan = time.Now()
				} else if string(raw) != opening || time.Since(firstPlan) < 20*time.Second {
					t.Fatal("plan key, body or wait changed")
				}
			}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil || res.IsError {
				t.Fatalf("step %d %s: %v %v", n, tool, err, res)
			}
			body := ownerObject(res)
			if p.HasColumnAccess() && proposals == 1 {
				if tool != "source.analysis.decide" || store.head == nil || !strings.Contains(string(store.head.Basis), "LOCAL_KEY") || strings.Contains(string(store.head.Basis), "discarded") {
					t.Fatal("missing local choice")
				}
				session.Close()
				return
			}
			step = checkNext(t, contract, res)
			if strings.Contains(step["userMessage"].(string), "scheda è pronta") {
				t.Error("premature review")
			}
			t.Log(n, tool, step["reasonCode"], step["action"], step["userMessage"])
			if strings.Contains(step["userMessage"].(string), "capability") || strings.Contains(step["userMessage"].(string), "ordinal") {
				t.Error("technical direction", step["userMessage"])
			}
			if step["action"] != "BLOCKED" && step["alternatives"] != nil {
				t.Fatal("competing directions", step)
			}
			if data, ok := body["data"].(obj); ok && data["status"] == "CHANGES_REQUESTED" {
				items := data["items"].([]any)
				feedback = len(items) > 0 && items[0].(obj)["comment"] != ""
			}
			switch step["action"] {
			case "BLOCKED":
				options, _ := step["alternatives"].([]any)
				if step["actor"] != "AGENT" || len(options) == 0 {
					t.Fatal(step)
				}
				for _, v := range options {
					opt := v.(obj)
					tool := opt["tool"].(string)
					if schemas[tool] == nil || schemas[tool].Validate(opt["arguments"]) != nil {
						t.Fatal("unusable alternative", opt)
					}
				}
				draft, ok := body["tableDraft"].(obj)
				if !ok {
					t.Fatal("no current draft", step)
				}
				switch step["reasonCode"] {
				case "TABLE_ROW_CLASS_REQUIRED":
					index, want := 0, "SELECT"
					if !abstained {
						index, want = len(options)-1, "ABSTAIN"
						abstained = true
					}
					step = options[index].(obj)
					choice := step["arguments"].(obj)["rowClassChoice"].(obj)
					if choice["action"] != want {
						t.Fatal(choice)
					}
					if want == "SELECT" {
						selected = true
					}
				case "CSV_PLAN_REQUIRED":
					name := draft["items"].([]any)[0].(obj)["name"]
					reading := obj{"grain": "unit", "reason": "Identità della riga", "key": []any{name}}
					if feedback {
						reading["grain"] = "record"
						reading["answer"] = "Precisato il significato della riga."
					}
					step = obj{"tool": "source.analysis.decide", "arguments": obj{"analysisId": body["analysisId"], "expectedRevision": body["revision"], "commandKey": draft["proposalKey"], "rowAction": "PROPOSE", "csvPlan": reading}}
					if !feedback {
						other := class
						other.SemanticID += "Other"
						other.RevisionID = uuid.NewString()
						store.draft.RowClass.Candidates = append(store.draft.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: other.SemanticID, Publication: &other})
						reading["key"] = []any{header[1]}
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.decide", Arguments: step["arguments"]})
						if err != nil || !res.IsError || proposals != 0 || store.head != nil {
							t.Fatal("missing property admitted", err)
						}
						failure := ownerObject(res)
						encoded, _ := json.Marshal(failure["next"])
						var fix obj
						if err := json.Unmarshal(encoded, &fix); err != nil {
							t.Fatal(err)
						}
						if err := contract.Validate(fix); err != nil {
							t.Fatal(err)
						}
						if failure["code"] != "CSV_KEY_PROPERTY_REQUIRED" || failure["column"] != header[1] || failure["ordinal"] != json.Number("1") || fix["reasonCode"] != failure["code"] || strings.Contains(fix["userMessage"].(string), header[1]) {
							t.Fatal(failure)
						}
						step = nil
						var reformulate, changeClass bool
						var localOption obj
						for _, alt := range fix["alternatives"].([]any) {
							opt := alt.(obj)
							a := opt["arguments"].(obj)
							if opt["tool"] != "source.analysis.decide" || schemas["source.analysis.decide"].Validate(a) != nil || a["expectedRevision"] != float64(store.draft.Revision) || a["analysisId"] != body["analysisId"] || a["commandKey"] == draft["proposalKey"] {
								t.Fatal(opt)
							}
							if plan, ok := a["csvPlan"].(obj); ok {
								if plan["fields"] != nil {
									if !p.HasColumnAccess() || !strings.Contains(fix["userMessage"].(string), "senza pubblicarla") {
										t.Fatal("choice")
									}
									localOption = opt
									continue
								}
								if plan["key"].([]any)[0] != name {
									t.Fatal(plan)
								}
								step = opt
							} else if a["batchId"] != body["batchId"] {
								t.Fatal(a)
							} else if choice, ok := a["rowClassChoice"].(obj); ok {
								changeClass = choice["classRef"] == other.SemanticID
							} else {
								decision := a["decisions"].([]any)[0].(obj)
								reformulate = decision["action"] == "REFORMULATE" && decision["ordinal"] == float64(1) && decision["intent"] != ""
							}
						}
						if p.HasColumnAccess() {
							if localOption == nil {
								t.Fatal("no local choice", fix)
							}
							step = localOption
							// A previously selected property is no longer used.
							discarded := prop
							discarded.SemanticID = "urn:discarded"
							store.items[1].Disposition = analysis.TableDisposition{Kind: "PUBLISHED", Publication: &discarded}
						}
						if step == nil || !changeClass || !reformulate {
							t.Fatal(fix)
						}
					}
				default:
					t.Fatal(step)
				}
				key, _ := step["arguments"].(obj)["commandKey"].(string)
				if key == "" || keys[key] {
					t.Fatal("decision key")
				}
				keys[key] = true
			case "WAIT_FOR_HUMAN":
				if step["reasonCode"] == "CSV_REVIEW_WAIT" {
					version++
					if proposals == 1 {
						state = "CHANGES_REQUESTED"
					} else {
						approvals++
						state = "APPROVED"
					}
				}
			case "POLL":
				if store.head != nil && time.Now().Before(store.head.Due) {
					time.Sleep(time.Until(store.head.Due))
				}
				if state == "APPROVED" {
					state = "VISIBLE"
					version++
				}
				if !resumed && state == "VERIFYING" && proposals == 2 {
					session.Close()
					session = open()
					step, schemas = discover(true)
					resumed = true
				}
			case "CALL_TOOL":
			case "DONE":
				if plans != 2 || !abstained || !selected || approvals != 1 || !unknown || !feedback || !resumed || proposals != 2 || step["reasonCode"] != "READ_VERIFIED" || !strings.Contains(step["userMessage"].(string), "12 elementi") {
					t.Fatal("incomplete", step)
				}
				return
			default:
				t.Fatal(step)
			}
		}
		t.Fatal("no finite continuation")
	})
}

func checkCSVContinuations(t *testing.T, schemas map[string]*jsonschema.Resolved, p analysis.CSVPin, pub string) {
	t.Helper()
	snap, err := manifest.Load()
	if err != nil {
		t.Fatal(err)
	}
	server, err := newWorkflowServer(mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil), snap, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	engine := server.engine(t.Context())
	engine.Binding = []byte("fixture")
	type obj = nextstep.Object
	wire := func(v any) obj {
		raw, _ := json.Marshal(v)
		var result obj
		if json.Unmarshal(raw, &result) != nil {
			t.Fatal("wire")
		}
		return result
	}
	engine.Valid = func(tool string, args obj) bool {
		return schemas[tool] != nil && schemas[tool].Validate(wire(args)) == nil
	}
	id := strings.Repeat("a", 64)
	contract := nextContract(t)
	now := time.Now()
	for _, state := range []string{analysis.CSVPrepared, analysis.CSVUncertain, analysis.CSVRefused, "VERIFYING", "PASS", "BLOCKED", "STALE", "CHANGES_REQUESTED", "IN_REVIEW", "APPROVED", "CANDIDATE_FROZEN", "RESERVED", "COMPATIBLE", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED", "VISIBLE", "HELD", analysis.CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED"} {
		rev := analysis.CSVRevision{State: state, Started: now, OwnerVersion: 3, Revision: 1, PublicationRef: pub, CanonicalType: "MOD"}
		variants := []analysis.CSVRevision{rev}
		switch state {
		case "STALE":
			rev.ReplacementPin = &p
		case "IN_REVIEW":
			paused := rev
			paused.Due = now.Add(time.Minute)
			paused.ReviewURL = "https://review.invalid/card"
			paused.ReviewEnd = now.Add(-time.Minute)
			variants = append(variants, paused)
			rev.ChallengeRenewable = true
		case "HELD":
			rev.Reasons = []string{"RETRY_BUDGET_EXHAUSTED"}
		default:
			rev.Due = now.Add(time.Minute)
		}
		variants = append(variants, rev)
		for _, r := range variants {
			_, next := engine.CSVNext(id, p, r, now.Add(time.Hour))
			step := wire(next)
			if state == "IN_REVIEW" && r.Due.After(now) && (step["action"] != "POLL" || strings.Contains(step["userMessage"].(string), "Apri")) {
				t.Error("expired challenge during wait", step)
			}
			if err := contract.Validate(step); err != nil {
				t.Fatal(state, err)
			}
			options := []any{step}
			if step["action"] == "BLOCKED" {
				if step["actor"] == "OPERATOR" {
					t.Fatal("fallback", state, step)
				}
				options, _ = step["alternatives"].([]any)
			}
			if len(options) == 0 {
				t.Fatal("no continuation", state)
			}
			for _, value := range options {
				opt := value.(obj)
				tool, _ := opt["tool"].(string)
				if tool == "" && opt["action"] == "WAIT_FOR_HUMAN" && opt["userMessage"] != "" {
					continue
				}
				if schemas[tool] == nil || schemas[tool].Validate(opt["arguments"]) != nil {
					t.Fatal("invalid continuation", state, opt)
				}
			}
		}
	}
}
