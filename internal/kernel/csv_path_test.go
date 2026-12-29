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
	"github.com/GioNob/ouf-mcp-server/internal/testutil/onboarding"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type pathMandate struct {
	*mandateTestIssuer
	store *csvStore
}

func (g pathMandate) Read(context.Context, analysis.BatchMandateKey) (analysis.BatchMandateView, error) {
	return g.store.start.Mandate.BoundView(), g.store.mandateErr
}

// Simulate only the asynchronous worker and the persistence port. The client
// must obtain the review, revision and class references from the actual SDK.
func (s *csvStore) ReadTableDraft(ctx context.Context, scope analysis.Scope, id, _, sum string, after, limit int, rev int64) (analysis.TableDraft, error) {
	start, err := s.ReadBatchStart(ctx, scope, id, sum)
	if err != nil {
		return analysis.TableDraft{}, err
	}
	d := s.draft
	if s.delayStatus && limit == 0 {
		s.delayStatus = false
		return analysis.TableDraft{}, &analysis.CSVOpeningWait{Decision: orchestration.DecideAttempt(orchestration.AttemptEvent{
			Operation: orchestration.Schedule, SavedDue: time.Now().Add(20 * time.Second),
		})}
	}
	if d.Phase == "DISCOVERY" && d.RowClass.ClassRef != "" {
		s.draft.Phase = "DRAFT"
		s.draft.Revision++
	}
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
	if d.Terms != nil && d.Terms.Active() {
		d.CSVState = "TERMS" // As readCSVTerms does.
	}
	if d.Phase == "DRAFT" && limit > 0 {
		d.Counts.Total = len(s.items)
		if after >= 0 && after+limit >= len(s.items) {
			for _, item := range s.items[:after+1] {
				d.CSVPrevious.Observe(d.Start.CSV, item.Ordinal, item.Name, item.Disposition, item.Search.RemainingSearches(time.Now()))
			}
		}
		for _, item := range s.items {
			if (item.Ordinal <= after || item.Ordinal > after+limit) && item.Disposition.NeedsMeaning() && len(d.OtherMeanings) < analysis.BatchMaxItems {
				d.OtherMeanings = append(d.OtherMeanings, analysis.TableItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition, Sources: item.Search.Sources, RemainingAttempts: item.Search.RemainingSearches(time.Now())})
			}
		}
		for _, item := range s.items[after+1 : min(len(s.items), after+1+limit)] {
			d.Items = append(d.Items, analysis.TableItem{Ordinal: item.Ordinal, Name: item.Name, Disposition: item.Disposition, RemainingAttempts: item.Search.RemainingSearches(time.Now()), SearchedIntents: item.Search.CSVHistory(item.Name)})
		}
	}
	return d, nil
}

func (s *csvStore) ApplyTableCommand(_ context.Context, scope analysis.Scope, id, _, _ string, cmd analysis.TableCommand, _ time.Time) (analysis.TableReceipt, error) {
	d := &s.draft
	if s.searchHit != nil && cmd.Choice == nil && scope == s.scope && id == d.AnalysisID && cmd.Revision == d.Revision {
		var outcomes []analysis.TableChangeOutcome
		if len(cmd.Changes) == 0 {
			return analysis.TableReceipt{}, analysis.ErrInvalid
		}
		for _, c := range cmd.Changes {
			if c.Action != "REFORMULATE" || c.Ordinal == nil || c.Intent == "" {
				return analysis.TableReceipt{}, analysis.ErrInvalid
			}
			item := &s.items[*c.Ordinal]
			out := analysis.TableChangeOutcome{Ordinal: *c.Ordinal, Status: "RECORDED"}
			item.Search = item.Search.CSVReformulate(item.Name, c.Intent, time.Now(), &out)
			outcomes = append(outcomes, out)
			if out.Status == "REJECTED" {
				continue
			}
			if item.Search.Stage != analysis.BatchPublished {
				return analysis.TableReceipt{}, analysis.ErrInvalid
			}
			if item.Name == "sigla" && c.Intent == "abbreviazione" {
				item.Disposition = fixtureCSVProperty(item.Name, s.searchHit, nil)
			}
			item.Search.PublishedSearch = true
		}
		d.Revision++
		return analysis.TableReceipt{AnalysisID: id, ReviewID: d.ReviewID, Revision: d.Revision, Phase: d.Phase, Outcomes: outcomes}, nil
	}
	if scope != s.scope || id != d.AnalysisID || cmd.Revision != d.Revision || cmd.Choice == nil || (cmd.Choice.Action != "ABSTAIN" && (cmd.Choice.Action != "SELECT" || cmd.Choice.ClassRef != d.RowClass.Candidates[0].ClassRef)) {
		return analysis.TableReceipt{}, analysis.ErrConflict
	}
	d.RowClass.ClassRef = cmd.Choice.ClassRef
	d.Phase = "DISCOVERY"
	d.Revision++
	return analysis.TableReceipt{AnalysisID: id, ReviewID: d.ReviewID, Revision: d.Revision, Phase: d.Phase}, nil
}

func checkCSVPath(t *testing.T, svc *orchestration.Service, store *csvStore, p *analysis.CSVPin, header []string, preview onboarding.Profile, class, prop analysis.PublishedMatch, scopes []string, scenario string) {
	search := strings.HasPrefix(scenario, "search")
	local := scenario == "local-path" || scenario == "search-local"
	synctest.Test(t, func(t *testing.T) {
		type obj = nextstep.Object
		p.EligibleFrom = time.Now().Add(-time.Hour)
		store.draft.RowClass = analysis.TableRowClass{Candidates: []analysis.TableClassCandidate{{ClassRef: class.SemanticID, Publication: &class}}}
		for n, name := range header {
			disp := analysis.TableDisposition{Kind: "OPEN"}
			if n == 0 && !search {
				disp = fixtureCSVProperty(name, &prop, nil)
			}
			store.items = append(store.items, analysis.TableReviewItem{Ordinal: n, Name: name, Disposition: disp})
		}
		if local {
			store.items[1].Search.PublishedSearch = true
		}
		if search {
			store.searchHit = &prop
			for i := range store.items {
				store.items[i].Search.PublishedSearch = true
			}
		}
		base := svc.Gateway
		issued := time.Now()
		handoff := uuid.NewString()
		version := 1
		state := "DRAFT"
		proposals, approvals := 0, 0
		var receipt, lostBody, lostKey string
		unknown := false
		publication := uuid.NewString() + ":1:sha256:" + strings.Repeat("a", 64)
		done := recordedCSVStep()
		svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var a obj
			json.Unmarshal(r.Arguments, &a)
			h := store.head
			if h == nil {
				h = &analysis.CSVRevision{} // The opening reads the practice before any proposal.
			}
			switch r.CapabilityID {
			case orchestration.HandoffIssueCapability:
				return batchDecisionOwnerReply(obj{"handoffId": handoff, "state": "PENDING", "pickerUrl": "https://picker.invalid/trusted-human/managed-files/?handoff=" + handoff, "issuedAt": issued, "waitUntil": issued.Add(time.Hour), "observationVersion": "1"})
			case "ouf.managed-source.file.upload":
				return batchDecisionOwnerReply(obj{"handoffId": handoff, "state": "STAGED", "assetId": unitAsset, "observationVersion": "2", "issuedAt": issued, "waitUntil": issued.Add(time.Hour)})
			case "ouf.managed-source.file.profile":
				return batchDecisionOwnerReply(obj{"status": "SUCCEEDED", "assetId": unitAsset, "profileId": p.Unit.ProfileID, "headerConfirmed": true, "unitSummary": obj{"readyUnits": 1, "singleReadyUnitRef": "table:0"}})
			case "ouf.managed-source.preview":
				if a["view"] == "ASSETS" {
					return batchDecisionOwnerReply(obj{"scope": "VERIFIED_TENANT_OWNER", "items": []obj{{"assetId": unitAsset, "workLabel": "CSV · 12:00 · 100 B", "status": "PROFILED"}}, "hasMore": false})
				}
				if a["offset"] == nil {
					return batchDecisionOwnerReply(preview.Page(0, len(header)))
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
				if state == "VERIFYING" {
					version++
					state = "VERIFIED"
					receipt = uuid.NewString()
				}
				if r.RowOperation == orchestration.RowRead {
					state = "PASS"
					var model obj
					json.Unmarshal(h.Basis, &model)
					model = onboarding.Model(model, p.ProfileHash, "PASS")
					return batchDecisionOwnerReply(obj{"analysisId": store.start.ID, "practiceRef": p.PracticeRef, "model": model, "version": version, "next": done, "evidenceVerified": true, "verifiedReceiptRef": receipt, "verifiedCatalog": p.Catalog, "state": state})
				}
				v := obj{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "workflowState": state, "state": state, "version": version, "lockVersion": version, "basisHash": h.BasisHash, "revision": h.Revision, "profileHash": p.ProfileHash, "receiptRef": receipt, "next": done}
				switch state {
				case "IN_REVIEW":
					v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
				case "CHANGES_REQUESTED":
					v["reviewFeedback"] = []obj{{"section": "SEMANTIC", "target": "grain", "reason": "CHANGES_REQUESTED"}}
				case "VISIBLE":
					v["publicationRef"], v["canonicalType"] = publication, "MOD"
				}
				return batchDecisionOwnerReply(v)
			case "urban.object.search":
				if state != "VISIBLE" || a["publicationRef"] != publication || a["practiceRef"] != p.PracticeRef || a["limit"] != float64(1) {
					t.Error("unbound publication")
				}
				return batchDecisionOwnerReply(obj{"publicationRef": publication, "lotId": uuid.NewString(), "sequenceNo": 3, "count": 12, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("a", 64), "state": "VISIBLE"})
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
		selected := false
		var opening string
		var firstPlan time.Time
		plans := 0
		resumed, feedback := false, false
		keys := map[string]bool{}
		call := func(tool string, args obj) (*mcp.CallToolResult, error) {
			t.Helper()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil || !res.IsError || args["rowAction"] != "PROPOSE" {
				return res, err
			}
			body := ownerObject(res)
			if body["code"] != "CSV_PLAN_REQUIRED" {
				return res, nil
			}
			var next obj
			wire, _ := json.Marshal(body["next"])
			if json.Unmarshal(wire, &next) != nil || contract.Validate(next) != nil || next["action"] != "BLOCKED" {
				t.Fatal(body)
			}
			// The text projection masks column names but must preserve the choice.
			textChoice := textError(t, res)["next"].(obj)["alternatives"].([]any)[0].(obj)
			choice := next["alternatives"].([]any)[0].(obj)
			if choice["action"] != "WAIT_FOR_HUMAN" || choice["tool"] != tool || choice["reasonCode"] != "CSV_PLAN_REQUIRED" {
				t.Fatal(choice)
			}
			confirmed := choice["arguments"].(obj)
			if textChoice["arguments"].(obj)["commandKey"] != confirmed["commandKey"] || textChoice["tool"] != tool {
				t.Fatal(textChoice)
			}
			confirmed["csvPlan"] = args["csvPlan"]
			if confirmed["commandKey"] == args["commandKey"] || schemas[tool].Validate(confirmed) != nil {
				t.Fatal(confirmed)
			}
			return session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: confirmed})
		}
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
			res, err := call(tool, args)
			if err != nil || res.IsError {
				t.Fatalf("step %d %s: %v %v", n, tool, err, res)
			}
			body := ownerObject(res)
			if body["analysisId"] != nil && body["basisHash"] != nil && body["revision"] != nil && body["revisionScope"] != "ROW_MODEL" {
				t.Fatal("missing row model revision scope", tool)
			}
			if search && proposals == 1 {
				if tool != "source.analysis.decide" || store.items[0].Search.Reformulations != 1 {
					t.Fatal("proposal without search")
				}
				session.Close()
				return
			}
			if local && proposals == 1 {
				if tool != "source.analysis.decide" || store.head == nil || !strings.Contains(string(store.head.Basis), "LOCAL_KEY") || strings.Contains(string(store.head.Basis), "discarded") {
					t.Fatal("missing local choice")
				}
				session.Close()
				return
			}
			step = checkNext(t, contract, res)
			guidedBody(t, step["userMessage"].(string))
			if args["rowClassChoice"] != nil {
				store.delayStatus = scenario == "path"
				if step["action"] != "POLL" || step["reasonCode"] != "ANALYSIS_RUNNING" || step["tool"] != "ouf.wait" {
					t.Fatal(step)
				}
			}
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
				feedback = len(items) > 0 && items[0].(obj)["question"] == "Hai chiesto di cambiare cosa rappresenta una riga. Che cosa descrive?" && items[0].(obj)["reason"] == "CHANGES_REQUESTED" && items[0].(obj)["comment"] == nil
			}
			switch step["action"] {
			case "BLOCKED":
				options, _ := step["alternatives"].([]any)
				if step["actor"] != "AGENT" || len(options) == 0 {
					t.Fatal(step)
				}
				for _, v := range options {
					opt := v.(obj)
					if opt["action"] == "WAIT_FOR_HUMAN" && opt["tool"] == nil {
						continue
					}
					tool := opt["tool"].(string)
					args := opt["arguments"].(obj)
					if step["reasonCode"] == "CSV_PLAN_REQUIRED" && opt["action"] == "WAIT_FOR_HUMAN" && args["rowAction"] == "PROPOSE" {
						draft := body["tableDraft"].(obj)
						if args["commandKey"] != draft["proposalKey"] || args["csvPlan"] != nil {
							t.Fatal("invalid plan request", opt)
						}
						name := draft["items"].([]any)[0].(obj)["name"]
						args["csvPlan"] = obj{"grain": "unit", "reason": "Identità della riga", "key": []any{name}}
					}
					if opt["intentHint"] != nil {
						raw, _ := json.Marshal(args)
						args = nil
						if err := json.Unmarshal(raw, &args); err != nil {
							t.Fatal(err)
						}
						for _, v := range args["decisions"].([]any) {
							v.(obj)["intent"] = "riferimento"
						}
					}
					if schemas[tool] == nil || schemas[tool].Validate(args) != nil {
						t.Fatal("unusable alternative", opt)
					}
				}
				draft, ok := body["tableDraft"].(obj)
				if !ok {
					t.Fatal("no current draft", step)
				}
				switch step["reasonCode"] {
				case "CSV_RECORD_PROPERTY_REQUIRED":
					if !search {
						t.Fatal(step)
					}
					items := draft["items"].([]any)
					// The search-only path takes every step from the SDK. The rejection
					// variants also exercise a client that sends an early proposal.
					if _, ok := draft["proposalKey"]; ok {
						t.Fatal("empty draft offered proposal")
					}
					steps := []obj{step}
					if scenario != "search" {
						probe := obj{"analysisId": body["analysisId"], "expectedRevision": body["revision"], "commandKey": uuid.NewString(), "rowAction": "PROPOSE", "csvPlan": obj{"grain": "unit", "key": []any{items[0].(obj)["name"]}, "reason": "Identità della riga"}}
						rejected, err := call("source.analysis.decide", probe)
						if err != nil || !rejected.IsError {
							t.Fatal("accepted empty draft", err)
						}
						failure := ownerObject(rejected)
						if local && failure["code"] != "CSV_RECORD_PROPERTY_REQUIRED" || !local && failure["code"] != "CSV_KEY_PROPERTY_REQUIRED" {
							t.Fatal(failure)
						}
						steps = append(steps, failure["next"].(obj))
					}
					for _, next := range steps {
						raw, _ := json.Marshal(next)
						var checked obj
						if json.Unmarshal(raw, &checked) != nil || contract.Validate(checked) != nil {
							t.Fatal(next)
						}
						step = nil
						for _, v := range checked["alternatives"].([]any) {
							opt := v.(obj)
							if opt["intentHint"] != nil && opt["tool"] == "source.analysis.decide" {
								step = opt
								break
							}
						}
						if step == nil {
							t.Fatal("no search", next)
						}
					}
					a := step["arguments"].(obj)
					var changes []obj
					for _, v := range a["decisions"].([]any) {
						change := v.(obj)
						if change["action"] != "REFORMULATE" || change["intent"] != nil {
							t.Fatal(change)
						}
						name := items[int(change["ordinal"].(float64))].(obj)["name"]
						switch name {
						case "sigla":
							change["intent"] = "abbreviazione"
						case "voce":
							change["intent"] = "elemento"
						default:
							continue
						}
						changes = append(changes, change)
					}
					if len(changes) != 2 {
						t.Fatal("missing columns", changes)
					}
					a["decisions"] = changes
				case "TABLE_ROW_CLASS_REQUIRED":
					// Without missing terms no search can follow a postponement.
					if options[len(options)-1].(obj)["action"] != "WAIT_FOR_HUMAN" || !strings.Contains(step["userMessage"].(string), "solo le classi già offerte") {
						t.Fatal(options)
					}
					step = options[0].(obj)
					if choice := step["arguments"].(obj)["rowClassChoice"].(obj); choice["action"] != "SELECT" {
						t.Fatal(choice)
					}
					selected = true
				case "CSV_PLAN_REQUIRED":
					if search {
						items := draft["items"].([]any)
						if items[0].(obj)["disposition"].(obj)["kind"] != "PUBLISHED" || items[2].(obj)["remainingAttempts"] != json.Number("6") {
							t.Fatal(items)
						}
						if scenario == "search-local" {
							// A repeated term is rejected with the complete column history.
							var opt obj
							for _, o := range options {
								if o.(obj)["intentHint"] != nil {
									opt = o.(obj)
								}
							}
							a := opt["arguments"].(obj)
							a["decisions"] = []obj{{"ordinal": items[2].(obj)["ordinal"], "action": "REFORMULATE", "intent": "  ELEMENTO "}}
							res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: opt["tool"].(string), Arguments: a})
							if err != nil || res.IsError {
								t.Fatal(err, res)
							}
							out := ownerObject(res)["decisions"].([]any)[0].(obj)
							history, _ := out["searchedIntents"].([]any)
							if out["status"] != "REJECTED" || out["reasonCode"] != "CSV_SEARCH_REPEATED" || len(history) != 2 || history[0] != "voce" || history[1] != "elemento" {
								t.Fatal(out)
							}
							if checkNext(t, contract, res)["tool"] != "source.analysis.read" {
								t.Fatal(res)
							}
							session.Close()
							return
						}
					}
					name := draft["items"].([]any)[0].(obj)["name"]
					reading := obj{"grain": "unit", "reason": "Identità della riga", "key": []any{name}}
					if feedback {
						reading["grain"] = "record"
						reading["answer"] = "Precisato il significato della riga."
					}
					step = options[0].(obj)
					step["arguments"].(obj)["csvPlan"] = reading
					if !feedback && !search {
						other := class
						other.SemanticID += "Other"
						other.RevisionID = uuid.NewString()
						store.draft.RowClass.Candidates = append(store.draft.RowClass.Candidates, analysis.TableClassCandidate{ClassRef: other.SemanticID, Publication: &other})
						reading["key"] = []any{header[1]}
						res, err := call("source.analysis.decide", step["arguments"].(obj))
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
							if opt["intentHint"] != nil {
								for _, v := range a["decisions"].([]any) {
									change := v.(obj)
									if change["intent"] != nil {
										t.Fatal(change)
									}
									change["intent"] = "riferimento"
								}
							}
							if opt["tool"] != "source.analysis.decide" || schemas["source.analysis.decide"].Validate(a) != nil || a["expectedRevision"] != float64(store.draft.Revision) || a["analysisId"] != body["analysisId"] || a["commandKey"] == draft["proposalKey"] {
								t.Fatal(opt)
							}
							if plan, ok := a["csvPlan"].(obj); ok {
								if plan["fields"] != nil {
									if !local || !strings.Contains(fix["userMessage"].(string), "senza pubblicarla") {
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
						if local {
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
				if plans != 2 || !selected || approvals != 1 || !unknown || !feedback || !resumed || proposals != 2 || step["reasonCode"] != "READ_VERIFIED" || !strings.Contains(step["userMessage"].(string), "12 elementi") {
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
			nextstep.Guide(next)
			step := wire(next)
			guidedBody(t, step["userMessage"].(string))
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
				if opt["intentHint"] != nil {
					continue
				}
				if schemas[tool] == nil || schemas[tool].Validate(opt["arguments"]) != nil {
					t.Fatal("invalid continuation", state, opt)
				}
			}
		}
	}
}
