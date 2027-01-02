package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/adapter/postgres"
	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (s *csvStore) CSVAnalysis(_ context.Context, scope analysis.Scope, practice, source string) (string, error) {
	if s.savedPlan != nil {
		if err := s.savedPlan(); err != nil {
			return "", err
		}
	}
	if scope != s.scope || practice != s.start.CSV.Pin.PracticeRef || source != s.start.CSV.Pin.SourceID {
		return "", analysis.ErrScope
	}
	return s.start.ID, nil
}
func (s *csvStore) CSVForAssets(_ context.Context, scope analysis.Scope, assets []string) (map[string]string, error) {
	if scope != s.scope || len(assets) != 1 || assets[0] != s.start.Profile.AssetID {
		return nil, analysis.ErrScope
	}
	return map[string]string{assets[0]: s.start.ID}, nil
}
func (*csvStore) PinFileRowModel(context.Context, analysis.Scope, string, analysis.BatchStart, string) (string, error) {
	panic("CSV already has a model")
}
func (*csvStore) ChargeWait(context.Context, orchestration.Identity, string, int) error { return nil }
func (*csvStore) ClaimWaitRead(context.Context, orchestration.Identity, string, time.Duration, time.Time) (time.Duration, error) {
	return 0, nil
}

func checkCSVChat(t *testing.T, svc *orchestration.Service, store *csvStore, i orchestration.Identity, mode string) {
	run := func(t *testing.T) {
		start := store.start
		if mode != "postgres" {
			start.CSV.Pin.EligibleFrom = time.Now().Add(-time.Hour)
		}
		store.draft.Start = start
		p := start.CSV.Pin
		if start.Authority != analysis.BatchAuthorityBinding(i) || start.CSV.Validate(i.TenantID, start.Profile) != nil {
			t.Fatal("invalid fixture")
		}
		r := store.head
		r.Started, r.OwnerVersion, r.State, r.PublicationRef, r.CanonicalType = time.Now(), 3, "PASS", "", ""
		pub := uuid.NewString() + ":1:sha256:" + strings.Repeat("b", 64)
		openColumns := -1
		missing := true
		count := 1
		lotID := uuid.NewString()
		var receipt []byte
		var published any
		state := "PASS"
		comparison := mode != "next-only"
		var keys []string
		started, ready := false, false
		expired := false
		ownerKey := uuid.NewString()
		version := 3
		progress := func() (orchestration.GatewayResponse, error) {
			v := nextstep.Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "state": state, "version": version, "lockVersion": version, "basisHash": r.BasisHash, "revision": r.Revision, "profileHash": p.ProfileHash, "receiptRef": r.Receipt, "next": nextstep.Object{"action": "DONE", "contract": "ouf.next-step.v1"}}
			if comparison && state == "PASS" {
				v["state"] = "VERIFIED"
				v["missingSections"], v["reasonCode"] = []string{"udp.resolution", "udp.materialization"}, "EXECUTION_PROPOSAL_REQUIRED"
				step := nextstep.Object{"contract": "ouf.next-step.v1", "action": "CALL_TOOL", "reasonCode": "PREPARE_SOURCE_REVIEW", "tool": "source.onboarding.review.prepare", "userMessage": "Confronta il file con l’elenco e prepara la scheda.", "arguments": nextstep.Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef, "analysisId": start.ID, "unitProfileRef": p.Unit, "expectedVersion": version, "commandKey": ownerKey}}
				if started && !ready {
					code, delay, limit := "CSV_VERIFYING", 5, 900
					if mode == "comparison-service" {
						code, delay, limit = "CSV_SERVICE_WAIT", 60, 3600
					}
					step = nextstep.Object{"contract": "ouf.next-step.v1", "action": "POLL", "reasonCode": code, "tool": "source.onboarding.read", "userMessage": "Sto confrontando il file con i dati pubblicati.", "arguments": nextstep.Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}, "pollAfterSeconds": delay, "deadline": time.Now().Add(time.Duration(limit) * time.Second), "terminalStates": []string{"VERIFIED", "BLOCKED", "STALE"}}
				}
				v["next"] = step
			}
			if comparison && state == "HELD" {
				v["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "BLOCKED", "reasonCode": "CSV_COMPARISON_ENDED", "responsibility": "OPERATOR", "userMessage": "Confronto interrotto."}
			}
			if state == "STALE" {
				delete(v, "receiptRef")
			}
			if state == "IN_REVIEW" && expired {
				v["challengeStatus"], v["expiresAt"], v["challengeExpired"], v["challengeRenewable"] = "EXPIRED", time.Now().Add(-time.Minute), true, true
			} else if state == "IN_REVIEW" {
				v["heldRows"], v["rowCount"] = 8, 301
				v["reviewUrl"], v["expiresAt"], v["challengeStatus"], v["humanReviewPending"] = "https://review.invalid/card", time.Now().Add(time.Hour), "CREATED", true
			}
			if state == "CHANGES_REQUESTED" {
				notes := []analysis.CSVFeedback{{Section: "FIELD", Reason: "CHANGES_REQUESTED", Target: store.items[0].Name}}
				for n := range 9 {
					notes = append(notes, analysis.CSVFeedback{Section: "SEMANTIC", Target: "grain", Reason: "CHANGES_REQUESTED", Comment: "Osservazione " + string(rune('a'+n))})
				}
				v["reviewFeedback"] = notes
			}
			if state == "VISIBLE" {
				v["publicationRef"], v["canonicalType"] = pub, "MOD"
			}
			return batchDecisionOwnerReply(v)
		}
		var differentProfile bool
		svc.Gateway = worksheetBatchGateway(func(req orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			var args nextstep.Object
			if json.Unmarshal(req.Arguments, &args) != nil {
				t.Error("invalid request")
			}
			switch req.CapabilityID {
			case "ouf.managed-source.preview":
				if args["view"] != "ASSETS" {
					t.Fatal("unexpected preview")
				}
				item := nextstep.Object{"assetId": p.AssetID, "status": "PROFILED", "workLabel": "CSV · 12:00 · 100 B", "profileId": p.Unit.ProfileID}
				if differentProfile {
					item["profileId"] = uuid.NewString()
					item["analysisId"] = "external"
				}
				return batchDecisionOwnerReply(nextstep.Object{"items": []nextstep.Object{item}, "hasMore": false})
			case "ouf.onboarding.row-model.pin.read":
				if req.RowOperation != orchestration.RowPin || len(args) != 2 || args["profileId"] != p.Unit.ProfileID || args["profileVersion"] != float64(p.Unit.Version) {
					t.Error("pin")
				}
				raw, _ := json.Marshal(p)
				return orchestration.GatewayResponse{Body: raw, Status: 200}, nil
			case "ouf.managed-source.onboarding.read":
				if req.RowOperation == orchestration.RowRead && state == "VISIBLE" {
					if args["view"] != "ROW_MODEL" || args["practiceRef"] != p.PracticeRef || args["batchId"] != start.ID || args["analysisId"] != start.CSV.ModelID {
						t.Fatal("unbound publication read")
					}
					body := nextstep.Object{"state": "PASS", "version": version, "practiceRef": p.PracticeRef, "analysisId": start.ID, "evidenceVerified": true, "next": nextstep.Object{"action": "DONE", "contract": "ouf.next-step.v1"}}
					if openColumns >= 0 {
						body["publicColumns"] = openColumns
						body["visibilityUrl"] = published
						if openColumns == 0 {
							body["closedByOther"] = "2026-12-25T10:00:00Z"
						}
					}
					if published != nil {
						body["publishedDataUrl"] = published
					}
					return batchDecisionOwnerReply(body)
				}
				if len(args) != 2 || args["sourceId"] != p.SourceID || args["onboardingVersionId"] != p.PracticeRef {
					t.Error("read")
				}
				return progress()
			case "ouf.managed-source.onboarding.review.prepare":
				binding, _ := args["rowModelBinding"].(nextstep.Object)
				if state != "PASS" && !expired || len(args) != 6 || len(binding) != 3 || binding["batchId"] != start.ID || binding["analysisId"] != start.CSV.ModelID || binding["contract"] != "ouf.row-model.v2" || args["sourceId"] != p.SourceID || args["onboardingVersionId"] != p.PracticeRef || args["expectedVersion"] != float64(version) || args["unitProfileRef"] == nil || args["commandKey"] != req.IdempotencyKey {
					t.Error("review", args)
				}
				keys = append(keys, req.IdempotencyKey)
				if comparison && !ready {
					started = true
					return progress()
				}
				expired = false
				state = "IN_REVIEW"
				version++
				return progress()
			case "urban.object.search":
				if state != "VISIBLE" || len(args) != 5 || args["sourceId"] != p.SourceID || args["practiceRef"] != p.PracticeRef || args["canonicalType"] != "MOD" || args["publicationRef"] != pub || args["limit"] != float64(1) {
					t.Error("unbound search", args)
				}
				if missing {
					missing = false
					return orchestration.GatewayResponse{Status: 404, Problem: &orchestration.Problem{Status: 404, Code: "PRIVATE"}}, nil
				}
				return batchDecisionOwnerReply(nextstep.Object{"publicationRef": pub, "lotId": lotID, "sequenceNo": 3, "count": count, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("a", 64), "state": "VISIBLE"})
			}
			t.Error("unexpected operation", req.CapabilityID)
			return orchestration.GatewayResponse{}, analysis.ErrScope
		})
		open := func() *mcp.ClientSession {
			scope := analysis.IdentityScope(i)
			granted := strings.Join(i.Scopes, " ")
			handler := revisionHandlerForScope(t, svc, scope, granted, mandateTestIngress(t, csvMandate{&mandateTestIssuer{}, start.Mandate.BoundView()}, scope, granted, true))
			return connectRevisionSession(t, "http://fixture.invalid", &http.Client{Transport: inProcessMCPTransport{handler}})
		}
		session := open()
		contract := nextContract(t)
		next := nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}}
		checkDelayed := func(client *mcp.ClientSession, capability, tool string, args any, direct nextstep.Object) {
			t.Helper()
			store.delayRead = capability

			res, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
			if err != nil {
				t.Fatal(err)
			}
			poll := checkNext(t, contract, res)
			if poll["tool"] != "ouf.wait" {
				t.Fatal(poll)
			}
			res, err = client.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: poll["arguments"]})
			if err != nil {
				t.Fatal(err)
			}
			if got := checkNext(t, contract, res); !reflect.DeepEqual(got, direct) {
				t.Errorf("wait %v, direct %v", got, direct)
			}
		}
		call := func(want string) {
			t.Helper()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: next["tool"].(string), Arguments: next["arguments"]})
			if err != nil {
				t.Fatal(err)
			}
			if res.IsError && ownerObject(res)["code"] != "CSV_GENERATION_NOT_VISIBLE" {
				t.Fatalf("%v %v", state, ownerObject(res))
			}
			next = checkNext(t, contract, res)
			if mode == "postgres" {
				store.head, err = svc.Admission.(*postgres.Store).CSVHead(t.Context(), analysis.IdentityScope(i), start.ID)
				if err != nil || store.head == nil {
					t.Fatal("postgres checkpoint", err)
				}
			}
			if next["reasonCode"] == "READ_VERIFIED" {
				receipt, err = json.Marshal(res)
				if err != nil {
					t.Fatal("cannot serialize receipt")
				}
			}
			if next["action"] != want || next["userMessage"] == "" {
				t.Fatal(state, want, next["action"], next["reasonCode"])
			}
		}
		read := next
		call("CALL_TOOL")
		first := next
		if !comparison {
			// Same binding and version, before either command is dispatched.
			t.Setenv(manifest.CSVVersionSetting, "true")
			next = read
			call("CALL_TOOL")
			if first["arguments"].(nextstep.Object)["commandKey"] != next["arguments"].(nextstep.Object)["commandKey"] {
				t.Fatal("changed legacy key")
			}
			t.Setenv(manifest.CSVVersionSetting, "false")
			next = first
		}
		if comparison && mode != "postgres" {
			original := next["arguments"].(nextstep.Object)["commandKey"]
			session.Close()
			session = open()
			next = read
			call("CALL_TOOL")
			if next["arguments"].(nextstep.Object)["commandKey"] != original {
				t.Fatal("unissued preparation changed")
			}
		}
		call("CALL_TOOL")
		if comparison {
			direct := func(want string) {
				t.Helper()
				saved := next
				next = nextstep.Object{"tool": "source.onboarding.read", "arguments": nextstep.Object{"sourceId": p.SourceID, "onboardingVersionId": p.PracticeRef}}
				call(want)
				if want == "CALL_TOOL" && next["tool"] != "source.analysis.read" || want == "POLL" && !strings.Contains(next["userMessage"].(string), "confront") {
					t.Fatal(next)
				}
				next = saved
			}
			restart := func() {
				session.Close()
				raw, _ := json.Marshal(store.head)
				store.head = nil
				if json.Unmarshal(raw, &store.head) != nil {
					t.Fatal("checkpoint")
				}
				session = open()
			}
			restart()
			if mode == "comparison-unknown" {
				store.Attempt(store.proposalID).AttemptState = "UNKNOWN"
				ready = true
				call("CALL_TOOL")
				if next["arguments"].(nextstep.Object)["commandKey"] != keys[0] || store.head.Releases != 0 {
					t.Fatal("rotated unknown")
				}
				session.Close()
				return
			}
			if mode != "comparison-fast" {
				polls := 3
				if mode == "postgres" {
					polls = 1
				} else {
					direct("POLL")
				}
				for range polls {
					before := time.Now()
					call("POLL")
					if len(keys) != 1 || store.head.Due.IsZero() {
						t.Fatal("comparison wait", keys)
					}
					if mode == "comparison-service" && (!store.head.OwnerWait || store.head.Due.Before(before.Add(time.Minute))) {
						t.Fatal("service wait shortened")
					}
					time.Sleep(time.Until(store.head.Due))
					restart()
				}
			}
			if mode == "comparison-ended" {
				state = "HELD"
				direct("BLOCKED")
				next = nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}}
				call("BLOCKED")
				if store.head.ExecutionStop != analysis.CSVComparisonEnded || !store.head.Due.IsZero() || len(keys) != 1 {
					t.Fatal("lost stop")
				}
				session.Close()
				return
			}
			if mode == "comparison-service" {
				// Reopen chat after the owner's short poll window has expired.
				time.Sleep(2 * time.Hour)
				restart()
				next = read
			}
			ready = true
			if mode == "comparison-fast" {
				// A stale client can reproduce the old loop. The lookup must
				// leave the successful admission and its key intact.
				old, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: first["tool"].(string), Arguments: first["arguments"]})
				if err != nil || ownerObject(old)["code"] != "SOURCE_REVIEW_READ_REQUIRED" || len(keys) != 1 {
					t.Fatal("old key did not replay", err)
				}
			}
			if mode != "postgres" {
				direct("CALL_TOOL")
			}
			call("CALL_TOOL")
			if next["tool"] == "source.analysis.read" {
				restart()
				call("CALL_TOOL")
			}
			if next["tool"] != "source.onboarding.review.prepare" {
				t.Fatal(next["tool"], next["reasonCode"], store.head.Releases, store.head.Comparison)
			}
			if len(keys) != 1 || next["arguments"].(nextstep.Object)["commandKey"] == keys[0] {
				t.Fatal("ready reuses the successful attempt without a card")
			}
			if mode != "postgres" {
				current := next["arguments"].(nextstep.Object)["commandKey"]
				restart()
				next = read
				call("CALL_TOOL")
				if next["arguments"].(nextstep.Object)["commandKey"] != current || store.head.Releases != 1 {
					t.Fatal("ready read changed the key twice")
				}
			}
			restart()
			call("CALL_TOOL")
			restart()
			if len(keys) != 2 {
				t.Fatal("preparations", keys, next["tool"], next["reasonCode"], store.head.Releases, store.head.Comparison)
			}
		}
		call("WAIT_FOR_HUMAN")
		wantReview := "La scheda nella THS è pronta per la tua decisione."
		if p.Verification == "" {
			wantReview += " 8 righe su 301 restano in quarantena. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina."
		}
		wantReview += "\nLink: https://review.invalid/card\nAdesso: apri il link, fai la revisione della proposta, poi torna qui e scrivi «fatto»"
		if msg := next["userMessage"]; msg != wantReview {
			t.Error(msg)
		}
		if mode == "postgres" {
			session.Close()
			if store.head.State != "IN_REVIEW" || store.head.Releases != 1 {
				t.Fatal("missing durable review")
			}
			return
		}
		if comparison {
			expired = true
			next = nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}}
			call("CALL_TOOL")
			call("CALL_TOOL")
			call("WAIT_FOR_HUMAN")
			if len(keys) != 3 || keys[2] == keys[1] || store.head.Releases != 1 {
				t.Fatal("renewal", keys)
			}
			if mode == "comparison-fast" {
				// The corrected proposal has passed a new verification.
				fresh := *r
				version += 2
				fresh.Revision++
				fresh.CommandKey, fresh.Receipt, fresh.OwnerVersion = uuid.NewString(), uuid.NewString(), int64(version)
				r, store.head = &fresh, &fresh
				state, started, ready, next = "PASS", false, false, read
				call("CALL_TOOL")
				call("CALL_TOOL")
				ready = true
				call("CALL_TOOL")
				call("CALL_TOOL")
				call("WAIT_FOR_HUMAN")
				if len(keys) != 5 || store.head.Releases != 1 || store.head.Revision != fresh.Revision {
					t.Fatal("new revision", keys)
				}
			}
			session.Close()
			return
		}
		func() {
			saved, head, draft := p, *store.head, store.draft
			defer func() { p, store.head, store.draft = saved, &head, draft; state = "IN_REVIEW"; version-- }()
			store.head.State = "CHANGES_REQUESTED"
			store.head.Feedback = make([]analysis.CSVFeedback, 10)
			for i := range store.head.Feedback {
				store.head.Feedback[i] = analysis.CSVFeedback{Section: "SEMANTIC", Target: "grain", Comment: "Revisione precedente"}
			}
			state = "STALE"
			version++
			p.Version++
			p.Generation = "urn:ouf:catalog:next"
			p.Catalog.Hash = "sha256:" + strings.Repeat("c", 64)
			p.Catalog.PublicationSetID = uuid.NewString()
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]})
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			step := checkNext(t, contract, res)
			if store.draft.Phase != "ROW_CLASSES" || step["action"] != "POLL" || step["tool"] != "ouf.wait" {
				t.Fatal("stale continuation", step)
			}
		}()
		// Two reads of the same change must both bring the notes to the agent.
		for _, overtaken := range []bool{false, true} {
			func() {
				saved := *store.head
				savedNext := next
				defer func() { store.head = &saved; next = savedNext; state = "IN_REVIEW"; version-- }()
				state = "CHANGES_REQUESTED"
				version++
				store.overtaken = overtaken
				res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]})
				if err != nil {
					t.Fatal(err)
				}
				step := ownerObject(res)["next"].(nextstep.Object)
				if !overtaken {
					step = checkNext(t, contract, res)
				} else {
					// The short text of an error carries the same call, without its contract.
					text, _ := textError(t, res)["next"].(nextstep.Object)
					args, _ := step["arguments"].(nextstep.Object)
					if contract.Validate(step) != nil || step["tool"] != "source.analysis.read" || text["tool"] != step["tool"] || !reflect.DeepEqual(text["arguments"], step["arguments"]) {
						t.Fatal("overtaken answer", text, step)
					}
					if store.overtaken || !res.IsError || len(args) != 2 || args["view"] != "ROW_MODEL" || args["analysisId"] != start.ID {
						t.Fatal("overtaken read", step)
					}
					args["expectedRevision"] = float64(saved.Revision)
				}
				var notes int
				for n := 0; n < 5; n++ {
					args, _ := step["arguments"].(nextstep.Object)
					if args["view"] == "TABLE_DRAFT" {
						break
					}
					if step["tool"] != "source.analysis.read" || args["view"] != "ROW_MODEL" || args["analysisId"] != start.ID || args["expectedRevision"] != float64(saved.Revision) || n == 0 && args["offset"] != nil && args["offset"] != float64(0) {
						t.Error(step)
						return
					}
					page, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.analysis.read", Arguments: args})
					if err != nil || page.IsError {
						t.Fatal(page, err)
					}
					for _, v := range ownerObject(page)["data"].(nextstep.Object)["items"].([]any) {
						if f := v.(nextstep.Object); f["section"] != nil {
							if f["question"] == nil || f["question"] == "" || f["comment"] != nil || f["reason"] != "CHANGES_REQUESTED" {
								t.Fatal("empty question")
							}
							notes++
						}
					}
					step = checkNext(t, contract, page)
				}
				if notes != 10 || step["arguments"].(nextstep.Object)["view"] != "TABLE_DRAFT" {
					t.Fatal("lost feedback", notes, step)
				}
			}()
		}
		func() {
			fresh := open()
			defer fresh.Close()
			res, err := fresh.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.file.preview", Arguments: nextstep.Object{"view": "ASSETS"}})
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			step := checkNext(t, contract, res)
			args, _ := step["arguments"].(nextstep.Object)
			if step["tool"] != "source.analysis.read" || args["analysisId"] != start.ID || args["view"] != "STATUS" {
				t.Error("no resume", step)
			}
			checkDelayed(fresh, "ouf.managed-source.preview", "source.file.preview", nextstep.Object{"view": "ASSETS"}, step)
			differentProfile = true
			res, err = fresh.CallTool(t.Context(), &mcp.CallToolParams{Name: "source.file.preview", Arguments: nextstep.Object{"view": "ASSETS"}})
			if err != nil || res.IsError {
				t.Fatal(err, res)
			}
			step = checkNext(t, contract, res)
			if step["tool"] == "source.analysis.read" || ownerObject(res)["items"].([]any)[0].(nextstep.Object)["analysisId"] != nil {
				t.Error("unverified asset resumed")
			}
			differentProfile = false
		}()
		for _, phase := range []string{"APPROVED", "CANDIDATE_FROZEN", "RESERVED", "COMPATIBLE", "PUBLISHED", "INSTALLED", "AUTHORIZED", "RUNNING", "OUTCOME_READY", "DELIVERED"} {
			state = phase
			version++
			if state == "PUBLISHED" {
				session.Close()
				session = open()
			}
			call("POLL")
		}
		state = "HELD"
		version++
		call("POLL")
		if store.head.Due.IsZero() || !strings.Contains(next["userMessage"].(string), "Ricontrollo") {
			t.Fatal("held", next)
		}
		time.Sleep(time.Until(store.head.Due))
		state = "DELIVERED"
		call("POLL")
		func() {
			saved, step := *store.head, next
			defer func() { store.head = &saved; next = step }()
			state = "BLOCKED"
			call("BLOCKED")
			if !strings.Contains(next["userMessage"].(string), "responsabile della fonte") || analysis.CSVEditable(store.head.State) {
				t.Fatal(next)
			}
		}()
		state = "VISIBLE"
		version++
		call("CALL_TOOL")
		search := next
		for _, setting := range []string{"true", "false"} {
			t.Setenv(manifest.CodelistSetting, setting)
			next, missing = search, true
			call("DONE")
			if missing || next["reasonCode"] != "READ_VERIFIED" {
				t.Fatal(next)
			}
		}

		session.Close()
		session = open()
		next = nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}}
		call("CALL_TOOL")
		call("DONE")
		const prefix = "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere "
		if next["userMessage"] != prefix+"1 elemento.\nAdesso: hai finito" {
			t.Fatal("count inferred without owner", next)
		}
		legacy := string(receipt)

		link := "https://review.invalid/trusted-human/published-data/?practice=" + p.PracticeRef
		published = link
		for _, openColumns = range []int{1, 0} {
			next = search
			call("DONE")
			msg := next["userMessage"].(string)
			if strings.Contains(msg, "Una colonna è pubblica") != (openColumns == 1) || strings.Contains(msg, "Nessuna colonna è pubblica") != (openColumns == 0) || strings.Contains(msg, "Il 25/12 un collega autorizzato") != (openColumns == 0) || !strings.HasSuffix(msg, link+"\nAdesso: hai finito") {
				t.Fatal(msg)
			}
		}
		openColumns = -1
		for _, tc := range []struct {
			field any
			n     int
			want  string
		}{
			{strings.Replace(link, "review.invalid", "other.invalid", 1), 1, "1 elemento."},
			{link + strings.Repeat("x", 401), 1, "1 elemento."},
			{true, 1, "1 elemento."},
			{strings.Replace(link, p.PracticeRef, uuid.NewString(), 1), 1, "1 elemento."},
			{link, 1, "1 elemento. La pubblicazione su internet non è attiva in questa installazione. Puoi vedere i dati qui: " + link},
			{link, 240, "240 elementi. La pubblicazione su internet non è attiva in questa installazione. Puoi vedere i dati qui: " + link},
			{nil, 1, "1 elemento."},
		} {
			session.Close()
			session = open()
			published, count = tc.field, tc.n
			next = nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": start.ID, "view": "ROW_MODEL"}}
			call("CALL_TOOL")
			call("DONE")
			if tc.field == link {
				checkDelayed(session, "urban.object.search", "urban.object.search", search["arguments"], next)
			}
			if next["reasonCode"] != "READ_VERIFIED" || next["userMessage"] != prefix+tc.want+"\nAdesso: hai finito" || tc.want == "1 elemento." && string(receipt) != legacy {
				t.Error("unexpected published data receipt")
			}
		}
		session.Close()
	}
	if mode == "postgres" {
		run(t)
	} else {
		synctest.Test(t, run)
	}
}
