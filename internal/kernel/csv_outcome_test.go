package kernel

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func csvOutcomeSettings(t *testing.T, more ...string) {
	for _, k := range append(more, manifest.RowModelSetting, manifest.RowModelV2Setting, manifest.CSVMissingTermsSetting, manifest.CSVLocalKeySetting, analysis.FileUnitBatchSetting) {
		t.Setenv(k, "true")
	}
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
}

// Whoever loads a file is told, with the last message, what is missing from
// the published data. An owner that sends no counts changes nothing.
func TestCSVOutcomeReachesTheChat(t *testing.T) {
	const loaded = "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere 300 elementi. Le colonne pubbliche sono 2."
	for name, tc := range map[string]struct {
		owner nextstep.Object
		want  string
	}{
		"older owner": {nil, ""},
		"held":        {nextstep.Object{"excluded": 5, "heldRows": 4}, " Righe in quarantena: 4. Altre righe non caricate: 1."},
		"clean":       {nextstep.Object{"represented": 300, "excluded": 0, "anomalies": 0, "blocks": 0, "unreadable": 0, "pendingSummary": nextstep.Object{"codes": 0, "occurrences": 0}}, ""},
		"anomalies":   {nextstep.Object{"represented": 300, "excluded": 0, "anomalies": 7}, ""},
		"unreadable":  {nextstep.Object{"represented": 300, "excluded": 0, "anomalies": 2, "unreadable": 2}, " 2 celle illeggibili lasciate vuote. Controlla i formati nel file originale."},
		"all":         {nextstep.Object{"represented": 300, "excluded": 3, "unreadable": 2, "pendingSummary": nextstep.Object{"codes": 12, "occurrences": 40}}, " Righe escluse: 3. 2 celle illeggibili lasciate vuote. Valori dubbi al caricamento: 12."},
		"malformed":   {nextstep.Object{"excluded": "RSSMRA80A01H501U", "unreadable": -1, "pendingSummary": []any{"RSSMRA80A01H501U"}}, ""},
	} {
		for _, links := range []bool{false, true} {
			t.Run(name+map[bool]string{true: "/links"}[links], func(t *testing.T) {
				csvOutcomeSettings(t)
				if links {
					t.Setenv(manifest.CSVPublicLinksSetting, "true")
				}
				synctest.Test(t, func(t *testing.T) {
					const rows, related = "urban.object.search", "urban.object.related_search"
					table := newJourney(t, "tutti", 1)
					store, pin := table.store, table.store.start.CSV.Pin
					basis := "sha256:" + analysis.Digest("basis")
					store.head = &analysis.CSVRevision{State: "RUNNING", Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 1, OwnerVersion: 2, BasisHash: basis, Started: time.Now(), Reading: &analysis.CSVReading{},
						Basis: json.RawMessage(`{"plan":{"nodes":[{}],"leaves":[{"action":"INCLUDE","dataAccessLabel":"OPEN"},{"action":"INCLUDE","dataAccessLabel":"OPEN"},{"action":"INCLUDE","dataAccessLabel":"RESTRICTED"}]}}`)}
					link := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
					practice := practiceReply(table, basis, "VISIBLE", 1)
					practice["message"] = "RSSMRA80A01H501U"
					for k, v := range tc.owner {
						practice[k] = v
					}
					busy, denied := true, false
					table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						switch {
						case r.CapabilityID == rows && denied:
							return orchestration.GatewayResponse{Status: 404, Problem: &orchestration.Problem{Status: 404, Code: "PRIVATE"}}, nil
						case r.CapabilityID == rows && busy:
							busy = false
							return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE", RetryAfter: "8"}}, nil
						case r.CapabilityID == rows:
							return batchDecisionOwnerReply(nextstep.Object{"publicationRef": practice["publicationRef"], "lotId": uuid.NewString(), "sequenceNo": 1, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("f", 64), "count": 300, "state": "VISIBLE"})
						case r.CapabilityID == related:
							return batchDecisionOwnerReply(nextstep.Object{"unit": "LINKS", "count": 0})
						case r.RowOperation == orchestration.RowRead:
							return batchDecisionOwnerReply(nextstep.Object{"analysisId": store.start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": 3, "publicColumns": 2, "publishedDataUrl": link, "next": table.owner.done})
						case r.CapabilityID == "ouf.managed-source.onboarding.read":
							return batchDecisionOwnerReply(practice)
						}
						t.Fatal("unexpected work", r.CapabilityID)
						return orchestration.GatewayResponse{}, nil
					})
					table.scopes = append(table.scopes, rows, related, "ouf.wait")
					session := table.connect(t)
					defer session.Close()
					follow := func() nextstep.Object {
						time.Sleep(2 * time.Minute) // A new admission window.
						next := nextstep.Object{"tool": "source.analysis.read", "arguments": nextstep.Object{"analysisId": table.id, "view": "ROW_MODEL"}}
						for range 8 {
							res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: next["tool"].(string), Arguments: next["arguments"]})
							if err != nil {
								t.Fatal(err)
							}
							if raw, _ := json.Marshal(res); strings.Contains(string(raw), "RSSMRA") {
								t.Fatal("owner text in the chat")
							}
							next = checkStep(t, res)
							if next["action"] == "DONE" || next["action"] == "BLOCKED" {
								return next
							}
						}
						t.Fatal("no end", next)
						return nil
					}
					// The first round goes through ouf.wait, the second reads the saved state.
					for range 2 {
						next := follow()
						msg := next["userMessage"].(string)
						msg = guidedBody(t, msg)
						suffix := " Puoi vedere i dati qui: " + link
						if links && name == "held" {
							suffix = " Gestione: " + link
						}
						if next["action"] != "DONE" || !strings.HasSuffix(msg, suffix) {
							t.Fatal(next)
						}
						// This owner has no open data. When space is short the words
						// become fewer, and everything is still told.
						off := " La pubblicazione su internet non è attiva in questa installazione."
						if !strings.Contains(msg, off) {
							t.Fatal(msg)
						}
						if name == "all" {
							for _, part := range []string{map[bool]string{true: "Non ci sono collegamenti pubblici.", false: "uoi leggere 300 elementi."}[links], "Le colonne pubbliche sono 2.", "Righe escluse: 3.", "illeggibili", "12"} {
								if !strings.Contains(msg, part) {
									t.Fatal("missing", part, msg)
								}
							}
							continue
						}
						msg = strings.Replace(msg, off, "", 1)
						intro := loaded
						if name == "unreadable" {
							intro = strings.TrimPrefix(loaded, "I dati appena caricati sono consultabili. ")
						}
						if msg = strings.TrimSuffix(msg, suffix); !links && msg != intro+tc.want {
							t.Fatalf("got %q", msg)
						}
						want := tc.want
						if links {
							want = strings.TrimSuffix(want, " Controlla i formati nel file originale.")
						}
						if !strings.HasSuffix(msg, want) || tc.want == "" && (strings.Contains(msg, "illeggibili") || strings.Contains(msg, "escluse")) {
							t.Fatalf("got %q", msg)
						}
					}
					// After a permission change the practice is read again, with its counts.
					epoch, outcome := store.start.Epoch, store.head.Outcome
					store.head.Outcome, store.start.Epoch = nil, strings.Repeat("e", 64)
					time.Sleep(2 * time.Minute)
					res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: rows, Arguments: nextstep.Object{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "publicationRef": practice["publicationRef"], "canonicalType": practice["canonicalType"], "limit": 1}})
					if err != nil || !strings.Contains(strings.Replace(checkStep(t, res)["userMessage"].(string), " Controlla i formati nel file originale.", "", 1), strings.TrimSuffix(tc.want, " Controlla i formati nel file originale.")+" Puoi vedere") {
						t.Fatal(err, ownerObject(res))
					}
					store.start.Epoch, store.head.Outcome = epoch, outcome
					// Two consecutive misses pause the read. The wait obtains a new receipt.
					denied = true
					time.Sleep(2 * time.Minute)
					res, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: rows, Arguments: nextstep.Object{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "publicationRef": practice["publicationRef"], "canonicalType": practice["canonicalType"], "limit": 1}})
					if err != nil {
						t.Fatal(err)
					}
					pause := checkStep(t, res)
					if pause["tool"] != "ouf.wait" {
						t.Fatal(pause)
					}
					denied = false
					time.Sleep(10 * time.Second)
					res, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: pause["arguments"]})
					if err != nil || checkStep(t, res)["reasonCode"] != "READ_VERIFIED" {
						t.Fatal(err, ownerObject(res))
					}

				})
			})
		}
	}
}

// A direct read of the practice says how it ended, or that it is waiting.
func TestCSVPracticeStateReachesTheChat(t *testing.T) {
	stop := func(code, message string) nextstep.Object {
		return nextstep.Object{"contract": "ouf.next-step.v1", "action": "BLOCKED", "actor": "OPERATOR", "alternatives": []any{}, "reasonCode": code, "userMessage": message}
	}
	const canary = " RSSMRA80A01H501U"
	const revoked = "Caricamento fermato: l’autorizzazione è stata revocata o la fonte è stata disattivata."
	const vocabulary = "Caricamento fermato: dopo la tua approvazione il vocabolario condiviso è cambiato."
	const duplicate = "I dati di questo file sono già pubblicati da una tua pratica precedente, che resta valida."
	for name, tc := range map[string]struct {
		state, workflow, reason, allowed string
		more                             nextstep.Object
		action, code, text               string
	}{
		"published":        {"VISIBLE", "ACTIVE", "PUBLICATION_ACTIVE", "NONE", nextstep.Object{"publishedDataUrl": "", "excluded": 1, "unreadable": 2}, "DONE", "CSV_VISIBLE", "Righe del file: 2 caricate, 1 esclusa da una regola. 2 celle illeggibili lasciate vuote. Controlla i formati nel file originale. Puoi vedere i dati qui: https://review.invalid/trusted-human/published-data/?practice="},
		"closure":          {"VISIBLE", "ACTIVE", "PUBLICATION_ACTIVE", "NONE", nextstep.Object{"visibilityUrl": "", "closedByOther": "2026-12-25T10:00:00Z"}, "DONE", "CSV_VISIBLE", "Il 25/12 un collega autorizzato"},
		"withdrawn":        {"BLOCKED", "WITHDRAWN", "PUBLICATION_WITHDRAWN", "NONE", nextstep.Object{"next": stop("CSV_WITHDRAWN", "Ritirata.")}, "BLOCKED", "CSV_WITHDRAWN", "La pubblicazione di questo file è stata ritirata"},
		"foreign link":     {"VISIBLE", "ACTIVE", "PUBLICATION_ACTIVE", "NONE", nextstep.Object{"publishedDataUrl": "https://other.invalid/"}, "CALL_TOOL", "SOURCE_ACTIVE", ""},
		"no link":          {"VISIBLE", "ACTIVE", "PUBLICATION_ACTIVE", "NONE", nil, "CALL_TOOL", "SOURCE_ACTIVE", ""},
		"vocabulary":       {"BLOCKED", "APPROVED", "READINESS_BLOCKED", "NONE", nextstep.Object{"message": vocabulary + canary, "next": stop("CSV_BLOCKED", vocabulary)}, "BLOCKED", "CSV_VOCABULARY", "vocabolario"},
		"receipt":          {"HELD", "APPROVED", "READINESS_BLOCKED", "NONE", nextstep.Object{"message": "Le misure." + canary, "next": stop("CSV_OUTCOME_COVERAGE", "Le misure.")}, "BLOCKED", "CSV_OUTCOME_COVERAGE", "Ingestion"},
		"unnamed":          {"BLOCKED", "APPROVED", "READINESS_BLOCKED", "NONE", nextstep.Object{"message": canary, "next": stop("CSV_SOMETHING_NEW", canary)}, "BLOCKED", "CSV_BLOCKED", "responsabile della fonte"},
		"current":          {"CURRENT", "SUPERSEDED", "PUBLICATION_SUPERSEDED", "NONE", nextstep.Object{"next": nextstep.Object{"contract": "ouf.next-step.v1", "action": "DONE", "reasonCode": "CSV_ALREADY_CURRENT", "outcome": "SUCCEEDED"}}, "DONE", "CSV_CURRENT", "già aggiornato"},
		"superseded":       {"HELD", "SUPERSEDED", "PUBLICATION_SUPERSEDED", "NONE", nextstep.Object{"next": stop("CSV_SUPERSEDED", "Questa pratica è stata sostituita.")}, "BLOCKED", "CSV_SUPERSEDED", "più recente"},
		"duplicate":        {"BLOCKED", "SUPERSEDED", "PUBLICATION_SUPERSEDED", "NONE", nextstep.Object{"visibilityUrl": "", "message": duplicate, "next": stop("CSV_BLOCKED", duplicate)}, "BLOCKED", "CSV_DUPLICATE", "Questo file è già pubblicato. Per cambiare che cosa è pubblico apri questa pagina: https://review.invalid/trusted-human/published-data/?practice="},
		"revoked":          {"HELD", "REVOKED", "PUBLICATION_REVOKED", "NONE", nextstep.Object{"message": revoked + canary, "next": stop("CSV_REVOKED", revoked)}, "BLOCKED", "CSV_REVOKED", "revocata"},
		"terms waiting":    {"IN_REVIEW", "IN_REVIEW", "DEPENDENCY_RECHECK_REQUIRED", "HUMAN_RECHECK READ_AGAIN", nextstep.Object{"humanReviewPending": false, "expiresAt": time.Hour, "termVerificationWaiting": true}, "WAIT_FOR_HUMAN", "DEPENDENCY_RECHECK", "https://review.invalid/card"},
		"terms, no card":   {"IN_REVIEW", "IN_REVIEW", "DEPENDENCY_RECHECK_REQUIRED", "HUMAN_RECHECK READ_AGAIN", nextstep.Object{"humanReviewPending": false, "expiresAt": -time.Hour, "termVerificationWaiting": true}, "POLL", "ANALYSIS_RUNNING", "THS"},
		"all held":         {"BLOCKED", "APPROVED", "READINESS_BLOCKED", "NONE", nextstep.Object{"reviewUrl": "", "next": stop(analysis.CSVAllRowsQuarantined, "")}, "BLOCKED", analysis.CSVAllRowsQuarantined, "https://review.invalid/trusted-human/onboarding/?practice="},
		"wrong page":       {"BLOCKED", "APPROVED", "READINESS_BLOCKED", "NONE", nextstep.Object{"reviewUrl": "https://review.invalid/SENTINEL", "next": stop(analysis.CSVAllRowsQuarantined, "")}, "BLOCKED", analysis.CSVAllRowsQuarantined, "Nessuna riga"},
		"older owner held": {"HELD", "", "", "", nextstep.Object{"message": revoked, "next": stop("CSV_REVOKED", revoked)}, "BLOCKED", "OWNER_STATE_UNKNOWN", ""},
	} {
		for _, setting := range []string{"false", "true"} {
			t.Run(name+"/"+setting, func(t *testing.T) {
				csvOutcomeSettings(t)
				t.Setenv(manifest.CodelistSetting, setting)
				synctest.Test(t, func(t *testing.T) {
					table := newJourney(t, "tutti", 1)
					pin := table.store.start.CSV.Pin
					body := practiceReply(table, "sha256:"+analysis.Digest("basis"), tc.state, 1)
					if name == "published" {
						body["message"] = "SENTINEL"
						body["reviewFeedback"] = []any{nextstep.Object{"comment": "SENTINEL"}}
						body["unreadableColumns"] = []any{nextstep.Object{"name": "SENTINEL", "count": 1}}
						body["rowOutcome"] = nextstep.Object{"contract": "ouf.csv-row-outcome.v1", "rows": 3, "entered": 2, "held": 0, "identicalCopies": 0, "notRecords": 0, "excluded": 1, "questionCount": 1, "questions": []any{nextstep.Object{"rowNumber": 80, "cellValue": "SENTINEL"}}}
					}
					for _, k := range []string{"reviewUrl", "expiresAt", "challengeStatus", "humanReviewPending"} {
						delete(body, k)
					}
					if tc.workflow != "" {
						body["workflowState"], body["reasonCode"], body["allowedActions"] = tc.workflow, tc.reason, strings.Fields(tc.allowed)
					}
					for k, v := range tc.more {
						if end, ok := v.(time.Duration); ok {
							v = time.Now().Add(end).UTC().Format(time.RFC3339)
							if end > 0 {
								body["next"] = nextstep.Object{"contract": "ouf.next-step.v1", "action": "WAIT_FOR_HUMAN", "reasonCode": "CSV_REVIEW_TERMS_WAITING", "userMessage": "Attesa.", "deadline": v, "tool": "ouf.wait",
									"arguments": nextstep.Object{"view": "OPEN", "practiceRef": pin.PracticeRef}, "human": nextstep.Object{"reviewUrl": "https://review.invalid/card", "expiresAt": v, "decisionKind": "RECHECK"}}
							}
						}
						if k == "reviewUrl" && v == "" {
							v = "https://review.invalid/trusted-human/onboarding/?practice=" + pin.PracticeRef
						}
						if (k == "publishedDataUrl" || k == "visibilityUrl") && v == "" {
							v = "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
						}
						body[k] = v
					}
					table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
						if r.CapabilityID != "ouf.managed-source.onboarding.read" {
							t.Fatal("unexpected work", r.CapabilityID)
						}
						return batchDecisionOwnerReply(body)
					})
					table.scopes = append(table.scopes, "ouf.wait")
					session := table.connect(t)
					defer session.Close()
					read := func(tool string, args any) nextstep.Object {
						t.Helper()
						res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
						if err != nil || res.IsError {
							t.Fatal(err, ownerObject(res))
						}
						if raw, _ := json.Marshal(res); strings.Contains(string(raw), "rowOutcome") || strings.Contains(string(raw), "SENTINEL") {
							t.Fatal("unfiltered practice data")
						}
						return checkStep(t, res)
					}
					args := nextstep.Object{"sourceId": pin.SourceID, "onboardingVersionId": pin.PracticeRef}
					next := read("source.onboarding.read", args)
					msg, _ := next["userMessage"].(string)
					if next["action"] != tc.action || next["reasonCode"] != tc.code || !strings.Contains(msg, tc.text) || strings.Contains(msg, "RSSMRA") || utf8.RuneCountInString(msg) > 400 {
						t.Fatal(next)
					}
					if tc.reason != "DEPENDENCY_RECHECK_REQUIRED" {
						return
					}
					// Nothing changes: the same wait goes on. Then the terms are verified.
					if next = read("ouf.wait", next["arguments"]); next["action"] != tc.action {
						t.Fatal("wait closed", next)
					}
					body["allowedActions"], body["reasonCode"], body["humanReviewPending"] = []string{"WAIT_HUMAN_REVIEW", "READ_AGAIN"}, "HUMAN_DECISION_PENDING", true
					body["reviewUrl"], body["expiresAt"], body["challengeStatus"] = "https://review.invalid/card", time.Now().Add(time.Hour).UTC().Format(time.RFC3339), "CREATED"
					for range 4 {
						if next = read("ouf.wait", next["arguments"]); next["reasonCode"] == "SOURCE_REVIEW" {
							return
						}
					}
					t.Fatal("not resumed", next)
				})
			})
		}
	}
}

// The person opened other columns in the card, so MCP no longer has their
// list. The count reached through ouf.wait still brings the page of the data.
func TestCSVLinkAfterTheCardThroughTheWait(t *testing.T) {
	for name, failures := range map[string]int{"answers": 0, "practice unavailable": -1, "null columns": -2, "long wait": -3, "udp malformed": -4, "udp lost": -5, "back after two": 2, "back after four": 4} {
		t.Run(name, func(t *testing.T) { csvLinkThroughTheWait(t, failures) })
	}
}

func csvLinkThroughTheWait(t *testing.T, failures int) {
	const rows = "urban.object.search"
	csvOutcomeSettings(t)
	t.Setenv(manifest.CSVPublicLinksSetting, "true")
	synctest.Test(t, func(t *testing.T) {
		table := newJourney(t, "tutti", 1)
		store, pin := table.store, table.store.start.CSV.Pin
		practice := practiceReply(table, "sha256:"+analysis.Digest("basis"), "VISIBLE", 3)
		practice["excluded"], practice["heldRows"] = 5, 4
		practice["rowOutcome"] = nextstep.Object{"contract": "ouf.csv-row-outcome.v1", "rows": 125, "entered": 120, "held": 4, "identicalCopies": 1, "notRecords": 0, "excluded": 0, "reasons": []any{}, "questionCount": 0, "questions": []any{}}
		text := func(k string) string { v, _ := practice[k].(string); return v }
		// The checkpoint comes back from the database, as in a real service.
		raw, _ := json.Marshal(analysis.CSVRevision{State: "RUNNING", Delivery: analysis.CSVReceived, Receipt: unitAsset, Revision: 3, OwnerVersion: 3, Started: time.Now(), Reading: &analysis.CSVReading{}, PublicationRef: text("publicationRef"), CanonicalType: text("canonicalType")})
		store.head = &analysis.CSVRevision{}
		if err := json.Unmarshal(raw, store.head); err != nil {
			t.Fatal(err)
		}
		link := "https://review.invalid/trusted-human/published-data/?practice=" + pin.PracticeRef
		busy, reads := true, 0
		var due time.Time
		var columns any = 5
		if failures == -2 {
			columns = nil
			failures = 0
		}
		badDelay, lost := failures == -4, failures == -5
		if badDelay || lost {
			failures = 0
		}
		failPractice := failures == -1
		longWait := failures == -3
		if failPractice {
			failures = 0
		}
		if longWait {
			failures = 1
		}
		table.svc.Gateway = worksheetBatchGateway(func(r orchestration.GatewayRequest) (orchestration.GatewayResponse, error) {
			switch {
			case r.CapabilityID == rows && busy:
				busy = false
				if badDelay {
					return orchestration.GatewayResponse{Status: 501, Problem: &orchestration.Problem{Status: 501, RetryAfter: "invalid"}}, nil
				}
				if lost {
					return orchestration.GatewayResponse{}, io.ErrUnexpectedEOF
				}
				return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, Code: "OWNER_UNAVAILABLE", RetryAfter: "8"}}, nil
			case r.CapabilityID == rows:
				return batchDecisionOwnerReply(nextstep.Object{"publicationRef": practice["publicationRef"], "lotId": uuid.NewString(), "sequenceNo": 1, "heldRows": 0, "visibleHash": "sha256:" + strings.Repeat("f", 64), "count": 120, "state": "VISIBLE"})
			case (r.RowOperation == orchestration.RowRead || r.CapabilityID == "ouf.managed-source.onboarding.read") && time.Now().Before(due):
				t.Fatalf("read %v early", time.Until(due))
			case failPractice && r.CapabilityID == "ouf.managed-source.onboarding.read" && r.RowOperation == 0:
				failPractice = false
				due = time.Now().Add(120 * time.Second)
				return orchestration.GatewayResponse{Status: 503, Problem: &orchestration.Problem{Status: 503, RetryAfter: "120"}}, nil
			case longWait && r.RowOperation == orchestration.RowRead && reads < failures:
				reads++
				due = time.Now().Add(120 * time.Second)
				return orchestration.GatewayResponse{Status: 599, Problem: &orchestration.Problem{Status: 599, RetryAfter: "120"}}, nil
			case r.RowOperation == orchestration.RowRead && reads < failures:
				reads++
				return orchestration.GatewayResponse{Status: 502, Problem: &orchestration.Problem{Status: 502}}, nil
			case r.RowOperation == orchestration.RowRead:
				reads++
				return batchDecisionOwnerReply(nextstep.Object{"analysisId": store.start.ID, "practiceRef": pin.PracticeRef, "state": "PASS", "version": 3, "publicColumns": columns, "publishedDataUrl": link, "visibilityUrl": link, "next": table.owner.done})
			case r.CapabilityID == "ouf.managed-source.onboarding.read":
				return batchDecisionOwnerReply(practice)
			}
			t.Fatal("unexpected work", r.CapabilityID)
			return orchestration.GatewayResponse{}, nil
		})
		table.scopes = append(table.scopes, rows, "ouf.wait")
		session := table.connect(t)
		defer session.Close()
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: rows, Arguments: nextstep.Object{"sourceId": pin.SourceID, "practiceRef": pin.PracticeRef, "publicationRef": practice["publicationRef"], "canonicalType": practice["canonicalType"], "limit": 1}})
		if err != nil {
			t.Fatal(err)
		}
		next := checkStep(t, res)
		if next["tool"] != "ouf.wait" || next["deadline"] == nil {
			t.Fatal("missing initial UDP cutoff", next["action"], next["deadline"])
		}
		udpEnd := next["deadline"]
		var linkEnd any
		for range 10 {
			delay := time.Minute
			if failures > 2 && reads > 2 {
				delay = 5 * time.Minute
			}
			time.Sleep(delay)
			if res, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "ouf.wait", Arguments: next["arguments"]}); err != nil {
				t.Fatal(err)
			}
			if next = checkStep(t, res); next["action"] == "DONE" {
				break
			}
			if failures == 4 && reads > 0 {
				if linkEnd == nil {
					linkEnd = next["deadline"]
				}
				if linkEnd == nil || linkEnd == udpEnd || linkEnd != next["deadline"] {
					t.Fatal("shared or renewed deadline", udpEnd, linkEnd, next["deadline"])
				}
			}
		}
		msg, _ := next["userMessage"].(string)
		if next["reasonCode"] != "READ_VERIFIED" || !strings.Contains(msg, "120 caricate, 4 ferme, 1 copia identica di una riga caricata.") || utf8.RuneCountInString(msg) > 400 {
			t.Fatal(next)
		}
		if reads != failures+1 || !strings.HasSuffix(guidedBody(t, msg), link) || !strings.Contains(msg, "La pubblicazione su internet non è attiva in questa installazione.") {
			t.Fatal(reads, msg)
		}
	})
}
