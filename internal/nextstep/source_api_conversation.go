package nextstep

import (
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	apiRegistration = "source.api.registration.prepare"
	apiSelect       = "source.api.collections.select"
	apiCadence      = "source.api.cadence.set"
	apiDelta        = "ouf.ingestion.delta.read"
	apiNotices      = "source.onboarding.notices.read"
	apiConversation = "ouf.source-api-conversation.v1"
)

func selectFields(obs Object, fields ...string) Object {
	args := Object{}
	for _, field := range fields {
		if obs[field] != nil {
			args[field] = obs[field]
		}
	}
	return args
}

func apiPracticeRead(obs Object) Object {
	return Object{"view": "OPEN", "practiceRef": obs["practiceRef"]}
}

// An alternative without arguments invites the agent to collect the user's
// missing decision. Issued calls and executable alternatives are validated.
func (e Engine) apiInput(reason, tool, message string) Object {
	if e.Available == nil || !e.Available(tool) {
		return invalidAPIResult()
	}
	return Block(reason, tool, message)
}

func apiInteractiveRetry(reason any, tool string) bool {
	return reason == "SOURCE_API_QUOTA_EXCEEDED" && tool == apiCadence || reason == "SOURCE_API_ENDPOINT_INVALID" && tool == apiRegistration
}

func (e Engine) apiOwnerCommand(reason, tool string, args, obs Object) Object {
	if e.CommandKey == nil {
		return invalidAPIResult()
	}
	args["commandKey"] = e.CommandKey(tool, args, obs, nil)
	return e.apiCall(reason, tool, args)
}

func (e Engine) apiHuman(reason, decision string, args, obs Object) Object {
	if e.Issue == nil || !e.Valid(apiRead, args) {
		return invalidAPIResult()
	}
	return e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: reason, Decision: decision, Actor: "HUMAN_THS", Tool: apiRead}, args, obs)
}

func apiDone(reason, message, outcome string) Object {
	next := step("DONE", reason, message)
	next["outcome"] = outcome
	return next
}

func apiRetryDelay(obs Object, now time.Time) (int, bool) {
	due, ok := orchestration.OwnerDue(obs, now, now.Add(time.Duration(orchestration.PollIntervalSeconds)*time.Second), "")
	if !ok || due.After(now.Add(time.Hour)) {
		return 0, false
	}
	return int((due.Sub(now) + time.Second - 1) / time.Second), true
}

func (e Engine) apiPoll(reason, tool string, args, obs Object, previousDeadline any, terminal ...string) Object {
	end, ok := e.machineDeadline(obs)
	if previousDeadline != nil {
		raw, _ := previousDeadline.(string)
		previous, err := time.Parse(time.RFC3339Nano, raw)
		ok = ok && err == nil
		if previous.Before(end) {
			end = previous
		}
	}
	now := e.clock()
	delay, delayOK := apiRetryDelay(obs, now)
	delay = max(delay, e.PollIntervalSeconds, 1)
	if !e.Valid(tool, args) || !ok || !delayOK || end.IsZero() || !now.Add(time.Duration(delay)*time.Second).Before(end) {
		return ManualBlock("RETRY_WINDOW_UNAVAILABLE", "Verifica la finestra di acquisizione comunicata dall’owner.", "OPERATOR")
	}
	next := call("POLL", reason, tool, args)
	if tool == "ouf.ingestion.status" || tool == apiDelta {
		args["pollDeadline"] = end.UTC().Format(time.RFC3339Nano)
		if !e.Valid(tool, args) {
			return invalidAPIResult()
		}
	}
	next["deadline"], next["pollAfterSeconds"], next["terminalStates"] = end.UTC().Format(time.RFC3339Nano), delay, terminal
	return next
}

func (e Engine) apiPractices(input, obs Object) Object {
	const reason = "SOURCE_API_PRACTICE_SELECTION_REQUIRED"
	rows, ok := obs["practices"].([]any)
	more, paged := obs["hasMore"].(bool)
	if !ok || !paged || len(rows) > 4 || len(rows) == 0 && !more {
		return invalidAPIResult()
	}
	next := apiBlock(reason, "Scegli una pratica oppure chiedi di registrare una nuova fonte.", "AGENT")
	options := make([]Object, 0, 5)
	seen := map[string]bool{}
	for _, item := range rows {
		row, _ := item.(Object)
		ref, _ := row["practiceRef"].(string)
		args := apiPracticeRead(row)
		if seen[ref] || !e.Valid(apiRead, args) {
			return invalidAPIResult()
		}
		seen[ref] = true
		options = append(options, alternative(apiRead, args, reason, "Riprendi la pratica selezionata."))
	}
	if more {
		args := Object{"view": "OPEN", "after": obs["nextCursor"]}
		if obs["nextCursor"] == nil || obs["nextCursor"] == input["after"] || !e.Valid(apiRead, args) {
			return invalidAPIResult()
		}
		options = append(options, alternative(apiRead, args, reason, "Leggi altre pratiche."))
	} else if e.Available != nil && e.Available(apiRegistration) {
		option := Block(reason, apiRegistration, "Chiedi l’endpoint pubblico per una nuova pratica.")
		options = append(options, option["alternatives"].([]Object)...)
	}
	next["alternatives"] = options
	return next
}

// APIRowCount accepts integers that survive a JSON round trip exactly.
func APIRowCount(value any) (int64, bool) {
	const maxRows = 1<<53 - 1
	switch v := value.(type) {
	case json.Number:
		n, err := v.Int64()
		return n, err == nil && n >= 0 && n <= maxRows
	case float64:
		return int64(v), v >= 0 && v <= maxRows && v == float64(int64(v))
	case int:
		return int64(v), v >= 0 && int64(v) <= maxRows
	case int64:
		return v, v >= 0 && v <= maxRows
	}
	return 0, false
}

// apiQuarantineMessage adds the rows left out to the message. When there is no
// room for the whole explanation the words become fewer, never the numbers.
func apiQuarantineMessage(msg string, obs Object) string {
	rows, validRows := APIRowCount(obs["quarantinedRows"])
	unknown, validUnknown := APIRowCount(obs["unidentifiedRows"])
	if !validRows || !validUnknown || rows == 0 || unknown > rows {
		return msg
	}
	long, short := " 1 riga è in quarantena perché contiene errori. Se quell’oggetto era già pubblicato, resta visibile la sua ultima versione valida. Quando la fonte la manderà corretta entrerà da sola.",
		" 1 riga è in quarantena perché contiene errori: resta visibile l’ultima versione valida e, quando la fonte la corregge, entra da sola."
	if rows > 1 {
		long = fmt.Sprintf(" %d righe sono in quarantena perché contengono errori. Se quegli oggetti erano già pubblicati, resta visibile la loro ultima versione valida. Quando la fonte le manderà corrette entreranno da sole.", rows)
		short = fmt.Sprintf(" %d righe sono in quarantena perché contengono errori: resta visibile l’ultima versione valida e, quando la fonte le corregge, entrano da sole.", rows)
	}
	which := ""
	switch unknown {
	case 0:
	case 1:
		which = " Di 1 riga non si capisce a quale oggetto si riferisce."
	default:
		which = fmt.Sprintf(" Di %d righe non si capisce a quali oggetti si riferiscono.", unknown)
	}
	if unknown > 0 {
		which += " Per prudenza restano visibili anche gli oggetti che oggi non sono arrivati: alcuni potrebbero non esistere più."
	}
	if runes(msg+long+which) <= messageMax {
		return msg + long + which
	}
	return msg + short + which
}

func (e Engine) apiConversationResult(tool string, input, obs Object) Object {
	if obs["schema"] != apiConversation {
		return invalidAPIResult()
	}
	practice := apiPracticeRead(obs)
	run := selectFields(obs, "sourceId", "publicationRef", "publicationId", "runId", "practiceRef", "canonicalType")
	const status = "ouf.ingestion.status"
	switch obs["state"] {
	case "EMPTY":
		if tool == apiRead && input["view"] == "OPEN" && input["practiceRef"] == nil {
			return e.apiInput("SOURCE_API_ENDPOINT_REQUIRED", apiRegistration, "Qual è l’endpoint pubblico della fonte? Non incollare credenziali in chat.")
		}
	case "PRACTICE_SELECTION_REQUIRED":
		if tool == apiRead && input["view"] == "OPEN" && input["practiceRef"] == nil {
			return e.apiPractices(input, obs)
		}
	case "CREDENTIAL_REQUIRED", "CREDENTIAL_REJECTED":
		reason := "SOURCE_API_CREDENTIAL_REQUIRED"
		if obs["state"] == "CREDENTIAL_REJECTED" {
			reason = "SOURCE_CREDENTIAL_REJECTED"
		}
		return e.apiHuman(reason, "ENTER_SOURCE_CREDENTIAL", practice, obs)
	case "BINDING_AVAILABLE":
		return e.apiCall("SOURCE_API_BINDING_AVAILABLE", apiCollections, Object{"practiceRef": obs["practiceRef"], "bindingRef": obs["bindingRef"]})
	case "COLLECTION_SELECTION_REQUIRED":
		const reason = "SOURCE_API_COLLECTION_SELECTION_REQUIRED"
		next := e.apiInput(reason, apiSelect, "Quali collezioni vuoi acquisire, e in quale ordine?")
		if next["reasonCode"] != reason || obs["hasMore"] != true {
			return next
		}
		args := Object{"practiceRef": obs["practiceRef"], "bindingRef": obs["bindingRef"], "after": obs["nextCursor"]}
		if obs["nextCursor"] == nil || obs["nextCursor"] == input["after"] || !e.Valid(apiCollections, args) {
			return invalidAPIResult()
		}
		next["alternatives"] = append(next["alternatives"].([]Object), alternative(apiCollections, args, "SOURCE_API_CATALOG_PAGE", "Leggi altre collezioni mantenendo l’ordine delle scelte."))
		return next
	case "COLLECTION_SELECTED", "NEXT_COLLECTION":
		reason := "SOURCE_API_COLLECTION_AVAILABLE"
		if obs["state"] == "NEXT_COLLECTION" {
			reason = "SOURCE_API_NEXT_COLLECTION"
		}
		if obs["boundSourceId"] != nil {
			return e.apiCall(reason, "source.onboarding.read", Object{"sourceId": obs["boundSourceId"], "view": "LATEST"})
		}
		args, _ := obs["prepareArguments"].(Object)
		if args == nil || obs["currentCollection"] == nil || args["collection"] != obs["currentCollection"] || args["bindingRef"] != obs["bindingRef"] {
			return invalidAPIResult()
		}
		args = maps.Clone(args)
		args["practiceRef"] = obs["practiceRef"]
		return e.apiOwnerCommand(reason, apiPrepare, args, obs)
	case "UNIT_REQUIRED":
		args := Object{"view": "UNIT", "practiceRef": obs["practiceRef"], "profileId": lookup(obs, "unitProfileRef.profileId"), "unitRef": "collection:0"}
		if manifest.RowModelEnabled() {
			args["limit"] = analysis.BatchMaxItems
		}
		return e.apiCall("SOURCE_API_UNIT_REQUIRED", apiRead, args)
	case "ANALYSIS_PENDING", "CHANGES_REQUESTED":
		return e.apiCall("ANALYSIS_SUMMARY", "source.analysis.read", Object{"analysisId": obs["analysisId"], "view": "SUMMARY"})
	case "REVIEW_REQUIRED":
		args := selectFields(obs, "sourceId", "onboardingVersionId", "expectedVersion", "analysisId", "unitProfileRef")
		return e.apiOwnerCommand("PREPARE_SOURCE_REVIEW", "source.onboarding.review.prepare", args, obs)
	case "REVIEW_PENDING":
		return e.apiHuman("SOURCE_REVIEW", "APPROVE_OR_REJECT", practice, obs)
	case "CADENCE_REQUIRED":
		if len(selectFields(obs, "practiceRef", "collection", "sourceId", "onboardingVersionId", "expectedVersion")) != 5 {
			return invalidAPIResult()
		}
		return e.apiInput("SOURCE_API_CADENCE_REQUIRED", apiCadence, "Ogni quanto vuoi acquisire questa collezione?")
	case "QUOTA_EXCEEDED":
		return e.apiInput("SOURCE_API_QUOTA_EXCEEDED", apiCadence, "La cadenza supera la quota condivisa. Chiedi un intervallo sostenibile usando il limite e la stima indicati.")
	case "TIME_ZERO_CONFIRMATION_REQUIRED":
		if obs["publicationRef"] != nil && obs["collection"] != nil {
			return e.apiHuman("SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED", "CONFIRM_SOURCE_TIME_ZERO", practice, obs)
		}
	case "TIME_ZERO_RUNNING":
		if run["sourceId"] != nil && run["publicationRef"] != nil && run["runId"] != nil {
			return e.apiPoll("SOURCE_API_TIME_ZERO_RUNNING", status, run, obs, input["pollDeadline"], "TIME_ZERO_COMPLETE", "FAILED", "BLOCKED", "ABORTED", "SCHEMA_CHANGED", "POSITION_LOST")
		}
	case "TIME_ZERO_COMPLETE":
		if obs["positionConfirmed"] == true && obs["udpHandoffConfirmed"] == true && run["sourceId"] != nil && run["publicationRef"] != nil && run["runId"] != nil {
			args := Object{"type": obs["canonicalType"], "publicationRef": obs["publicationRef"], "practiceRef": obs["practiceRef"]}
			next := e.apiCall("SOURCE_API_TIME_ZERO_COMPLETE", "urban.object.search", args)
			if next["action"] == "CALL_TOOL" {
				next["userMessage"] = apiQuarantineMessage(next["userMessage"].(string), obs)
			}
			return next
		}
	case "SELECTION_COMPLETE":
		return apiDone("SOURCE_API_SELECTION_COMPLETE", "La lettura delle collezioni selezionate è completata.", "SUCCEEDED")
	case "DELTA_RUNNING":
		args := selectFields(obs, "sourceId", "runId")
		return e.apiPoll("SOURCE_API_DELTA_RUNNING", status, args, obs, input["pollDeadline"], "DELTA_COMPLETE", "FAILED", "BLOCKED", "ABORTED", "SCHEMA_CHANGED", "POSITION_LOST")
	case "DELTA_COMPLETE":
		if tool != apiDelta && obs["incidentKey"] != nil {
			return e.apiReadSchemaIncident(obs)
		}
		if obs["definitive"] == true {
			return apiDone("SOURCE_API_DELTA_COMPLETE", apiQuarantineMessage("L’acquisizione periodica ha un esito definitivo.", obs), "SUCCEEDED")
		}
	case "SCHEMA_NOTICE_AVAILABLE":
		return e.apiReadSchemaIncident(obs)
	case "SCHEMA_CHANGED":
		if tool != apiDelta {
			return e.apiReadSchemaIncident(obs)
		}
		return ManualBlock("NEW_PUBLICATION_REQUIRED", "Chiedi all’operatore di esaminare la revisione dello schema nella THS.", "OPERATOR")
	case "REVISION_PENDING":
		args := apiDeltaArgs(obs)
		if e.Issue != nil && e.Valid(apiDelta, args) {
			return e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: "SOURCE_REVIEW", Decision: "APPROVE_OR_REJECT", Actor: "HUMAN_THS", Tool: apiDelta}, args, obs)
		}
		if e.Available != nil && !e.Available(apiDelta) {
			return ManualBlock("SOURCE_REVIEW", "Riprendi la revisione in attesa nella THS.", "HUMAN_THS")
		}
	case "RESUME_RUNNING":
		if tool != apiDelta && (obs["deadline"] == nil || e.Available != nil && !e.Available(apiDelta)) {
			return e.apiReadSchemaIncident(obs)
		}
		return e.apiResumePoll(input, obs)
	case "POSITION_LOST":
		return apiPositionLost(obs)
	case "REJECTED":
		return apiDone("SOURCE_REJECTED", "La proposta è stata respinta. La collezione resta ferma.", "REJECTED_BY_HUMAN")
	case "BLOCKED", "FAILED", "ABORTED":
		return ManualBlock("RUN_REVIEW_REQUIRED", "Verifica il motivo del fermo con il responsabile della fonte.", "OPERATOR")
	}
	return invalidAPIResult()
}

func apiDeltaArgs(obs Object) Object {
	return selectFields(obs, "sourceId", "collection", "incidentKey")
}

func (e Engine) apiReadSchemaIncident(obs Object) Object {
	if e.Available != nil && !e.Available(apiDelta) {
		return ManualBlock("SCHEMA_CHANGED", "Chiedi all’operatore di esaminare l’avviso di schema nella THS.", "OPERATOR")
	}
	return e.apiCall("SCHEMA_CHANGED", apiDelta, apiDeltaArgs(obs))
}

func apiPositionLost(obs Object) Object {
	if obs["positionState"] == "EPOCH_CHANGED" {
		return ManualBlock("POSITION_LOST", "L’epoca della fonte è cambiata. Decidi la continuità della storia nella THS prima del recupero.", "HUMAN_THS")
	}
	return ManualBlock("POSITION_LOST", "La posizione è scaduta e c’è una lacuna nei dati. Esamina il recupero governato nella THS.", "HUMAN_THS")
}

func (e Engine) apiResumePoll(input, obs Object) Object {
	return e.apiPoll("SCHEMA_CHANGED", apiDelta, apiDeltaArgs(obs), obs, input["pollDeadline"], "DELTA_COMPLETE", "SCHEMA_CHANGED", "REVISION_PENDING", "POSITION_LOST", "BLOCKED")
}

func (e Engine) apiNoticePage(input, obs Object) Object {
	rows, ok := obs["notices"].([]any)
	more, paged := obs["hasMore"].(bool)
	if !ok || !paged {
		return invalidAPIResult()
	}
	choices := make([]Object, 0, len(rows)+1)
	for _, row := range rows {
		notice, _ := row.(Object)
		args := apiDeltaArgs(notice)
		if !e.Valid(apiDelta, args) {
			return invalidAPIResult()
		}
		if notice["noticeStatus"] == "POSITION_LOST" {
			choices = append(choices, alternative(apiDelta, args, "POSITION_LOST", "Esamina il recupero governato."))
		} else {
			choices = append(choices, alternative(apiDelta, args, "SCHEMA_CHANGED", "Rivedi onboarding."))
		}
	}
	if more {
		args := selectFields(input, "limit")
		args["after"] = obs["nextCursor"]
		if args["after"] == nil || !e.Valid(apiNotices, args) {
			return invalidAPIResult()
		}
		choices = append(choices, alternative(apiNotices, args, "SCHEMA_NOTICE_PAGE", "Leggi gli altri avvisi."))
	}
	if len(choices) == 0 {
		return apiDone("SCHEMA_NOTICES_READ", "Non ci sono avvisi di schema visibili.", "SUCCEEDED")
	}
	next := Block("SCHEMA_NOTICE_SELECTION_REQUIRED", "", "Scegli l’avviso da esaminare.")
	next["alternatives"] = choices
	return next
}

func apiConversationObservation(tool string, input, body Object) Object {
	if body["schema"] == apiConversation {
		return body
	}
	obs := Observation(tool, input, body)
	if obs["schema"] == apiConversation {
		return obs
	}
	conversation, _ := obs["sourceAPI"].(Object)
	return conversation
}

func (e Engine) apiSearchNext(input, obs, next Object) Object {
	if input["practiceRef"] == nil {
		return next
	}
	if obs["publicationRef"] != input["publicationRef"] {
		return invalidAPIResult()
	}
	switch next["action"] {
	case "DONE":
		return e.apiCall("SOURCE_API_OBJECTS_READ", apiRead, apiPracticeRead(input))
	case "CALL_TOOL", "POLL":
		args, _ := next["arguments"].(Object)
		if next["tool"] != "urban.object.search" || args == nil {
			return invalidAPIResult()
		}
		args["practiceRef"], args["publicationRef"] = input["practiceRef"], input["publicationRef"]
		if !e.Valid("urban.object.search", args) {
			return invalidAPIResult()
		}
		if next["action"] == "POLL" {
			return e.apiPoll("MATERIALIZATION_PENDING", "urban.object.search", args, obs, nil, "COMPLETE", "INCOMPLETE", "NO_OBJECTS", "PARTIAL")
		}
	}
	return next
}
