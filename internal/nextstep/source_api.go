package nextstep

import (
	"maps"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const (
	apiBindings    = "source.api.bindings.read"
	apiCollections = "source.api.collections.read"
	apiPrepare     = "source.api.prepare"
	apiRead        = "source.api.read"
)

func apiBlock(reason, message, actor string) Object {
	next := Block(reason, "", message)
	next["actor"] = actor
	return next
}

func invalidAPIResult() Object {
	return apiBlock("OWNER_RESULT_INVALID", "Verifica la risposta della fonte API.", "OPERATOR")
}

func (e Engine) apiCall(reason, tool string, args Object) Object {
	if !e.Valid(tool, args) {
		return invalidAPIResult()
	}
	return call("CALL_TOOL", reason, tool, args)
}

func (e Engine) apiCatalog(tool string, input, obs Object) Object {
	bindings := tool == apiBindings
	field, reason := "collections", "SOURCE_API_COLLECTION_SELECTION_REQUIRED"
	message := "Chiedi all'utente quale collezione acquisire: ognuna diventa una sorgente distinta."
	if bindings {
		field, reason = "bindings", "SOURCE_API_BINDING_SELECTION_REQUIRED"
		message = "Chiedi all'utente quale collegamento utilizzare."
	} else if obs["bindingRef"] != input["bindingRef"] {
		return invalidAPIResult()
	}
	rows, ok := obs[field].([]any)
	more, paged := obs["hasMore"].(bool)
	if !ok || !paged || len(rows) > 4 {
		return invalidAPIResult()
	}
	var available, bound []Object
	for _, item := range rows {
		row, ok := item.(Object)
		if !ok {
			return invalidAPIResult()
		}
		var option Object
		switch {
		case bindings:
			option = e.apiCall(reason, apiCollections, Object{"bindingRef": row["bindingRef"]})
		case row["boundSourceId"] != nil:
			option = e.apiCall("SOURCE_API_ALL_BOUND", "source.onboarding.read", Object{"sourceId": row["boundSourceId"], "view": "LATEST"})
			if option["action"] != "CALL_TOOL" {
				return invalidAPIResult()
			}
			bound = append(bound, option)
			continue
		case row["bound"] == true:
			continue
		default:
			args, ok := row["prepareArguments"].(Object)
			if !ok || args["bindingRef"] != input["bindingRef"] || !sameJSON(args["collection"], row["collection"]) {
				return invalidAPIResult()
			}
			args = maps.Clone(args)
			if e.CommandKey == nil {
				return invalidAPIResult()
			}
			args["commandKey"] = e.CommandKey(apiPrepare, args, row, nil)
			option = e.apiCall(reason, apiPrepare, args)
		}
		if option["action"] != "CALL_TOOL" {
			return invalidAPIResult()
		}
		available = append(available, option)
	}
	if len(available) == 0 && !more && bindings {
		next := Block("SOURCE_API_NO_BINDING", "", "Non c'è ancora un collegamento a un verticale per il tuo ente: lo deve configurare l'amministratore dell'installazione.")
		next["actor"] = "OPERATOR"
		return next
	}
	allBound := !bindings && len(available) == 0 && (!more || matches(map[string]string{"catalogue.unbound": "0"}, obs, nil))
	if allBound {
		reason, message = "SOURCE_API_ALL_BOUND", "Le collezioni della pagina sono già legate. Consulta una sorgente visibile."
		available = bound
	}
	if more {
		cursor, ok := obs["nextCursor"].(string)
		if !ok || cursor == "" || cursor == input["after"] {
			return invalidAPIResult()
		}
		args := Object{"after": cursor}
		if !bindings {
			args["bindingRef"] = input["bindingRef"]
		}
		option := e.apiCall("SOURCE_API_CATALOG_PAGE", tool, args)
		if option["action"] != "CALL_TOOL" {
			return invalidAPIResult()
		}
		available = append(available, option)
	}
	if len(available) == 1 && (!allBound || more && len(bound) == 0) {
		choice := available[0]
		switch choice["tool"] {
		case apiCollections:
			if bindings {
				choice["reasonCode"] = "SOURCE_API_BINDING_AVAILABLE"
			}
		case apiPrepare:
			choice["reasonCode"] = "SOURCE_API_COLLECTION_AVAILABLE"
		}
		return choice
	}
	next := apiBlock(reason, message, "AGENT")
	for _, option := range available {
		delete(option, "contract")
	}
	if len(available) != 0 {
		next["alternatives"] = available
	}
	return next
}

func (e Engine) apiResult(tool string, input, obs Object) Object {
	switch tool {
	case apiBindings, apiCollections:
		return e.apiCatalog(tool, input, obs)
	case apiPrepare, apiRead:
	default:
		return nil
	}
	ref, _ := obs["unitProfileRef"].(Object)
	unit := input["view"] == "UNIT"
	status := lookup(obs, "readiness.status")
	if unit {
		ref, status = profileRef(obs), obs["status"]
	} else if obs["schema"] != "ouf.source-api-registration.v1" {
		return invalidAPIResult()
	}
	if ref["unitRef"] != "collection:0" {
		return invalidAPIResult()
	}
	switch status {
	case "READY":
		if obs["columns"] == nil {
			args := Object{"view": "UNIT", "profileId": ref["profileId"], "unitRef": ref["unitRef"]}
			if input["practiceRef"] != nil {
				args["practiceRef"] = input["practiceRef"]
				if manifest.RowModelEnabled() {
					args["limit"] = analysis.BatchMaxItems
				}
			}
			return e.apiCall("SOURCE_API_UNIT_REQUIRED", apiRead, args)
		}
		if input["practiceRef"] != nil {
			if !e.BatchActive {
				return ManualBlock("PUBLISHED_BATCH_UNAVAILABLE", "Chiedi all’operatore di verificare la disponibilità dell’analisi a lotti.", "OPERATOR")
			}
			const plan = "source.analysis.plan"
			args := Object{"mode": analysis.BatchMode, "unitProfileRef": ref}
			if manifest.RowModelEnabled() {
				args["discoveryKind"], args["discoveryVersion"] = analysis.SchemaDiscovery, 1
			}
			if e.CommandKey == nil {
				return invalidAPIResult()
			}
			args["commandKey"] = e.CommandKey(plan, args, obs, input)
			return e.apiCall("PLAN_COLUMN_DISCOVERY", plan, args)
		}
		args := Object{"unitProfileRef": ref, "expectedRevision": 0, "work": e.discoveryWork(obs)}
		if e.CommandKey != nil {
			args["commandKey"] = e.CommandKey("source.analysis.plan", args, obs, input)
		}
		return e.apiCall("PLAN_UNIT_DISCOVERY", "source.analysis.plan", args)
	case "REJECTED":
		corrected, ok := lookup(obs, "readiness.correctedArguments").(Object)
		if lookup(obs, "readiness.rejectionScope") != "EXTRACTION" || !ok {
			return apiBlock("SOURCE_API_REJECTED", "Chiedi all’operatore di verificare lo schema e le garanzie della fonte.", "OPERATOR")
		}
		args := maps.Clone(corrected)
		if input["practiceRef"] != nil {
			args["practiceRef"] = input["practiceRef"]
		}
		if e.CommandKey == nil {
			return invalidAPIResult()
		}
		args["commandKey"] = e.CommandKey(apiPrepare, args, ref, nil)
		for _, field := range []string{"bindingRef", "collection", "sourceId"} {
			if !sameJSON(args[field], obs[field]) {
				return invalidAPIResult()
			}
		}
		if tool == apiPrepare && (!sameJSON(args["name"], input["name"]) || !sameJSON(args["owner"], input["owner"])) {
			return invalidAPIResult()
		}
		alt := e.apiCall("SOURCE_API_EXTRACTION_REJECTED", apiPrepare, args)
		if alt["action"] != "CALL_TOOL" {
			return invalidAPIResult()
		}
		delete(alt, "contract")
		next := apiBlock("SOURCE_API_EXTRACTION_REJECTED", "Ripeti la preparazione con i parametri di estrazione corretti.", "AGENT")
		next["alternatives"] = []Object{alt}
		return next
	}
	return invalidAPIResult()
}

func (e Engine) apiFailure(c manifest.Capability, code string, args, obs Object) Object {
	if c.ToolName == "source.onboarding.revision.prepare" && args["incidentKey"] != nil {
		switch code {
		case "ONB_API_SCHEMA_OBSERVATION_CHANGED", "ONB_REVISION_PARENT_DRIFT", "ONB_SCHEMA_ISSUE_NOT_OPEN":
			return e.apiCall(code, apiDelta, apiDeltaArgs(args))
		case "POSITION_LOST":
			return apiPositionLost(obs)
		}
	}
	if c.ToolName == apiNotices && code == "INVALID_TOOL_ARGUMENTS" {
		return e.apiCall(code, apiNotices, Object{})
	}
	if lookup(args, "unitProfileRef.unitRef") == "collection:0" && c.ToolName == "source.analysis.plan" {
		switch code {
		case "ONB_UNIT_SCHEMA_CHANGED", "ONB_UNIT_PROFILE_CHANGED":
			return e.apiCall(code, apiRead, Object{"view": "UNIT", "profileId": lookup(args, "unitProfileRef.profileId"), "unitRef": "collection:0"})
		case "ONB_UNIT_REJECTED", "ONB_PROFILE_UNIT_NOT_FOUND", "ONB_FILE_PROFILE_NOT_FOUND", "ONB_UNIT_PROFILE_OUTDATED":
			return apiBlock(code, "Verifica la disponibilità del profilo della collezione.", "OPERATOR")
		}
	}
	if code != "ONB_API_PLAINTEXT_FORBIDDEN" && (c.NextPolicy != "sourceAPI" || code == "NO_APPLICABLE_GRANT" || AdmissionWindowCode(code)) {
		return nil
	}
	switch code {
	case "ONB_API_PLAINTEXT_FORBIDDEN", "SOURCE_CREDENTIAL_REJECTED", "ONB_API_SOURCE_CREDENTIAL_REJECTED":
		message := "Inserisci la credenziale nel form autenticato della THS. Non incollarla in chat."
		if read := e.apiCall(code, apiRead, Object{"view": "OPEN"}); read["action"] == "CALL_TOOL" {
			next := apiBlock(code, message, "HUMAN_THS")
			next["alternatives"] = []Object{alternative(apiRead, Object{"view": "OPEN"}, code, "Leggi la pratica per ritrovare il form THS.")}
			return next
		}
		return ManualBlock(code, message, "HUMAN_THS")
	case "SOURCE_API_ENDPOINT_INVALID":
		return e.apiInput(code, apiRegistration, "Indica l’origine HTTPS pubblica della fonte, usando solo il nome host e l’eventuale porta.")
	case "SOURCE_BINDING_NOT_ALLOWED":
		return ManualBlock(code, "L’operatore deve verificare e approvare l’origine nella configurazione governata del tenant.", "OPERATOR")
	case "POSITION_LOST":
		position, _ := obs["sourceAPI"].(Object)
		return apiPositionLost(position)
	case "SOURCE_API_RECEIPT_REQUIRED":
		return e.apiCall(code, apiRead, Object{"commandKey": args["commandKey"]})
	case "ONB_API_COMMAND_NOT_FOUND":
		if original, ok := obs["prepareArguments"].(Object); ok && original["commandKey"] == args["commandKey"] {
			return e.apiCall(code, apiPrepare, original)
		}
	case "ONB_API_SOURCE_UNAVAILABLE", "SOURCE_UNAVAILABLE", "SOURCE_RATE_LIMITED":
		if obs["retryable"] == true && e.Valid(c.ToolName, args) {
			next := e.apiPoll(code, c.ToolName, maps.Clone(args), obs, nil, "READY", "REJECTED", "BLOCKED")
			if next["action"] == "POLL" {
				return next
			}
		}
	case "INVALID_TOOL_ARGUMENTS":
		if c.ToolName != apiBindings && !(c.ToolName == apiPrepare && args["practiceRef"] == nil) {
			return e.apiCall(code, apiRead, Object{"view": "OPEN"})
		}
		return e.apiCall(code, apiBindings, Object{})
	}
	return apiBlock(code, "Chiedi all’operatore di verificare il collegamento e lo stato della richiesta.", "OPERATOR")
}
