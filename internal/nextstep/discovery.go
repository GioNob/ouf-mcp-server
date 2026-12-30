package nextstep

import (
	"slices"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/google/uuid"
)

const planIntentMessage = "Prima di chiamare source.analysis.plan, usa intentHint per riformulare ogni intent in italiano. Descrivi che cosa rappresenta la colonna in base al nome e al tipo."
const reformulationIntentHint = "Scegli un termine di 1–3 parole. Prova la parola che esprime il concetto, un sinonimo, un concetto più generale o l’equivalente inglese."

func intentHint(_ Object, column Object, name string) Object {
	hint := Object{"originalName": name}
	if typ, ok := get(column, nil, "dataType|inferredType|inferredDataType|type").(string); ok && utf8.RuneCountInString(typ) <= 80 {
		hint["dataType"] = typ
	}
	return hint
}

func (e Engine) discoveryContinuation(input, owner Object) Object {
	if !manifest.LiveCatalogsEnabled() {
		return nil
	}
	id, _ := owner["continuationRequestId"].(string)
	if id == "" || id == input["requestId"] || !analysis.CanonicalUUID(id) || owner["state"] != "SUCCEEDED" {
		return nil
	}
	args := Object{"requestId": id}
	if e.Valid == nil || !e.Valid("semantic.discovery.status", args) {
		return nil
	}
	next := e.apiCall("DISCOVERY_PENDING", "semantic.discovery.status", args)
	next["userMessage"] = "Conservo i risultati locali e verifico la continuazione della ricerca."
	return next
}

func (e Engine) discoveryChoice(input, owner Object) Object {
	if input["analysisId"] != nil || owner["state"] != "SUCCEEDED" || e.CommandKey == nil || e.Valid == nil {
		return nil
	}
	request, _ := owner["requestId"].(string)
	if !analysis.CanonicalUUID(request) || request != input["requestId"] {
		return nil
	}
	rows, _ := owner["candidates"].([]any)
	ids, _ := owner["adoptableCandidateIds"].([]any)
	const tool = "semantic.discovery.adopt"
	const reason = "CANDIDATE_SELECTION_REQUIRED"
	var choices []Object
	for _, v := range rows {
		row, _ := v.(Object)
		id, _ := row["candidateId"].(string)
		if !analysis.CanonicalUUID(id) || !slices.Contains(ids, any(id)) {
			continue
		}
		provider, _ := row["providerId"].(string)
		trust, _ := row["providerTrust"].(string)
		if provider == "" || trust == "" {
			continue
		}
		args := Object{"requestId": request, "candidateId": id}
		args["commandKey"] = e.CommandKey(tool, args, owner, input)
		if e.Valid(tool, args) {
			choices = append(choices, alternative(tool, args, reason, "Catalogo "+provider+". Autorevolezza "+trust+". Adotta in bozza solo dopo la scelta esplicita della persona."))
		}
		if len(choices) == 4 {
			break
		}
	}
	if len(choices) == 0 {
		return nil
	}
	return draftDecision(reason, "Chiedi alla persona quale proposta adottare in bozza.", choices)
}

func (e Engine) emptyCandidates(input Object) Object {
	return e.discoveryDecisions(input, "DISCOVERY_NO_CANDIDATES", "La ricerca si è conclusa senza candidati disponibili.", true)
}

func reformulationOption(tool string, args Object, reason, message string) Object {
	option := alternative(tool, args, reason, message)
	option["intentHint"] = reformulationIntentHint
	return option
}

func (e Engine) discoveryDecisions(input Object, reason, message string, offerReformulation bool) Object {
	id, _ := input["analysisId"].(string)
	request, _ := input["requestId"].(string)
	options := []Object{}
	if offerReformulation && id == "" {
		options = append(options, reformulationOption("semantic.discovery.request", Object{"idempotencyKey": uuid.NewString()}, reason, "Completa intent con un termine di 1–3 parole e indica tipo e lingue della nuova ricerca."))
		message += " Puoi riprovare con un termine di 1–3 parole."
	} else if offerReformulation && e.ReformulationColumn != nil {
		if column, ok := e.ReformulationColumn(id, request); ok {
			args := Object{"replanOf": id, "requestId": request, "column": column, "commandKey": uuid.NewString()}
			options = append(options, reformulationOption("source.analysis.plan", args, reason, "Completa intent con un nuovo termine di 1–3 parole per la colonna indicata."))
			message += " Puoi riprovare con un termine di 1–3 parole per la stessa colonna."
		}
	}
	proposal, exclusion := uuid.NewString(), uuid.NewString()
	if id != "" && request != "" && e.DecisionKeys != nil {
		var err error
		proposal, exclusion, err = e.DecisionKeys(id, request)
		if err != nil {
			return ManualBlock("ANALYSIS_STORE_UNAVAILABLE", "Verifica le decisioni registrate per la richiesta.", "OPERATOR")
		}
	}
	key := func(command string) Object {
		args := Object{"commandKey": command}
		if id != "" {
			args["analysisId"] = id
		}
		return args
	}
	if e.CanPropose != nil && e.CanPropose() {
		options = append(options, alternative("semantic.propose", key(proposal), reason, "Prepara una proposta semantica per la colonna."))
		message += " Puoi proporre un termine con semantic.propose."
	}
	if id != "" {
		message += " Puoi escludere la colonna dal mapping motivando la scelta."
		options = append(options, alternative(onboardingCreate, key(exclusion), reason, "Imposta extractionDecision a EXCLUDE nel mapping della colonna e spiega la motivazione all’utente."))
	}
	return draftDecision(reason, message, options)
}
