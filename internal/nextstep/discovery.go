package nextstep

import (
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/google/uuid"
)

const planIntentMessage = "Prima di chiamare source.analysis.plan, usa intentHint per riformulare ogni intent in italiano. Descrivi che cosa rappresenta la colonna senza copiare i valori di esempio."
const reformulationIntentHint = "Scegli un termine di 1–3 parole. Prova la parola che esprime il concetto, un sinonimo, un concetto più generale o l’equivalente inglese."

// Use structural hints and aggregate counts only.
func intentHint(page, column Object, name string) Object {
	hint := Object{"originalName": name}
	if typ, ok := get(column, nil, "dataType|inferredType|inferredDataType|type").(string); ok && utf8.RuneCountInString(typ) <= 80 {
		hint["dataType"] = typ
	}
	count := get(column, nil, "distinctCount|distinctValueCount|distinctValuesCount")
	if count == nil {
		// Earlier profiles used a numeric distinctValues for the count alone.
		switch v := column["distinctValues"].(type) {
		case json.Number, float64, int:
			count = v
		}
	}
	if n, err := strconv.Atoi(fmt.Sprint(count)); err == nil && n >= 0 {
		hint["distinctCount"] = n
	}

	return hint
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
