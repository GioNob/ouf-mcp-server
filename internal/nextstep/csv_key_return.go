package nextstep

import (
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	csvKeyPage     = "Vedrai quali sono, con il motivo, nella pagina di approvazione."
	csvKeySamePlan = "Solo se la persona conferma, presenta di nuovo la stessa proposta. Le altre righe restano in quarantena."

	csvKeySameByHand = "Solo se la persona conferma, aggiungi il csvPlan precedente invariato."
)

// csvWaitMessage never calls a refusal a service that is down.
func csvWaitMessage(r analysis.CSVRevision) string {
	if r.Unexplained > 0 {
		return "Il servizio ha rifiutato la proposta senza dirne il motivo. Il lavoro è salvato. La ripresento io ancora poche volte: se il rifiuto resta, ti chiedo come procedere."
	}
	return csvServiceWait
}

// csvUnexplained gives the work back to the person. Nothing of the proposal is
// known to be wrong, so the message says only what has happened.
func (e Engine) csvUnexplained(id string, p analysis.CSVPin, r analysis.CSVRevision) Object {
	const code = analysis.CSVUnexplained
	msg := "Il servizio rifiuta la proposta senza dirne il motivo e ho smesso di ripresentarla. File e scelte sono salvati. Avvisa chi gestisce il servizio e indica il codice " + code + ". Vuoi che la ripresenti, per esempio dopo il suo intervento, oppure vuoi cambiare la proposta?"
	if r.KeyOffer == nil || e.Valid == nil || e.CommandKey == nil {
		return ManualBlock(code, msg, "AGENT")
	}
	options := e.csvAnswer(nil, id, p, r, r.KeyAnswer(id, r.KeyOffer.Revision), r.Reading, "Solo se la persona lo chiede, presenta di nuovo la stessa proposta.", "Solo se la persona lo chiede, aggiungi il csvPlan precedente invariato.")
	return draftDecision(code, msg, append(options, csvReread(id, code, "Se la persona vuole cambiare la proposta, rileggi la bozza e correggi il piano con lei.")))
}

// csvAnswer is one complete command. A plan that cannot be offered whole is
// left to the agent, who has it in the conversation.
func (e Engine) csvAnswer(options []Object, id string, p analysis.CSVPin, r analysis.CSVRevision, key string, plan *analysis.CSVReading, label, byHand string) []Object {
	const tool = "source.analysis.decide"
	code := r.Reasons[0]
	args := Object{"analysisId": id, "expectedRevision": r.KeyOffer.Revision, "rowAction": "PROPOSE"}
	if plan != r.Reading && plan != nil && plan.PrivateVocabulary() {
		plan = nil // Only the saved plan can be cited without its private words.
	}
	if plan != nil {
		args["csvPlan"] = p.PlanOffer(*plan)
	}
	if args["commandKey"] = key; key == "" {
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	}
	if plan != nil && e.Valid(tool, args) {
		return append(options, alternative(tool, args, code, label))
	}
	delete(args, "csvPlan")
	return append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": byHand})
}

// csvKeyReturn asks what only the person knows: which column the source gives
// to each thing, or whether a linked object can be absent.
func (e Engine) csvKeyReturn(id string, p analysis.CSVPin, r analysis.CSVRevision) Object {
	k, code := r.KeyReturn, r.Reasons[0]
	if k.Identical > 0 || code == orchestration.IdenticalRows {
		return e.csvIdenticalRows(id, p, r)
	}
	var parts []messagePart
	if len(k.Keys) == 1 {
		c := k.Keys[0]
		parts = append(parts, need(fmt.Sprintf("Con la chiave «%s» %s su %d. Con «%s» ne entrerebbero %d. Quale delle due è il codice che la fonte assegna, diverso per ogni riga?", c.Key, csvRowsEnter(c.Entered), c.Rows, c.Better, c.BetterRows)))
	} else if len(k.Keys) > 1 {
		// One sentence for each group, then the question. In a small message
		// the last groups are left to the options, which have every key.
		c := k.Keys[0]
		parts = append(parts, need(fmt.Sprintf("Il piano ha più gruppi di righe: ora %s su %d.", csvRowsEnter(c.Entered), c.Rows)))
		for n, c := range k.Keys {
			text := fmt.Sprintf("Con «%s» al posto di «%s» ne entrerebbero %d.", c.Better, c.Key, c.BetterRows)
			if n < 2 {
				parts = append(parts, need(text))
			} else {
				parts = append(parts, extra(text))
			}
		}
		parts = append(parts, need("Per ogni gruppo, quale colonna è il codice che la fonte assegna, diverso per ogni riga?"))
	}
	if len(k.Keys) == 1 && manifest.CSVRowNumberEnabled() {
		parts = append(parts, extra(csvCanNumber))
	}
	if len(k.Keys) > 0 {
		parts = append(parts, extra("Le righe con il codice mancante o ripetuto restano in quarantena."))
	}
	if k.Missing > 0 {
		rows, those := fmt.Sprintf("In %d righe", k.Missing), "entrano anche quelle righe; se no, restano in quarantena."
		if k.Missing == 1 {
			rows, those = "In 1 riga", "entra anche quella riga; se no, resta in quarantena."
		}
		parts = append(parts, need(rows+" manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, "+those))
	}
	parts = append(parts, extra(csvKeyPage))
	msg := fitMessage(messageMax, parts...)

	offer := r.KeyOffer
	if offer == nil || e.Valid == nil || e.CommandKey == nil {
		return ManualBlock(code, msg, "AGENT")
	}
	var options []Object
	add := func(key string, plan *analysis.CSVReading, label, byHand string) {
		options = e.csvAnswer(options, id, p, r, key, plan, label, byHand)
	}
	add(r.KeyAnswer(id, offer.Revision), r.Reading, csvKeySamePlan, csvKeySameByHand)
	if len(k.Keys) == 1 {
		better := k.Keys[0].Better
		cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: offer.Revision}
		add(cmd.KeyConfirmation([]string{better}), offer.Other, "Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", presenta la proposta con questa chiave.",
			"Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", aggiungi il csvPlan precedente cambiando solo la chiave.")
		options = withRowNumbers(options, id, offer.Revision, code)
	} else if len(k.Keys) > 1 {
		add("", offer.Other, "Se la persona sceglie le altre colonne per tutti i gruppi, presenta la proposta con queste chiavi.",
			"Se la persona sceglie le altre colonne, aggiungi il csvPlan precedente cambiando solo la chiave dei gruppi indicati.")
	}
	if k.Missing > 0 {
		add("", offer.Optional, "Se l’elemento collegato può mancare, presenta la proposta con la sua chiave facoltativa.",
			"Se l’elemento collegato può mancare, aggiungi il csvPlan precedente con optionalKey true solo nel suo passaggio.")
	}
	if len(k.Keys) > 1 {
		options = append(options, csvReread(id, code, "Se la persona sceglie un’altra colonna solo per alcuni gruppi, rileggi la bozza e cambia la chiave di quelli. Gli altri restano come sono."))
	}
	return draftDecision(code, msg, options)
}

func csvRowsEnter(n int64) string {
	switch n {
	case 0:
		return "non entra nessuna riga"
	case 1:
		return "entra 1 riga"
	}
	return fmt.Sprintf("entrano %d righe", n)
}

// csvIdenticalRows sends the person to the protected page. The same plan can
// only follow that answer. Another plan is always possible, and leaves it.
func (e Engine) csvIdenticalRows(id string, p analysis.CSVPin, r analysis.CSVRevision) Object {
	k, code := r.KeyReturn, r.Reasons[0]
	msg := "Ci sono righe identiche. Scegli nella pagina protetta se far entrare una riga per gruppo, poi scrivi «fatto»."
	if k.Identical > 0 {
		groups := fmt.Sprintf("%d gruppi", k.Groups)
		if k.Groups == 1 {
			groups = "un gruppo"
		}
		msg = fmt.Sprintf("Ci sono %d righe identiche in %s. Nella pagina protetta del rifiuto scegli se far entrare una riga per gruppo. Scrivi «fatto» dopo la scelta.", k.Identical, groups)
	}
	if analysis.CSVReasonsLink(p.PracticeRef, r.ReasonsURL) && runes(msg+" "+r.ReasonsURL) <= messageMax {
		msg += " " + r.ReasonsURL
	}
	args := Object{"analysisId": id, "view": "ROW_MODEL"}
	if e.Valid == nil || !e.Valid("source.analysis.read", args) {
		return ManualBlock(code, msg, "HUMAN_THS")
	}
	return Block(code, "", msg, manualOption{tool: "source.analysis.read", args: args, reason: code, message: "Dopo «fatto» rileggi lo stato della pratica."},
		manualOption{tool: "source.analysis.read", args: Object{"analysisId": id, "view": "TABLE_DRAFT"}, reason: code, message: "Solo se la persona vuole cambiare la chiave o i gruppi, rileggi la bozza e presenta il piano cambiato."})
}
