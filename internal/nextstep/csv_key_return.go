package nextstep

import (
	"fmt"
	"strings"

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
	msg, told := csvKeyQuestions(r)

	offer := r.KeyOffer
	if offer == nil || e.Valid == nil || e.CommandKey == nil {
		return ManualBlock(code, msg, "AGENT")
	}
	var options []Object
	add := func(key string, plan *analysis.CSVReading, label, byHand string) {
		options = e.csvAnswer(options, id, p, r, key, plan, label, byHand)
	}
	add(r.KeyAnswer(id, offer.Revision), r.Reading, csvKeySamePlan, csvKeySameByHand)
	if len(k.Keys)+len(k.Links) > 1 {
		return draftDecision(code, msg, e.csvKeyChoices(options, id, p, r, told))
	}
	if len(k.Keys) == 1 {
		better := k.Keys[0].Better
		cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: offer.Revision}
		what := "la chiave."
		if len(k.Keys[0].Groups) > 1 {
			what = "la chiave dei gruppi che la persona ha indicato."
		}
		add(cmd.KeyConfirmation([]string{better}), offer.Other, "Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", presenta la proposta con questa chiave.",
			"Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", aggiungi il csvPlan precedente cambiando solo "+what)
		options = withRowNumbers(options, id, offer.Revision, code)
	} else {
		add("", offer.Optional, "Se l’elemento collegato può mancare, presenta la proposta con la sua chiave facoltativa.",
			"Se l’elemento collegato può mancare, aggiungi il csvPlan precedente con optionalKey true solo nel suo passaggio.")
	}
	return draftDecision(code, msg, options)
}

// csvKeyQuestions tells every question that is still open, and whether each one
// is in the message.
func csvKeyQuestions(r analysis.CSVRevision) (string, bool) {
	k := r.KeyReturn
	parts := csvKeyParts(r)
	if len(k.Links) > 0 && len(k.Keys)+len(k.Links) > 1 {
		if _, ok := fitWhole(messageMax, parts...); !ok {
			msg, n := fitList(messageMax, len(k.Keys)+len(k.Links), func(n int) []messagePart { return csvKeyList(*k, n) })
			return msg, n == len(k.Keys)+len(k.Links)
		}
	}
	return fitMessage(messageMax, parts...), true
}

// csvKeyList asks the first n questions in few words.
func csvKeyList(k orchestration.KeyReturn, n int) []messagePart {
	var keys, links []string
	for _, c := range k.Keys[:min(n, len(k.Keys))] {
		keys = append(keys, fmt.Sprintf("«%s» o «%s» (%d)", c.Key, c.Better, c.BetterRows))
	}
	for _, q := range k.Links[:max(0, n-len(k.Keys))] {
		links = append(links, fmt.Sprintf("%s (%d)", csvColumnNames(q.Key, 1), q.Rows))
	}
	var parts []messagePart
	if len(keys) > 0 {
		which := "Quale"
		if len(k.Keys) > 1 {
			which = "Per ogni gruppo di righe, quale"
		}
		parts = append(parts, need(fmt.Sprintf("Ora %s su %d. "+which+" colonna è il codice che la fonte assegna? Tra parentesi le righe che entrerebbero con la seconda: %s.", csvRowsEnter(k.Keys[0].Entered), k.Keys[0].Rows, strings.Join(keys, "; "))))
	}
	if len(links) > 0 {
		parts = append(parts, need("Quali elementi collegati possono mancare davvero? Tra parentesi le righe senza codice: "+strings.Join(links, ", ")+"."))
	}
	if left := len(k.Keys) + len(k.Links) - n; left > 0 {
		parts = append(parts, need(fmt.Sprintf("Altre domande senza spazio qui: %d. Le loro righe restano in quarantena.", left)))
	}
	return parts
}

func csvKeyParts(r analysis.CSVRevision) []messagePart {
	k := r.KeyReturn
	var parts []messagePart
	switch len(k.Keys) {
	case 0:
	case 1:
		c := k.Keys[0]
		text := fmt.Sprintf("Con la chiave «%s» %s su %d. Con «%s» ne entrerebbero %d.", c.Key, csvRowsEnter(c.Entered), c.Rows, c.Better, c.BetterRows)
		if names := csvGroupNames(r, c); names != "" {
			// The owner does not say which group has the better column.
			parts = append(parts, need(text+" La usano i gruppi "+names+": per quali va cambiata?"),
				extra("Il codice giusto è quello che la fonte assegna, diverso per ogni riga."))
		} else {
			parts = append(parts, need(text+" Quale delle due è il codice che la fonte assegna, diverso per ogni riga?"))
		}
		if manifest.CSVRowNumberEnabled() {
			parts = append(parts, extra(csvCanNumber))
		}
	default:
		c := k.Keys[0]
		parts = append(parts, need(fmt.Sprintf("Il piano ha più gruppi di righe: ora %s su %d.", csvRowsEnter(c.Entered), c.Rows)))
		// In a small message the last groups are left to the options, which
		// have every key.
		for n, c := range k.Keys {
			text := fmt.Sprintf("Con «%s» al posto di «%s» ne entrerebbero %d.", c.Better, c.Key, c.BetterRows)
			if n < 2 || len(k.Links) > 0 {
				parts = append(parts, need(text))
			} else {
				parts = append(parts, extra(text))
			}
		}
		parts = append(parts, need("Per ogni gruppo, quale colonna è il codice che la fonte assegna, diverso per ogni riga?"))
	}
	if len(k.Keys) > 0 {
		parts = append(parts, extra("Le righe con il codice mancante o ripetuto restano in quarantena."))
	}
	if len(k.Links) == 1 {
		n := k.Links[0].Rows
		rows, those := fmt.Sprintf("In %d righe", n), "entrano anche quelle righe; se no, restano in quarantena."
		if n == 1 {
			rows, those = "In 1 riga", "entra anche quella riga; se no, resta in quarantena."
		}
		parts = append(parts, need(rows+" manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, "+those))
	} else if len(k.Links) > 1 {
		parts = append(parts, need("A più elementi collegati manca il codice."))
		for _, q := range k.Links {
			rows := fmt.Sprintf("%d righe.", q.Rows)
			if q.Rows == 1 {
				rows = "1 riga."
			}
			parts = append(parts, need("Senza "+csvColumnNames(q.Key, 1)+": "+rows))
		}
		parts = append(parts, need("Ognuno di questi può mancare davvero? Se sì, quelle righe entrano; se no, restano in quarantena."))
	}
	return append(parts, extra(csvKeyPage))
}

// csvGroupNames names the groups when more than one has the key.
func csvGroupNames(r analysis.CSVRevision, c orchestration.KeyCount) string {
	if len(c.Groups) < 2 || r.Reading == nil {
		return ""
	}
	var names []string
	for _, n := range c.Groups {
		if n < len(r.Reading.Groups) {
			names = append(names, r.Reading.Groups[n].ID)
		}
	}
	return csvColumnNames(names, 3)
}

// csvKeyChoices offers the plans that answer several questions at once. A plan
// that keeps something is an answer only with the command key given here. A
// question without room keeps its rows out: no whole plan can answer it.
func (e Engine) csvKeyChoices(options []Object, id string, p analysis.CSVPin, r analysis.CSVRevision, told bool) []Object {
	k, offer := r.KeyReturn, r.KeyOffer
	for _, c := range []struct {
		choice string
		plan   *analysis.CSVReading
		label  string
	}{
		{"KEYS", offer.Other, "Se la persona sceglie le altre colonne indicate e nient’altro, presenta la proposta con queste chiavi."},
		{"LINKS", offer.Optional, "Se la persona tiene le chiavi e dice che gli elementi collegati indicati possono mancare, presenta questa proposta."},
		{"ALL", offer.Both, "Se la persona sceglie le altre colonne e dice che gli elementi collegati possono mancare, presenta questa proposta."},
	} {
		if c.plan != nil && told {
			options = e.csvAnswer(options, id, p, r, r.KeyChoice(id, offer.Revision, c.choice), c.plan, c.label, "Aggiungi il csvPlan. "+c.label)
		}
	}
	if len(k.Keys) == 1 && len(k.Links) == 1 && offer.Both != nil && told && !manifest.CSVRowNumberEnabled() {
		return options // The whole plans are all the possible answers.
	}
	label := "Dopo la risposta a ogni domanda, aggiungi il csvPlan precedente e cambia solo ciò che la persona ha scelto: key dei gruppi indicati, optionalKey true nei passaggi che possono mancare. Il resto vale come confermato."
	if len(k.Keys) > 0 && manifest.CSVRowNumberEnabled() {
		label += " Se nessuna colonna è un codice, rowNumbers true al posto di key, anche nei gruppi."
	}
	return e.csvAnswer(options, id, p, r, r.KeyChoice(id, offer.Revision, "MIXED"), nil, "", label)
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
