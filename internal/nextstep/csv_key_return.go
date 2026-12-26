package nextstep

import (
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

const (
	csvKeyPage     = "Vedrai quali sono, con il motivo, nella pagina di approvazione."
	csvKeySamePlan = "Solo se la persona conferma, presenta di nuovo la stessa proposta. Le altre righe restano in quarantena."
)

// csvKeyReturn asks what only the person knows: which column the source gives
// to each thing, or whether a linked object can be absent. No card exists yet,
// so there is no link to show. Every answer is one complete command.
func (e Engine) csvKeyReturn(id string, p analysis.CSVPin, r analysis.CSVRevision) Object {
	const tool = "source.analysis.decide"
	k, code := r.KeyReturn, r.Reasons[0]
	var parts []messagePart
	if len(k.Keys) > 0 {
		c := k.Keys[0]
		enter := fmt.Sprintf("entrano %d righe", c.Entered)
		switch c.Entered {
		case 0:
			enter = "non entra nessuna riga"
		case 1:
			enter = "entra 1 riga"
		}
		parts = append(parts, need(fmt.Sprintf("Con la chiave «%s» %s su %d. Con «%s» ne entrerebbero %d. Quale delle due è il codice che la fonte assegna, diverso per ogni riga?", c.Key, enter, c.Rows, c.Better, c.BetterRows)),
			extra("Le righe con il codice mancante o ripetuto restano in quarantena."))
		if more := len(k.Keys) - 1; more > 0 {
			parts = append(parts, extra("La stessa domanda vale per altri gruppi di righe."))
		}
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
		args := Object{"analysisId": id, "expectedRevision": offer.Revision, "rowAction": "PROPOSE"}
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
			options = append(options, alternative(tool, args, code, label))
		} else if byHand != "" {
			delete(args, "csvPlan")
			options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": byHand})
		}
	}
	add(r.KeyAnswer(id, offer.Revision), r.Reading, csvKeySamePlan, "Solo se la persona conferma, aggiungi il csvPlan precedente invariato.")
	if len(k.Keys) > 0 {
		better := k.Keys[0].Better
		cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: offer.Revision}
		add(cmd.KeyConfirmation([]string{better}), offer.Other, "Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", presenta la proposta con questa chiave.",
			"Se la persona sceglie "+csvColumnNames([]string{better}, 1)+", aggiungi il csvPlan precedente cambiando solo la chiave.")
	}
	if k.Missing > 0 {
		add("", offer.Optional, "Se l’elemento collegato può mancare, presenta la proposta con la sua chiave facoltativa.",
			"Se l’elemento collegato può mancare, aggiungi il csvPlan precedente con optionalKey true solo nel suo passaggio.")
	}
	return draftDecision(code, msg, options)
}
