package nextstep

import (
	"fmt"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const (
	csvKeyWhere    = "Vedrai quali sono, con il motivo, nella pagina di approvazione."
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
	offer := r.KeyOffer
	page := csvKeyPageOf(r)
	msg := page.message
	if offer == nil || e.Valid == nil || e.CommandKey == nil {
		return ManualBlock(code, msg, "AGENT")
	}
	if !page.whole {
		return draftDecision(code, msg, e.csvKeyPageAnswers(id, p, r, page))
	}
	var options []Object
	add := func(key string, plan *analysis.CSVReading, label, byHand string) {
		options = e.csvAnswer(options, id, p, r, key, plan, label, byHand)
	}
	add(r.KeyAnswer(id, offer.Revision), r.Reading, csvKeySamePlan, csvKeySameByHand)
	if k.Count() > 1 {
		return draftDecision(code, msg, e.csvKeyChoices(options, id, p, r))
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
	} else if offer.Optional != nil || r.Reading != nil && r.Reading.HasLinkQuestion(k.Links[0]) {
		add("", offer.Optional, "Se l’elemento collegato può mancare, presenta la proposta con la sua chiave facoltativa.",
			"Se l’elemento collegato può mancare, aggiungi il csvPlan precedente con optionalKey true solo nel suo passaggio.")
	}
	return draftDecision(code, msg, options)
}

// csvKeyPage is a message with some questions: from one place of the refusal
// to another. It is whole when it asks everything at once.
type csvKeyPage struct {
	message  string
	from, to int
	whole    bool
}

// csvKeyPageOf tells as many questions as the message can hold, starting from
// the first one that the person has not seen. Only the names are shortened,
// never the questions: those without room are on the next page.
func csvKeyPageOf(r analysis.CSVRevision) csvKeyPage {
	page := csvKeyPage{to: r.KeyReturn.Count()}
	var answered []bool
	if r.KeyOffer != nil {
		page.from, answered = r.KeyOffer.From, r.KeyOffer.Answered
	}
	var open []int
	for n := page.from; n < page.to; n++ {
		if n >= len(answered) || !answered[n] {
			open = append(open, n)
		}
	}
	page.whole = len(open) == page.to
	if msg, ok := fitWhole(messageMax, csvKeyParts(r, r.KeyReturn.Part(open))...); ok {
		page.message = msg
		return page
	}
	for n := len(open); n > 0; n-- {
		// One question alone can also name fewer columns of its key.
		for _, columns := range []int{8, 3, 1} {
			msg, ok := fitNames(messageMax, csvKeyList(r, r.KeyReturn.Part(open[:n]), columns, len(open)-n)...)
			if ok {
				page.message = msg
				if n < len(open) {
					page.to, page.whole = open[n], false
				}
				return page
			}
			if n > 1 {
				break
			}
		}
	}
	return page
}

// csvKeyList asks these questions in few words, and tells how many are left.
func csvKeyList(r analysis.CSVRevision, k orchestration.KeyReturn, columns, left int) []messagePart {
	if r.RowOutcome != nil {
		return csvKeyParts(r, k)
	}
	var keys, links []string
	for _, c := range k.Keys {
		where := ""
		if names := csvQuestionGroups(r, c); names != "" {
			where = names + ": "
		}
		keys = append(keys, fmt.Sprintf("%s%s o «%s» (%d)", where, csvKeyNames(strings.Split(c.Key, "» e «"), columns), csvQuestionName(c.Better), c.BetterRows))
	}
	for _, q := range k.Links {
		links = append(links, fmt.Sprintf("%s (%d)", csvLinkNames(q, columns), q.Rows))
	}
	var parts []messagePart
	if len(keys) > 0 && columns == 1 {
		// At most three group names, one key column and one alternative.
		parts = append(parts, need("Quale colonna è il codice che la fonte assegna? Tra parentesi le righe con la seconda: "+keys[0]+"."))
	} else if len(keys) > 0 {
		which := "Quale"
		if len(r.KeyReturn.Keys) > 1 {
			which = "Per ogni gruppo di righe, quale"
		}
		parts = append(parts, need(fmt.Sprintf("Ora %s su %d. "+which+" colonna è il codice che la fonte assegna? Tra parentesi le righe che entrerebbero con la seconda: %s.", csvRowsEnter(k.Keys[0].Entered), k.Keys[0].Rows, strings.Join(keys, "; "))))
	}
	if len(links) > 0 {
		parts = append(parts, need("Quali elementi collegati possono mancare davvero? Tra parentesi le righe senza codice: "+strings.Join(links, "; ")+"."))
	}
	switch {
	case left == 1:
		parts = append(parts, need("Poi ti faccio un’altra domanda."))
	case left > 1:
		parts = append(parts, need(fmt.Sprintf("Poi ti faccio le altre %d domande.", left)))
	}
	return parts
}

// Literal quotation marks must not split a name into several abbreviations.
var csvNameQuotes = strings.NewReplacer(`\`, `\\`, "«", `\‹`, "»", `\›`)

func csvQuestionName(s string) string {
	return csvNameQuotes.Replace(s)
}

func csvWholeKey(key string) string {
	names := strings.Split(key, "» e «")
	return csvKeyNames(names, len(names))
}

// csvKeyNames joins the columns of one key.
func csvKeyNames(key []string, columns int) string {
	names := make([]string, min(len(key), columns))
	for i := range names {
		names[i] = csvQuestionName(key[i])
	}
	if len(key) > columns {
		return "«" + strings.Join(names, "», «") + "»" + fmt.Sprintf(" e altre %d", len(key)-columns)
	}
	return "«" + strings.Join(names, "» e «") + "»"
}

// csvLinkNames names a linked object by its whole key and, when another
// question has the same columns, by the way that reaches it.
func csvLinkNames(q orchestration.LinkCount, columns int) string {
	names := csvKeyNames(q.Key, columns)
	if q.Through != "" {
		names += " tramite «" + csvQuestionName(q.Through) + "»"
	}
	return names
}

// csvQuestionGroups names the groups of a question when its key alone does not
// tell which rows it is about.
func csvQuestionGroups(r analysis.CSVRevision, c orchestration.KeyCount) string {
	same := 0
	for _, other := range r.KeyReturn.Keys {
		if other.Key == c.Key {
			same++
		}
	}
	if r.Reading == nil || len(c.Groups) == 0 || same < 2 && len(c.Groups) < 2 {
		return ""
	}
	var names []string
	for _, n := range c.Groups {
		if n < len(r.Reading.Groups) {
			names = append(names, csvQuestionName(r.Reading.Groups[n].ID))
		}
	}
	return csvColumnNames(names, 3)
}

func csvKeyParts(r analysis.CSVRevision, k orchestration.KeyReturn) []messagePart {
	if r.RowOutcome != nil {
		var parts []messagePart
		for _, c := range k.Keys {
			parts = append(parts, need("Quale chiave identifica il record alla fonte, "+csvWholeKey(c.Key)+" o «"+csvQuestionName(c.Better)+"»?"))
		}
		for _, q := range k.Links {
			parts = append(parts, need("La chiave collegata "+csvKeyNames(q.Key, 3)+" può essere facoltativa?"))
		}
		return parts
	}
	var parts []messagePart
	switch {
	case len(k.Keys) == 0:
	case len(r.KeyReturn.Keys) == 1:
		c := k.Keys[0]
		text := fmt.Sprintf("Con la chiave %s %s su %d. Con «%s» ne entrerebbero %d.", csvWholeKey(c.Key), csvRowsEnter(c.Entered), c.Rows, csvQuestionName(c.Better), c.BetterRows)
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
		for _, c := range k.Keys {
			where := ""
			if names := csvQuestionGroups(r, c); names != "" {
				where = " (" + names + ")"
			}
			parts = append(parts, need(fmt.Sprintf("Con «%s» al posto di %s%s ne entrerebbero %d.", csvQuestionName(c.Better), csvWholeKey(c.Key), where, c.BetterRows)))
		}
		parts = append(parts, need("Per ogni gruppo, quale colonna è il codice che la fonte assegna, diverso per ogni riga?"))
	}
	if len(k.Keys) > 0 {
		parts = append(parts, extra("I conteggi sono provvisori. Se confermi le copie identiche entra una riga per gruppo."))
	}
	if len(k.Links) == 1 && len(r.KeyReturn.Links) == 1 {
		q := k.Links[0]
		rows, those := fmt.Sprintf("In %d righe", q.Rows), "entrano anche quelle righe; se no, restano in quarantena."
		if q.Rows == 1 {
			rows, those = "In 1 riga", "entra anche quella riga; se no, resta in quarantena."
		}
		if len(q.Elements) > 1 {
			// The owner puts together the keys of all the objects that lack one.
			parts = append(parts, need(rows+" manca il codice di un elemento collegato, fra quelli con "+csvKeyNames(q.Key, len(q.Key))+". Quali possono mancare davvero? Se possono, "+those))
		} else {
			parts = append(parts, need(rows+" manca il codice di un elemento collegato. Quell’elemento può mancare davvero? Se sì, "+those))
		}
	} else if len(k.Links) > 0 {
		parts = append(parts, need("A più elementi collegati manca il codice."))
		for _, q := range k.Links {
			rows := fmt.Sprintf("%d righe.", q.Rows)
			if q.Rows == 1 {
				rows = "1 riga."
			}
			parts = append(parts, need("Senza "+csvLinkNames(q, len(q.Key))+": "+rows))
		}
		parts = append(parts, need("Ognuno di questi può mancare davvero? Se sì, quelle righe entrano; se no, restano in quarantena."))
	}
	return append(parts, extra(csvKeyWhere))
}

// csvGroupNames names the groups when more than one has the key.
func csvGroupNames(r analysis.CSVRevision, c orchestration.KeyCount) string {
	if len(c.Groups) < 2 || r.Reading == nil {
		return ""
	}
	var names []string
	for _, n := range c.Groups {
		if n < len(r.Reading.Groups) {
			names = append(names, csvQuestionName(r.Reading.Groups[n].ID))
		}
	}
	return csvColumnNames(names, 3)
}

// csvKeyChoices offers the plans that answer several questions at once. A plan
// that keeps something is an answer only with the command key given here. They
// are for a message with every question: see csvKeyPageAnswers for the others.
func (e Engine) csvKeyChoices(options []Object, id string, p analysis.CSVPin, r analysis.CSVRevision) []Object {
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
		if c.plan != nil {
			options = e.csvAnswer(options, id, p, r, r.KeyChoice(id, offer.Revision, c.choice), c.plan, c.label, "Aggiungi il csvPlan. "+c.label)
		}
	}
	if len(k.Keys) == 1 && len(k.Links) == 1 && offer.Both != nil && !manifest.CSVRowNumberEnabled() {
		return options // The whole plans are all the possible answers.
	}
	label := "Dopo la risposta a ogni domanda, aggiungi il csvPlan precedente e cambia solo ciò che la persona ha scelto: key dei gruppi indicati, optionalKey true nei passaggi che possono mancare. Il resto vale come confermato."
	if len(k.Keys) > 0 && manifest.CSVRowNumberEnabled() {
		label += " Se nessuna colonna è un codice, rowNumbers true al posto di key, anche nei gruppi."
	}
	return e.csvAnswer(options, id, p, r, r.KeyChoice(id, offer.Revision, "MIXED"), nil, "", label)
}

// csvKeyPageAnswers offers the answers to one page. They say nothing of the
// questions that the person has not seen yet.
func (e Engine) csvKeyPageAnswers(id string, p analysis.CSVPin, r analysis.CSVRevision, page csvKeyPage) []Object {
	plan, now := r.Reading, *r.Reading
	if r.KeyOffer.Plan != nil {
		now = *r.KeyOffer.Plan
		if analysis.Digest(now) != analysis.Digest(*r.Reading) {
			plan = nil // Nobody has saved the answers so far: only the agent has them.
		}
	}
	key := func(choice string) string {
		return r.PageAnswer(id, r.KeyOffer.Revision, choice, page.from, page.to, now)
	}
	after := " Le altre righe restano in quarantena."
	if page.to < r.KeyReturn.Count() {
		after = " Ricevi poi le altre domande."
	}
	options := e.csvAnswer(nil, id, p, r, key("SAME"), plan, "Solo se la persona tiene tutto ciò che è scritto qui, presenta di nuovo lo stesso piano."+after,
		"Solo se la persona tiene tutto ciò che è scritto qui, aggiungi l’ultimo csvPlan presentato, invariato."+after)
	label := "Dopo la risposta a ognuna di queste domande, aggiungi l’ultimo csvPlan presentato e cambia solo ciò che la persona ha scelto: key dei gruppi indicati, optionalKey true nei passaggi che possono mancare."
	if page.from < len(r.KeyReturn.Keys) && manifest.CSVRowNumberEnabled() {
		label += " Se nessuna colonna è un codice, rowNumbers true al posto di key, anche nei gruppi."
	}
	return e.csvAnswer(options, id, p, r, key("MIXED"), nil, "", label+after)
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
	msg := "Ci sono righe identiche. Se le confermi entra una riga per gruppo."
	if k.Identical > 0 {
		groups := fmt.Sprintf("%d gruppi", k.Groups)
		if k.Groups == 1 {
			groups = "un gruppo"
		}
		msg = fmt.Sprintf("Ci sono %d righe identiche in %s. Se le confermi entra una riga per gruppo.", k.Identical, groups)
	}
	if len(k.Copies) == 1 && k.Copies[0].Yes-k.Copies[0].No == k.Groups {
		msg = fmt.Sprintf("Per ora entrano %d righe su %d%s.", k.Copies[0].No, k.Rows, copyCondition(k.Groups))
	}
	if analysis.CSVReasonsLink(p.PracticeRef, r.ReasonsURL) && runes(msg+" "+r.ReasonsURL)+runes(copyLine) <= messageMax {
		msg += " " + r.ReasonsURL
	}
	args := Object{"analysisId": id, "view": "ROW_MODEL"}
	if e.Valid == nil || !e.Valid("source.analysis.read", args) {
		return ManualBlock(code, msg, "HUMAN_THS")
	}
	return Block(code, "", msg, manualOption{tool: "source.analysis.read", args: args, reason: code, message: "Dopo «fatto» rileggi lo stato della pratica."},
		manualOption{tool: "source.analysis.read", args: Object{"analysisId": id, "view": "TABLE_DRAFT"}, reason: code, message: "Solo se la persona vuole cambiare la chiave o i gruppi, rileggi la bozza e presenta il piano cambiato."})
}
