package nextstep

import (
	"fmt"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func (e Engine) CSVTermAlternatives(d analysis.TableDraft) (next Object) {
	var required []int
	if d.ReviewScope != nil {
		switch d.Terms.Reason {
		case "NO_FIT_CANDIDATE", analysis.CSVSearchIncomplete:
			for _, item := range d.Items {
				required = append(required, item.Ordinal)
			}
		}
	}
	defer csvReviewExit(d.ReviewScope, &next, required...)
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	j := d.Terms
	defer func() {
		if detail := j.RelationMessage(); detail != "" && next != nil {
			msg, _ := next["userMessage"].(string)
			next["userMessage"] = withPremise(detail, msg)
		}
	}()
	const tool = "source.analysis.decide"
	code := j.Reason
	var options []Object
	add := func(arg Object, label string) {
		arg["analysisId"], arg["batchId"], arg["expectedRevision"] = d.AnalysisID, d.ReviewID, d.Revision
		arg["commandKey"] = e.CommandKey(tool, arg, nil, nil)
		if e.Valid != nil && e.Valid(tool, arg) {
			options = append(options, alternative(tool, arg, code, label))
		}
	}
	if key := j.RecoveryKey(); key != "" {
		if code == "MANDATE_REVOKED" || code == "MANDATE_EXPIRED" || code == orchestration.ErrUnauthorized.Error() {
			return ManualBlock(code, "Il mandato non autorizza la ricerca. Il lavoro è salvato. Verifica le autorizzazioni nella THS.", "HUMAN_THS")
		}
		msg := "I tentativi o il tempo disponibili sono esauriti. Puoi confermare la ripresa con le stesse scelte e un nuovo limite di tentativi entro il mandato attivo."
		if j.Frontier != nil && code != orchestration.AttemptBudgetCode {
			msg = "La ricerca si è fermata. Le scelte sono salvate. Verifica il motivo prima di confermare la ripresa."
		} else if code != orchestration.AttemptBudgetCode {
			msg = "Il lavoro si è fermato perché i dati o il catalogo sono cambiati. Le scelte sono conservate. Puoi confermare la ripresa: rileggo lo stato prima di ogni invio. Se si ferma ancora, serve una nuova analisi del file."
		}
		args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": key, "rowAction": "PROPOSE", "csvPlan": d.PlanOffer(j.Command.Reading)}
		if e.Valid == nil || !e.Valid(tool, args) {
			return ManualBlock(code, msg, "HUMAN_THS")
		}
		return draftDecision(code, msg, []Object{alternative(tool, args, code, "Riprendi solo su conferma esplicita della persona autorizzata.")})
	}
	if j.RowKey != nil {
		return e.CSVKeyDecision(analysis.CSVCommand{AnalysisID: d.AnalysisID, ExpectedRevision: d.Revision}, j.RowKey, false)
	}
	ordinal := j.Index
	affected := map[int]bool{}
	rejected := map[string]bool{}
	msg := "Manca una proprietà adatta."
	if code == analysis.CSVTermUnverifiable {
		msg = "La definizione scelta non ha un nome italiano verificabile. Cerco un’altra definizione adatta prima di preparare la scheda."
		if j.Index < 0 {
			options = e.draftClassSearch(d, options, code)
			if len(options) == 0 {
				return ManualBlock(code, msg, "AGENT")
			}
			return draftDecision(code, msg, options)
		}
	}
	if code == "CSV_TERMS_EXPIRED" {
		msg = "La scheda THS è scaduta senza una decisione. Puoi confermare di nuovo il piano o modificare la scelta."
		args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": e.CSVPlanKey(d), "rowAction": "PROPOSE", "csvPlan": d.PlanOffer(j.Command.Reading)}
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, "Ripresenta il piano se la persona lo conferma."))
		}
	}
	if code == "CSV_TERM_PROOF_REQUIRED" {
		// The end of a long identifier is the part that tells it apart.
		unproven := []rune(j.Unproven)
		if len(unproven) > 120 {
			unproven = append([]rune("…"), unproven[len(unproven)-119:]...)
		}
		msg = "Manca una prova per " + string(unproven) + ". Chiarisci la classe del gruppo o il percorso del nodo. Correggi solo csvPlan e usa source.analysis.decide con rowAction PROPOSE, la revisione corrente e la nuova proposalKey della bozza."
		if j.PlanOption != nil {
			args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": e.CSVPlanKey(d), "rowAction": "PROPOSE", "csvPlan": d.PlanOffer(*j.PlanOption)}
			if e.Valid != nil && e.Valid(tool, args) {
				options = append(options, alternative(tool, args, code, "Usa la classe della riga per il gruppo solo se la persona conferma che ha lo stesso significato."))
			}
		}
		if len(options) == 0 {
			options = append(options, alternative("source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, code, "Rileggi le colonne per correggere il piano CSV."))
		}
		return draftDecision(code, msg, e.draftClassSearch(d, options, code))
	}
	if code == "CSV_TERMS_REJECTED" {
		msg = "La scheda non è stata approvata per intero. Scegli un’altra definizione senza riproporre i termini rifiutati."
		for _, t := range j.Missing {
			if !t.Approved && t.Outcome != "" {
				rejected[t.SemanticID] = true
				if t.Role != "ROW_CLASS" {
					affected[t.Ordinal] = true
					for _, n := range t.Ordinals {
						affected[n] = true
					}
				}
			}
		}
	}
	if j.Unverifiable != "" {
		rejected[j.Unverifiable] = true
	}
	for _, t := range j.Refused {
		rejected[t.SemanticID] = true
	}
	if d.RowClass.ClassRef != "" && rejected[d.RowClass.ClassRef] {
		for _, c := range d.RowClass.Candidates {
			if !rejected[c.ClassRef] && d.Start.CSV.UsableClass(c) {
				add(Object{"rowClassChoice": Object{"action": "SELECT", "classRef": c.ClassRef}}, csvClassLabel(d.RowClass.Candidates, c))
				break
			}
		}
		return draftDecision(code, msg, e.draftClassSearch(d, options, code))
	}
	exhausted := j.SearchExhausted()
	if !exhausted && code == "NO_FIT_CANDIDATE" {
		return e.csvMissingProperties(d)
	}
	if !exhausted && code == analysis.CSVSearchIncomplete {
		msg := "La ricerca ha trovato troppe possibilità per verificare tutte le definizioni."
		name := ""
		for _, item := range d.Items {
			if item.Ordinal != ordinal {
				continue
			}
			if name = item.Name; item.RemainingAttempts > 0 {
				return draftDecision(code, msg+" Chiedi che cosa descrive la colonna nella pratica.", []Object{e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, []int{ordinal})})
			}
		}
		return e.csvWaysOut(d, code, msg, ordinal, name)
	}
	if choices := j.CatalogChoices(); len(choices) > 0 {
		return e.CSVCatalogChoicePage(d.AnalysisID, d.ReviewID, d.Revision, *j, choices, 0)
	}
	linked := code == analysis.CSVLinkedChoice
	if linked {
		msg = "L’oggetto collegato ha più proprietà adatte a questa colonna. Chiedi alla persona quale ne descrive il significato."
	}
	for _, item := range d.Items {
		if code == "CSV_TERMS_REJECTED" {
			if !affected[item.Ordinal] {
				continue
			}
			ordinal = item.Ordinal
		}
		if item.Ordinal != ordinal {
			continue
		}
		msg += fmt.Sprintf(" Colonna interessata %s.", csvColumnNames([]string{item.Name}, 1))
		if n := len(item.Disposition.Alternatives); linked && n > 3 {
			msg += fmt.Sprintf(" Le proprietà adatte sono %d: qui ci sono le prime tre.", n)
		}
		change := func(v Object, label string) { v["ordinal"] = ordinal; add(Object{"decisions": []Object{v}}, label) }
		for _, a := range item.Disposition.Alternatives {
			if j.Search != nil {
				if _, ok := j.SelectFIT(*j.Search, ordinal, a.AssessRef, e.clock()); !ok {
					continue
				}
			}
			if a.Group == nil && a.Verdict == "FIT" && (linked || e.clock().Before(a.ExpiresAt)) && !rejected[a.TermRef] && !slices.ContainsFunc(a.Terms, func(t analysis.CSVTerm) bool { return rejected[t.SemanticID] }) {
				label := "Valuta la definizione proposta per la colonna."
				if meaning := j.CatalogLabels[a.TermRef]; meaning != "" {
					label = "Usa la definizione «" + meaning + "» se corrisponde al significato della colonna."
				}
				change(Object{"action": "ADOPT", "assessRef": a.AssessRef}, label)
				if !linked || len(options) == 3 {
					break
				}
			}
		}
		if exhausted {
			options = append(options, e.csvColumnWays(d, code, ordinal, item.Name)...)
			if item.RemainingAttempts > 0 {
				options = append(options, e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, []int{ordinal}))
			}
			if len(options) < csvChoiceMax {
				options = append(options, csvReread(d.AnalysisID, code, csvRereadChoices))
			}
			return draftDecision(code, exhaustedSearchMessage(*j, item.Name), e.draftClassSearch(d, options, code))
		}
		if code == analysis.CSVTermUnverifiable && item.RemainingAttempts > 0 {
			options = append(options, e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, []int{ordinal}))
		} else if j.IsKey(item.Name) {
			if intent := j.Reformulation(item.Name, e.clock()); intent != "" {
				change(Object{"action": "REFORMULATE", "intent": intent}, "Cerca un’altra proprietà identificativa per la chiave.")
			}
		} else {
			change(Object{"action": "EXCLUDE", "reason": "La proprietà non è disponibile e la colonna non serve al modello."}, "Escludi questa colonna solo se non serve al modello. Il motivo sarà visibile nella THS.")
			if item.RemainingAttempts > 0 && len(options) < 4 {
				options = append(options, e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, []int{ordinal}))
			}
		}
	}
	if exhausted {
		return e.csvWaysOut(d, code, "", ordinal, "") // The draft has the column.
	}
	options = e.draftClassSearch(d, options, code)
	if len(options) == 0 {
		return ManualBlock(code, msg+" Verifica la chiave e correggi il piano CSV.", "AGENT")
	}
	return draftDecision(code, msg, options)
}

// exhaustedSearchMessage names the same choices that csvColumnWays offers.
func exhaustedSearchMessage(j analysis.CSVTerms, name string) string {
	ways := "escludere la colonna dalla pubblicazione oppure cambiarne il significato."
	if j.IsKey(name) {
		ways = "cambiarne il significato oppure indicare quale altra colonna identifica la riga."
	}
	return "Per la colonna " + csvColumnNames([]string{name}, 1) + " hai esaurito i quattro rinnovi su questo catalogo. Puoi scegliere fra i candidati già trovati, se disponibili, " + ways
}

func (e Engine) csvExcludeOption(id, review string, revision int64, code string, ordinal int) Object {
	args := Object{"analysisId": id, "batchId": review, "expectedRevision": revision,
		"decisions": []Object{{"ordinal": ordinal, "action": "EXCLUDE"}}}
	args["commandKey"] = e.CommandKey("source.analysis.decide", args, nil, nil)
	return csvPlanTemplate(args, code, "Solo su richiesta esplicita, escludi questa colonna dalla pubblicazione e indica il motivo in reason. Puoi riaprirla.")
}

func (e Engine) CSVCatalogChoicePage(id, review string, revision int64, j analysis.CSVTerms, choices []analysis.CSVCatalogChoice, offset int) (next Object) {
	defer csvReviewExit(j.ReviewScope, &next, j.Index)
	const tool, code = "source.analysis.decide", analysis.CSVLinkedChoice
	d := analysis.TableDraft{AnalysisID: id, ReviewID: review, Revision: revision, Terms: &j}
	var ways []Object
	pageSize := 3
	msg := "Chiedi quale significato descrive la colonna."
	if optionsDescribeSamePath(choices) {
		msg = "Queste colonne descrivono lo stesso oggetto oppure oggetti diversi?"
	}
	if name := j.CatalogChoiceColumn(); name != "" {
		msg += " Colonna " + csvColumnNames([]string{name}, 1) + "."
	}
	if e.CommandKey == nil || offset < 0 || offset >= len(choices) {
		return e.BatchPageNext(Object{"analysisId": id, "view": "TABLE_DRAFT"}, true)
	}
	if j.SearchExhausted() {
		msg = exhaustedSearchMessage(j, j.CatalogChoiceColumn())
		// Every page keeps room for the ways out and, if needed, for the next page.
		ways = e.csvColumnWays(d, code, j.Index, j.CatalogChoiceColumn())
		if pageSize = csvChoiceMax - len(ways); offset+pageSize < len(choices) {
			pageSize--
		}
	}
	var options []Object
	end := min(len(choices), offset+pageSize)
	for _, choice := range choices[offset:end] {
		label := choice.Meaning
		if choice.Role != "" {
			label = choice.Role + ". " + label
		}
		args := Object{"analysisId": id, "batchId": review, "expectedRevision": revision,
			"decisions": []Object{{"ordinal": j.Index, "action": "ADOPT", "assessRef": choice.AssessRef, "reason": choice.Selection}}}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, label))
		}
	}
	if end < len(choices) {
		args := Object{"analysisId": id, "view": "ROW_MODEL", "offset": end, "expectedRevision": revision}
		if e.Valid != nil && e.Valid("source.analysis.read", args) {
			options = append(options, alternative("source.analysis.read", args, code, "Leggi anche le altre interpretazioni verificate."))
		}
	}
	if options = append(options, ways...); j.SearchExhausted() {
		if len(options) < csvChoiceMax && j.Search != nil && j.Search.RemainingSearches(e.clock()) > 0 {
			options = append(options, e.csvSearchOption(id, review, revision, code, []int{j.Index}))
		}
	}
	if len(options) == 0 {
		return e.csvWaysOut(d, code, "I significati già trovati non si possono più scegliere.", j.Index, j.CatalogChoiceColumn())
	}
	return draftDecision(code, msg, options)
}

// csvWaysOut are the choices left for a column that cannot be searched again:
// leave it out, give it another meaning, or read the draft again. The search
// for a new meaning starts from the plan and has a budget of its own. A column
// of the key cannot be left out: another key takes its place in the plan.
func (e Engine) csvWaysOut(d analysis.TableDraft, code, cause string, ordinal int, name string) Object {
	if name == "" {
		// This page does not carry the column. The draft does.
		return e.BatchPageNext(Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, false)
	}
	msg := cause + " Per la colonna " + csvColumnNames([]string{name}, 1) + " non restano altre ricerche."
	if d.Terms.IsKey(name) {
		msg += " Distingue le righe del file: puoi dirmi che cosa descrive, oppure quale altra colonna identifica la riga."
	} else {
		msg += " Puoi lasciarla fuori dalla pubblicazione oppure dirmi che cosa descrive."
	}
	options := append(e.csvColumnWays(d, code, ordinal, name), csvReread(d.AnalysisID, code, csvRereadChoices))
	return draftDecision(code, msg, e.draftClassSearch(d, options, code))
}

const (
	csvChoiceMax     = 4 // The contract admits no more choices in a decision.
	csvRereadChoices = "Rileggi la bozza per rivedere le scelte di tutte le colonne."
)

// csvColumnWays are the choices that need no search: leave the column out or
// give it another meaning. A column of the key cannot be left out.
func (e Engine) csvColumnWays(d analysis.TableDraft, code string, ordinal int, name string) []Object {
	args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "rowAction": "PROPOSE", "commandKey": e.CSVPlanKey(d)}
	if d.Terms.IsKey(name) {
		return []Object{csvPlanTemplate(args, code, "Quando la persona ha risposto, riproponi il piano precedente cambiando solo il significato di questa colonna oppure la chiave.")}
	}
	return []Object{e.csvExcludeOption(d.AnalysisID, d.ReviewID, d.Revision, code, ordinal),
		csvPlanTemplate(args, code, "Se la persona dà un altro significato alla colonna, riproponi il piano precedente cambiando solo quella colonna. Cerco nel catalogo come collegarla alla riga.")}
}

// csvReread offers the draft among the choices of a decision. A step of its
// own, such as BatchPageNext, does not fit in the list of the alternatives.
func csvReread(id, code, message string) Object {
	option := alternative("source.analysis.read", Object{"analysisId": id, "view": "TABLE_DRAFT"}, code, message)
	return option
}

func optionsDescribeSamePath(choices []analysis.CSVCatalogChoice) bool {
	return !slices.ContainsFunc(choices, func(choice analysis.CSVCatalogChoice) bool {
		return choice.Role == "" || choice.AssessRef != choices[0].AssessRef
	})
}

const csvLinkedQuestion = "Se resta un dubbio, chiedi quale oggetto descrive la colonna. Cerco nel catalogo come collegarlo alla riga."

// csvMissingProperties takes one decision for all the columns without a
// property, at most eight at a time. The message names exactly the columns
// that the confirmation leaves out, so long names shorten the page.
func (e Engine) csvMissingProperties(d analysis.TableDraft) Object {
	const tool, code = "source.analysis.decide", "NO_FIT_CANDIDATE"
	for _, item := range d.Items {
		if len(d.Items) > 1 {
			break
		}
		if item.RemainingAttempts <= 0 {
			continue
		}
		class := d.LinkedSearchClass(item.Name)
		if class == "" {
			continue
		}
		title := d.Terms.ClassTitle(class)
		if title != "" {
			title = " " + title
		}
		msg := fmt.Sprintf("Per %s scegli un’altra proprietà dell’oggetto collegato%s oppure lascia la colonna nel file.", csvColumnNames([]string{item.Name}, 1), title)
		options := []Object{e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, []int{item.Ordinal})}
		if !d.Terms.IsKey(item.Name) {
			options = append(options, e.csvExcludeOption(d.AnalysisID, d.ReviewID, d.Revision, code, item.Ordinal))
		}
		return draftDecision(code, msg, options)
	}
	var open []analysis.TableItem
	var search []int
	key := ""
	for _, item := range d.Items {
		if item.RemainingAttempts > 0 && len(search) < analysis.BatchMaxItems {
			search = append(search, item.Ordinal)
		}
		if d.Terms.IsKey(item.Name) {
			key = item.Name
		} else {
			open = append(open, item)
		}
	}
	var options []Object
	var msg string
	if key != "" {
		cmd := d.Terms.Command
		cmd.AnalysisID, cmd.ExpectedRevision = d.AnalysisID, d.Revision
		options, msg = e.csvLocalOption(cmd, d.Terms.PlanOption, code, false)
		if len(options) == 0 {
			msg = "La colonna " + csvColumnNames([]string{key}, 1) + " distingue le righe ma non ha una proprietà adatta. "
		} else if len(open) > 0 {
			msg += " "
		}
	}
	more := ""
	switch {
	case len(open) > 0 && len(search) > 0:
		more = " Oppure cerco altre parole o le aggancio a un oggetto collegato."
	case len(open) > 0:
		more = " Oppure le aggancio a un oggetto collegato."
	case len(search) > 0:
		more = " Posso anche cercare con altre parole."
	}
	if len(open) > 0 {
		key := need(msg)
		render := func(count int) []messagePart {
			names := make([]string, 0, count)
			for _, item := range open[:count] {
				name := "«" + strings.Join(strings.Fields(item.Name), " ") + "»"
				if count == 1 && runes(name) > 24 {
					// The position identifies a name that may be shortened.
					name += fmt.Sprintf(" (colonna %d)", item.Ordinal+1)
				}
				names = append(names, name)
			}
			left := ""
			if rest := len(open) - count; rest > 0 {
				left = fmt.Sprintf("Poi ne restano da decidere %d.", rest)
			}
			return []messagePart{key, need(fmt.Sprintf("Colonne senza una proprietà adatta: %d. Posso lasciare fuori %s: i dati restano nel file e la THS mostra il motivo.", len(open), strings.Join(names, ", "))), extra(left), extra(more)}
		}
		// The person confirms these columns: more than one only with whole names.
		told := min(len(open), analysis.BatchMaxItems)
		for told > 1 && runes(joinParts(render(told))) > messageMax {
			told--
		}
		msg = fitMessage(messageMax, render(told)...)
		var exclude []Object
		for _, item := range open[:told] {
			exclude = append(exclude, Object{"ordinal": item.Ordinal, "action": "EXCLUDE", "reason": analysis.CSVUnmatchedReason})
		}
		args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "decisions": exclude}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, "Lascia fuori solo le colonne indicate, se la persona conferma."))
		}
	}
	if len(open) == 0 {
		msg += more
	}
	if len(search) > 0 {
		options = append(options, e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, search))
	}
	if len(open) > 0 {
		args := Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "rowAction": "PROPOSE", "commandKey": e.CSVPlanKey(d)}
		options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": csvLinkedQuestion})
	}
	options = e.draftClassSearch(d, options, code)
	if len(options) == 0 {
		// Only columns of the key are left, without searches.
		return e.csvWaysOut(d, code, "Non ho trovato una proprietà adatta.", d.Terms.Index, key)
	}
	return draftDecision(code, msg, options)
}

// csvColumnNames quotes a bounded list of header names, never their values.
func csvColumnNames(names []string, limit int) string {
	out := make([]string, 0, limit)
	for _, name := range names[:min(limit, len(names))] {
		r := []rune(strings.Join(strings.Fields(name), " "))
		if len(r) > 24 {
			r = append(r[:23], '…')
		}
		out = append(out, "«"+string(r)+"»")
	}
	list := strings.Join(out, ", ")
	if len(names) > limit {
		list += fmt.Sprintf(" e altre %d", len(names)-limit)
	}
	return list
}
