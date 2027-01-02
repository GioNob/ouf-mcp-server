package nextstep

import (
	"fmt"
	"slices"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const rowExclusion = " Nella pagina protetta, prima di approvare, puoi escludere le righe che non sono dati, per esempio un totale."

const meaningPreparation = "Sto preparando le proposte di significato per le colonne." + rowExclusion

const csvKeySearching = "Cerco un significato adatto per la chiave scelta. Poi proseguo da solo con il piano ricevuto: non serve ripresentarlo."

func (e Engine) meaningPlan(d analysis.TableDraft, args Object) Object {
	const code = "CSV_PLAN_REQUIRED"
	msg := "Preparo la scheda con le alternative per ogni colonna." + rowExclusion
	if d.CSVPlan != nil {
		if d.CSVState == "CHANGES_REQUESTED" && len(d.CSVReviewColumns) > 0 {
			args["rowAction"] = manifest.CSVContinueReview
			return e.emptyReview(d, args)
		}
		args["csvPlan"] = d.PlanOffer(*d.CSVPlan)
		if e.Valid != nil && e.Valid("source.analysis.decide", args) {
			return draftDecision(code, "Controllo se ci sono nuove proposte per le colonne indicate."+rowExclusion, []Object{alternative("source.analysis.decide", args, code, "Riprendi la proposta aggiornata.")})
		}
		delete(args, "csvPlan")
	}
	opt := csvPlanTemplate(args, code, "Chiarisci solo che cosa rappresenta una riga e come distinguerla dalle altre. "+csvKeyRule())
	if len(d.OtherWordsColumns) > 0 {
		return e.otherWords(d, opt)
	}
	if summary := csvKeySummary(d); summary != "" {
		msg = summary
	}
	if cause := refusedColumns(d.RefusedColumns); cause != "" {
		msg = fitMessage(messageMax, extra(cause), need("Preparo la scheda: lì decidi tu che cosa farne."+rowExclusion))
	}
	return draftDecision(code, msg, e.draftClassSearch(d, []Object{opt}, code))
}

func csvKeySummary(d analysis.TableDraft) string {
	if d.Start.CSV == nil || d.NextCursor != "" || len(d.Items) < d.Counts.Total {
		return ""
	}
	items := slices.Clone(d.Items)
	d.ProjectKeyCounts(items)
	if len(items) > 0 && items[0].KeyDecision != "" {
		var names []string
		for _, item := range items {
			if item.KeyDecision == "COMPLETE_UNIQUE" && item.Disposition.Kind != "EXCLUDE" {
				names = append(names, item.Name)
			}
		}
		msg := "Quale codice identifica il record alla fonte? Non inviare valori."
		if len(names) > 0 {
			msg = "Candidate complete e univoche: " + csvColumnNames(names, 4) + ". " + msg
		}
		return msg
	}
	var unique, other []string
	for _, item := range items {
		c := item.KeyCounts
		if c == nil || item.Disposition.Kind == "EXCLUDE" {
			continue
		}
		label := fmt.Sprintf("%s %d/%d", csvColumnNames([]string{item.Name}, 1), c.Distinct, c.Rows)
		if c.Missing > 0 {
			label += fmt.Sprintf(" (%d vuoti)", c.Missing)
		}
		if c.Distinct == c.Rows && c.Missing == 0 {
			unique = append(unique, label)
		} else {
			other = append(other, label)
		}
	}
	if len(unique)+len(other) == 0 {
		return ""
	}
	msg := "Valori distinti/righe. "
	if len(unique) > 0 {
		msg += "Ciascuna distingue le righe da sola: " + strings.Join(unique, ", ") + ". Aggiungere colonne sarebbe superfluo. "
	}
	if len(other) > 0 {
		msg += "Con vuoti o ripetizioni: " + strings.Join(other, ", ") + ". Le righe senza codice o con codice ripetuto restano fuori. "
	}
	msg += "Quale codice assegna la fonte?"
	if runes(msg) > messageMax {
		return ""
	}
	return msg
}

func meaningPageMessage(r analysis.CSVRevision) string {
	if r.MeaningReview == nil || r.MeaningReview.Settled {
		return ""
	}
	if r.RefreshedBy != "" && r.RefreshedBy == r.CommandKey && r.Meaning == nil {
		return "I nuovi significati sono disponibili. Puoi completare la scelta delle colonne nella pagina."
	}
	if r.Meaning != nil || r.MeaningReview.Confirmed > 0 {
		return ""
	}
	switch r.MeaningHint {
	case "CAPACITY":
		return "Non ho trovato un significato adatto per la capienza. Nella pagina delle colonne puoi cercarlo con altre parole o proporre un numero con unità."
	case "MISSING":
		return "Nella pagina delle colonne puoi cercare un significato con altre parole o proporne uno nuovo."
	case "INCOMPLETE":
		return "La ricerca dei significati è incompleta. Nella pagina delle colonne puoi cercare con altre parole."
	}
	return ""
}

func meaningMessage(r analysis.CSVRevision, station string, next Object) string {
	switch station {
	case "VERIFY":
		if r.Waiting() {
			return csvWaitMessage(r)
		}
		if r.State == "VERIFYING" || r.State == "PASS" {
			if r.MeaningRefreshing() {
				return "La scheda è cambiata e la sto riverificando. Le tue scelte ancora valide restano."
			}
			return "Sto verificando la proposta per la scheda."
		}
		return meaningPreparation
	case "THS":
		if next["action"] == "WAIT_FOR_HUMAN" {
			if s := r.MeaningReview; s != nil && s.Confirmed > 0 {
				if s.Confirmed == 1 {
					return fmt.Sprintf("Hai confermato una colonna su %d. La scelta è salvata.", s.Total)
				}
				return fmt.Sprintf("Hai confermato %d colonne su %d. Le tue scelte sono salvate.", s.Confirmed, s.Total)
			}
			return "La scheda è pronta. Conferma o escludi ogni colonna. Restano riservate: scegli «Rendi pubblica» prima dell’approvazione per quelle da vedere alla fine. Poi premi «Approva il caricamento»."
		}
		return "Sto preparando la scheda." + rowExclusion
	case "PROPOSE":
		if r.State == analysis.CSVRefused && r.RefreshedBy != "" && len(r.Reasons) == 1 && r.Reasons[0] == analysis.CSVTermUnverifiable {
			return "Non ho potuto verificare la proposta aggiornata nel catalogo. Riapro la bozza per rivedere i significati delle colonne."
		}
		if r.State == "CHANGES_REQUESTED" {
			return "Verifico se ci sono nuove proposte per le colonne indicate."
		}
		if fields := r.UnrecognizedVocabulary(); len(fields) > 0 {
			return unrecognizedMessage(fields)
		}
		if r.State == "STALE" {
			return csvRefusal(r)
		}
	}
	return ""
}

// Shorten the names before leaving any column out, and always tell how many
// are missing.
func unrecognizedMessage(fields []string) string {
	msg, _ := fitList(messageMax, len(fields), func(count int) []messagePart {
		name := fields[0]
		if runes(name) > 100 {
			name = "«" + name + "»"
		}
		text := "L’elenco proposto non riconosce i valori della colonna " + name
		if len(fields) > 1 {
			text = "Gli elenchi proposti non riconoscono i valori delle colonne «" + strings.Join(fields[:count], "», «") + "»"
		}
		if rest := len(fields) - count; rest > 0 {
			text += fmt.Sprintf(" e altre %d", rest)
		}
		return []messagePart{need(text + "."), need("Preparo la scheda con le altre proposte.")}
	})
	return msg
}

func (e Engine) emptyReview(d analysis.TableDraft, args Object) Object {
	const code = "CSV_REVIEW_COLUMNS"
	var names []string
	var ordinals []int
	for _, c := range d.CSVReviewColumns {
		names = append(names, c.Name)
		if !c.SearchExhausted {
			ordinals = append(ordinals, c.Ordinal)
		}
	}
	names = shortNames(names, 64)
	var options []Object
	ask := "Puoi indicare altre parole per la ricerca oppure scegliere nella scheda quali colonne lasciare fuori."
	if len(ordinals) > 0 {
		opt := e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, ordinals)
		opt["userMessage"] = "Attendi la risposta. Usa in intent solo le nuove parole indicate per ciascuna colonna, senza valori. Togli le voci senza risposta."
		options = append(options, opt)
	} else {
		ask = "I tentativi di ricerca sono esauriti. Puoi lasciare fuori queste colonne nella scheda."
	}
	options = append(options, csvPlanTemplate(args, code, "Solo se la persona vuole proseguire così, prepara la scheda. L’esclusione va confermata lì."))
	end := ". " + ask + " Come vuoi procedere? Puoi anche riprendere più tardi."
	for n := min(len(names), 12); n > 0; n-- {
		msg := "Nessuna nuova proposta per " + csvColumnNames(names, n) + end
		if runes(msg) <= messageMax {
			return draftDecision(code, msg, options)
		}
	}
	return draftDecision(code, fmt.Sprintf("Colonne senza nuove proposte: %d", len(names))+end, options)
}
