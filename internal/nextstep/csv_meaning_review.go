package nextstep

import (
	"fmt"
	"strings"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

const rowExclusion = " Nella pagina protetta, prima di approvare, puoi escludere le righe che non sono dati, per esempio un totale."

const meaningPreparation = "Sto preparando le proposte di significato per le colonne." + rowExclusion

const csvKeySearching = "Cerco un significato adatto per la chiave scelta. Poi proseguo da solo con il piano ricevuto: non serve ripresentarlo."

func (e Engine) meaningPlan(d analysis.TableDraft, args Object) Object {
	const code = "CSV_PLAN_REQUIRED"
	msg := "Preparo la scheda con le alternative per ogni colonna." + rowExclusion
	if d.CSVPlan != nil {
		args["csvPlan"] = d.PlanOffer(*d.CSVPlan)
		if e.Valid != nil && e.Valid("source.analysis.decide", args) {
			return draftDecision(code, "Rivedo le colonne indicate e preparo la nuova scheda."+rowExclusion, []Object{alternative("source.analysis.decide", args, code, "Riprendi la proposta aggiornata.")})
		}
		delete(args, "csvPlan")
	}
	opt := csvPlanTemplate(args, code, "Chiarisci solo che cosa rappresenta una riga e come distinguerla dalle altre. "+csvKeyRule())
	if len(d.OtherWordsColumns) > 0 {
		return e.otherWords(d, opt)
	}
	if cause := refusedColumns(d.RefusedColumns); cause != "" {
		msg = fitMessage(messageMax, extra(cause), need("Preparo la scheda: lì decidi tu che cosa farne."+rowExclusion))
	}
	return draftDecision(code, msg, e.draftClassSearch(d, []Object{opt}, code))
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
		if r.State == "CHANGES_REQUESTED" {
			return "Rivedo le colonne indicate e preparo la nuova scheda."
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
