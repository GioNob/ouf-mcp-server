package nextstep

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
)

const meaningPreparation = "Sto preparando le proposte di significato per le colonne."

func (e Engine) meaningPlan(d analysis.TableDraft, args Object) Object {
	const code = "CSV_PLAN_REQUIRED"
	msg := "Preparo la scheda con le alternative per ogni colonna."
	if d.CSVPlan != nil {
		args["csvPlan"] = d.PlanOffer(*d.CSVPlan)
		if e.Valid != nil && e.Valid("source.analysis.decide", args) {
			return draftDecision(code, "Rivedo le colonne indicate e preparo la nuova scheda.", []Object{alternative("source.analysis.decide", args, code, "Riprendi la proposta aggiornata.")})
		}
		delete(args, "csvPlan")
	}
	opt := csvPlanTemplate(args, code, "Chiarisci solo che cosa rappresenta una riga e come distinguerla dalle altre.")
	if len(d.OtherWordsColumns) > 0 {
		return e.otherWords(d, opt)
	}
	if cause := refusedColumns(d.RefusedColumns); cause != "" {
		msg = cause + " Preparo la scheda: lì decidi tu che cosa farne."
	}
	return draftDecision(code, msg, e.draftClassSearch(d, []Object{opt}, code))
}
func meaningMessage(r analysis.CSVRevision, station string, next Object) string {
	switch station {
	case "VERIFY":
		if r.Waiting() {
			return csvServiceWait
		}
		if r.State == "VERIFYING" || r.State == "PASS" {
			if r.MeaningRefreshing() {
				return "Il catalogo nazionale è cambiato: sto riverificando la scheda. Le tue scelte ancora valide restano."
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
		return "Sto preparando la scheda."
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

// The contract allows 400 characters. Shorten the names before leaving any
// column out, and always tell how many are missing.
func unrecognizedMessage(fields []string) string {
	const end = " Preparo la scheda con le altre proposte."
	if len(fields) == 1 {
		name := fields[0]
		if utf8.RuneCountInString(name) > 200 {
			name = csvColumnNames(fields, 1)
		}
		return fmt.Sprintf("L’elenco proposto non riconosce i valori della colonna %s.", name) + end
	}
	const start = "Gli elenchi proposti non riconoscono i valori delle colonne "
	msg := start + "«" + strings.Join(fields, "», «") + "»." + end
	for limit := len(fields); utf8.RuneCountInString(msg) > 400 && limit > 0; limit-- {
		msg = start + csvColumnNames(fields, limit) + "." + end
	}
	return msg
}
