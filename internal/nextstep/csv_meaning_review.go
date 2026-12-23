package nextstep

import (
	"fmt"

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
		if field := r.UnrecognizedVocabulary(); field != "" {
			return fmt.Sprintf("L’elenco proposto non riconosce i valori della colonna %s. Preparo la scheda con le altre proposte.", field)
		}
		if r.State == "STALE" {
			return csvRefusal(r)
		}
	}
	return ""
}
