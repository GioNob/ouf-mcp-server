package nextstep

import (
	"maps"
	"strconv"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/displaytime"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func CSVQuestion(plan Object, q analysis.CSVQuestion) Object {
	if q.SelectionRef != "" || len(q.Options) == 0 && q.PageToken != "" {
		return protectedDestination(plan, q)
	}
	msg := "Quale elenco vuoi aggiornare? Puoi anche crearne uno distinto."
	if len(q.Options) == 1 {
		msg = "Non trovo elenchi da aggiornare. Vuoi creare un elenco distinto?"
	}
	if len(q.Options) == 2 {
		msg = "Vuoi aggiornare l’elenco già pubblicato o crearne uno distinto?"
	}
	if q.State == orchestration.CSVVersionInvalid {
		msg = "Non riesco a leggere tutte le destinazioni. Quale degli elenchi disponibili vuoi aggiornare?"
		if len(q.Options) == 1 {
			msg = "Non riesco a leggere le destinazioni. Vuoi creare un elenco distinto?"
		}
	}
	if q.State == "BASE_CHANGED" {
		msg = "L’elenco è cambiato o non è più disponibile. Scegli di nuovo quale aggiornare oppure crea un elenco distinto."
		if len(q.Options) == 1 {
			msg = "L’elenco non è più disponibile. Vuoi creare un elenco distinto?"
		}
	}
	if q.LegacyLists {
		msg = "Gli elenchi pubblicati prima dell’introduzione delle versioni non si possono aggiornare. " + msg
	}
	var choices []Object
	for _, o := range q.Options {
		args := maps.Clone(plan)
		delete(args, "destination")
		args["csvChoice"] = o.Token
		label := "Crea un elenco distinto"
		if o.Number > 0 {
			label = "Aggiorna elenco " + strconv.Itoa(o.Number) + ", aggiornato il " + display(o.Since, displaytime.CSVMinute)
		}
		if o.More {
			label = "Mostra altri elenchi"
		}
		choices = append(choices, Object{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.plan", "arguments": args, "reasonCode": q.State, "userMessage": label})
	}
	if q.PageToken != "" {
		args := maps.Clone(plan)
		delete(args, "destination")
		args["csvChoice"] = q.PageToken
		choices = append(choices, Object{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.plan", "arguments": args, "reasonCode": q.State, "userMessage": "Mostra gli elenchi nella pagina riservata"})
	}
	return draftDecision(q.State, msg, choices)
}

func protectedDestination(plan Object, q analysis.CSVQuestion) Object {
	args := maps.Clone(plan)
	delete(args, "destination")
	delete(args, "csvChoice")
	label := "Riprendi dopo la scelta"
	msg := "Scegli l’elenco da aggiornare o creane uno distinto nella pagina riservata. "
	if q.LegacyLists {
		msg = "Gli elenchi pubblicati prima delle versioni restano consultabili ma non si possono aggiornare. " + msg
	}
	if q.SelectionRef != "" {
		origin := orchestration.TableReviewOrigin()
		if origin == "" || !analysis.CanonicalUUID(q.SelectionRef) {
			return CSVVersionBlock("CSV_REF")
		}
		msg += origin + "/trusted-human/onboarding/?view=destinations&selectionRef=" + q.SelectionRef
		if runes(msg) > messageMax {
			return CSVVersionBlock("CSV_REF")
		}
	} else {
		msg = "L’elenco è cambiato o è stato ritirato. Riapri la pagina riservata per scegliere di nuovo."
		if q.State == "CSV_EXPIRED" {
			msg = "Il collegamento è scaduto. Riapri la pagina riservata per scegliere di nuovo."
		}
		label = "Riapri la pagina riservata"
		args["csvChoice"] = q.PageToken
	}
	return draftDecision(q.State, msg, []Object{{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.plan", "arguments": args, "reasonCode": q.State, "userMessage": label}})
}

// CSVRestart opens the same file again under a new command. The earlier answer
// is never carried over: the lists may have changed since then.
func (e Engine) CSVRestart(plan Object, r analysis.CSVVersionRefusal) Object {
	args := maps.Clone(plan)
	delete(args, "csvChoice")
	delete(args, "destination")
	args["commandKey"] = r.Restart
	if r.Code != analysis.CSVOpeningOver && r.Code != analysis.CSVOpeningResumed {
		// The person learns why it stopped, and decides whether to try again.
		msg := "Il servizio non ha risposto in tempo. Il file è salvo: puoi riprovare quando vuoi, senza caricarlo di nuovo."
		if r.Code != "BUDGET_EXHAUSTED" {
			msg = csvVersionReason(r.Code)
		}
		return draftDecision(r.Code, msg,
			[]Object{{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.plan", "arguments": args, "reasonCode": r.Code, "userMessage": "Riprova con lo stesso file"}})
	}
	next := e.ownerCall(r.Code, "source.analysis.plan", args, nil)
	if next["action"] != "BLOCKED" {
		next["userMessage"] = "È passato troppo tempo dalla domanda sull’elenco. Il file è salvo: lo riapro e ti richiedo la scelta."
		if r.Code == analysis.CSVOpeningResumed {
			next["userMessage"] = "Questo file aspetta già la scelta dell’elenco: riprendo da lì."
		}
	}
	return next
}

func comparisonMessage(phase string) string {
	if phase == "CSV_SERVICE_WAIT" {
		return "Un servizio è temporaneamente indisponibile. Il confronto riprenderà automaticamente."
	}
	return "Sto confrontando il file con l’elenco pubblicato."
}

func CSVVersionBlock(code string) Object {
	return ManualBlock(code, csvVersionReason(code), "OPERATOR")
}

func csvVersionReason(code string) string {
	msg := "Non posso procedere con questo elenco. Controlla il caricamento nella pagina protetta prima di riprovare."
	switch code {
	case orchestration.CSVVersionInvalid:
		msg = "Non riesco a verificare la destinazione scelta. L’apertura va verificata prima di riprovare."
	case analysis.CSVComparisonEnded:
		msg = "Il confronto con l’elenco pubblicato si è interrotto. Chiedi al responsabile del servizio di verificarne l’esito."
	case "CSV_KEY_CHANGE", "CSV_LOCAL_KEY_INVALID", "CSV_LOCAL_KEY_USAGE", "CSV_LOCAL_KEY_MATERIALIZED":
		msg = "È cambiato il modo di riconoscere gli oggetti. Verifica quali colonne li distinguono. Se la numerazione riparte in ogni gruppo, serve anche la parte che distingue i gruppi."
	case "CSV_ROLE":
		msg = "Non è chiaro quali oggetti collegati corrispondano a quelli precedenti. Chiarisci il ruolo di ciascuno nel modello."
	case "CSV_RENAME", "CSV_PROFILE", "CSV_RECORD_PROPERTY_REQUIRED":
		msg = "Verifica nel modello quali colonne corrispondono a quelle dell’elenco precedente e che cosa significano."
	case "CSV_WITHDRAWN", "CSV_CANCELLED":
		msg = "L’aggiornamento si è fermato. Controlla lo stato dell’elenco nella pagina protetta e scegli un elenco disponibile."
	case "CSV_BASE_CHANGED":
		msg = "L’elenco è cambiato dopo l’apertura della pratica. Riparti dal file e scegli di nuovo quale elenco aggiornare."
	case "CSV_AUTHORITY":
		msg = ownerPermissionMessage
	case "CSV_EXPIRED", "CSV_COMPARISON", "CSV_UNCERTAIN", "CSV_REPLACEMENT_CONFIRMATION":
		msg = "Il confronto va verificato di nuovo. Apri la pagina protetta e controlla le differenze prima di decidere."
	case "CSV_ALL_ROWS_QUARANTINED":
		msg = "Nessuna riga può entrare. Controlla i motivi nella pagina protetta e correggi il file."
	case "UDP_LOT_TOO_LARGE":
		msg = "Il file supera il limite consentito. Verifica la dimensione con chi gestisce il servizio prima di riprovare."
	}
	return msg
}

func CSVCurrent() Object {
	return apiDone("CSV_CURRENT", "L'elenco è già aggiornato.", "SUCCEEDED")
}

const csvAdviceUpdate = " Quando ricarichi il file corretto, scegli di aggiornare questo elenco."

func csvUpdateAdvice() string {
	if manifest.CSVVersionEnabled() {
		return csvAdviceUpdate
	}
	return csvReloadAdvice
}
