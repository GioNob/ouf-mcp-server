package nextstep

import "strings"

// csvOwnerStop tells that the practice does not go on by itself, why, and only
// the ways out that this person can really take. The read comes first: if the
// owner resumes the practice, that read finds it moving again.
func (e Engine) csvOwnerStop(id, stop string) Object {
	reason := strings.TrimPrefix(stop, "CSV_")
	code, msg := "CSV_"+reason, csvStopMessage(stop)
	var options []manualOption
	add := func(tool string, args Object, label string) {
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, manualOption{tool: tool, args: args, reason: code, message: label})
		}
	}
	add("source.analysis.read", Object{"analysisId": id, "view": "ROW_MODEL"}, "Se qualcuno ha sbloccato la pratica, rileggila e prosegui da dove era.")
	switch reason {
	case "VOCABULARY", "WITHDRAWN", "DUPLICATE_WITHDRAWN", "SUPERSEDED_STOPPED", "CONSENT_EXPIRED", "REVOKED":
		// Uploading the same content again opens a new practice.
		add("source.file.upload", Object{}, "Ricarica lo stesso file per aprire una nuova pratica.")
	case "INVALID", "CONTENT_CHANGED":
		add("source.file.upload", Object{}, "Carica il file corretto per aprire una nuova pratica.")
	case "SUPERSEDED":
		add("source.file.preview", Object{"view": "ASSETS"}, "Cerca la pratica più recente tra i file caricati.")
	}
	if len(options) == 0 {
		return ManualBlock(code, msg, "HUMAN_THS")
	}
	return Block(code, "", msg, options...)
}

// csvHoldMessage repeats what the owner declares about its wait.
func csvHoldMessage(cause string) string {
	const wait = "La pratica attende un servizio e riprende da sola."
	switch cause {
	case "WITHDRAWAL":
		return "Il ritiro della pubblicazione è in corso. I dati non sono più visibili. Quando il ritiro è concluso puoi ricaricare il file."
	case "DATABASE":
		return wait + " La base dati non risponde."
	case "ACCESS":
		return wait + " Il permesso per questo passaggio non è attivo."
	case "PENDING":
		return wait + " Manca ancora una conferma."
	case "CONFIGURATION":
		return wait + " Il collegamento tra i servizi è in verifica."
	case "SERVICE":
		return wait
	}
	return "Ricontrollo la pratica al prossimo aggiornamento."
}

const (
	csvProofRecheck = "Ricontrollo le colonne con i permessi aggiornati. Le tue scelte sono conservate."
	csvProofAgain   = "Il controllo delle colonne risulta di nuovo superato, anche se non è cambiato nulla. Le tue scelte sono conservate. Riprovo da solo, a intervalli sempre più lunghi."
)
