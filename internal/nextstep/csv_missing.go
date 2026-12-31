package nextstep

import (
	"slices"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// A search of published rows that found none, or a generation that changed.
const (
	CSVGenerationNotVisible = "CSV_GENERATION_NOT_VISIBLE"
	CSVGenerationChanged    = "CSV_GENERATION_CHANGED"
)

// csvMissingWindow ends the wait of a read. Nothing is in progress behind it:
// the rows are saved, and the same read can start again at any time.
const csvMissingWindow = time.Hour

// A change of generation ends within the first attempts. After them the text
// tells only what is known: the rows cannot be read now.
const csvChangingAttempts = 3

func CSVMissingCode(obs Object) bool {
	code := FailureCode(obs)
	return code == CSVGenerationNotVisible || code == CSVGenerationChanged
}

// CSVMissingNext turns what the practice says into the step of a search that
// found no rows. Only a passing cause waits, within its window.
func (e Engine) CSVMissingNext(input Object, m analysis.CSVMissing, next Object) Object {
	practice, _ := input["practiceRef"].(string)
	switch m.Step {
	case analysis.CSVMissingReserved:
		return csvReserved(practice, m.Summary)
	case analysis.CSVMissingStopped:
		// The observation has already matched the declared practice with its analysis.
		var pin analysis.CSVPin
		if c := m.Revision.Continuation; c != nil {
			pin.SourceID, pin.PracticeRef, pin.ProfileHash = c.SourceID, c.PracticeRef, c.ProfileHash
		}
		_, stop := e.CSVNext(m.AnalysisID, pin, m.Revision, time.Time{})
		return stop
	case analysis.CSVMissingHeld:
		// No row can arrive meanwhile, and only the practice knows the reason.
		if read := e.BatchPageNext(Object{"analysisId": m.AnalysisID, "view": "ROW_MODEL"}, false); read["action"] != "BLOCKED" {
			read["userMessage"] = "Il caricamento è sospeso e il lavoro è conservato. Rileggo la pratica per dirti il motivo e chi può sbloccarla."
			return read
		}
	case analysis.CSVMissingUnknown:
		args := Object{"analysisId": m.AnalysisID, "view": "ROW_MODEL"}
		if m.AnalysisID == "" || e.Valid == nil || !e.Valid("source.analysis.read", args) {
			return ManualBlock(CSVGenerationNotVisible, "Questi riferimenti non corrispondono a una tua pratica. L’operatore può verificare a quale pratica corrispondono.", "OPERATOR")
		}
		return Block(CSVGenerationNotVisible, "", "Questi riferimenti non corrispondono ai dati attuali. Rileggi la pratica del file per avere quelli giusti.", manualOption{tool: "source.analysis.read", args: args, reason: CSVGenerationNotVisible, message: "Rileggi la pratica del file."})
	}
	if next["action"] != "POLL" {
		return next
	}
	const saved, ask = "Il caricamento è salvato e non serve ricaricare il file.", "Puoi chiedermi di riprovare quando vuoi."
	parts := []piece{says(rankDo, "I dati stanno cambiando. Attendo e riprovo da solo.")}
	switch loading := m.Step == analysis.CSVMissingLoading; {
	case retryExhausted(e.RetryAttempt, csvMissingWindow):
		if loading {
			if read := e.BatchPageNext(Object{"analysisId": m.AnalysisID, "view": "ROW_MODEL"}, false); read["action"] != "BLOCKED" {
				read["userMessage"] = "Il caricamento è ancora in corso. Continuo a seguirlo dalla pratica del file."
				return read
			}
		}
		parts = []piece{says(rankDo, "Non riesco ancora a leggere questi dati. Riprovo da solo."), says(rankMore, saved)}
	case !loading && e.RetryAttempt >= csvChangingAttempts:
		parts = []piece{says(rankDo, "Adesso non riesco a leggere questi dati. Riprovo da solo."), says(rankMore, saved), says(rankDo, ask)}
	}
	if len(m.Summary.RestrictedNames) > 0 {
		parts = append([]piece{restrictedColumns(m.Summary.CSVVisibility)}, parts...)
	}
	parts = append(parts, columnSummary(m.Summary.CSVVisibility))
	if publishedDataLink(practice, m.Summary.VisibilityURL) {
		parts = append(parts, csvClosurePiece(m.Summary.ClosedByOther), csvVisibilityPage(m.Summary.CSVVisibility))
	}
	next["userMessage"], _ = compose(messageMax, parts...)
	return next
}

// csvReserved ends a search on a finished load without public columns. No wait
// changes it: only the page of the published data, or a permission, does.
func csvReserved(practice string, s analysis.CSVSummary) Object {
	end := []piece{says(rankPublic, "Chi amministra i permessi può autorizzarti nella THS.")}
	if publishedDataLink(practice, s.VisibilityURL) {
		end = []piece{csvClosurePiece(s.ClosedByOther), csvVisibilityPage(s.CSVVisibility)}
	}
	if origin := orchestration.TableReviewOrigin(); s.ReferenceReview && origin != "" && analysis.ReferenceUUID(practice) {
		// The doubts on the links wait for a person even when no column is public.
		link := origin + referenceReviewPath + practice
		end = append(end, says(rankPage, "Verifica i collegamenti fra elenchi nella pagina riservata "+link, "Verifica i collegamenti qui "+link))
	}
	next := PermissionDenied("la lettura dei dati riservati", "CSV_DATA_RESERVED")
	next["userMessage"], _ = compose(messageMax, slices.Concat(
		[]piece{restrictedColumns(s.CSVVisibility), says(rankMore, "Il caricamento è terminato.")}, csvOutcomePieces(s.Outcome),
		[]piece{says(rankDo, "Nessuna colonna è pubblica, quindi con i tuoi permessi attuali non posso leggere né i dati né il conteggio.", "Nessuna colonna è pubblica: non posso leggere i dati."),
			says(rankLeast, "Attendere non serve.")}, end)...)
	next["alternatives"].([]Object)[0]["userMessage"] = "Se amministri i permessi, verifica quale permesso consente di leggere i dati riservati."
	next["alternatives"].([]Object)[1]["userMessage"] = "Se amministri i permessi, leggi ruoli e assegnazioni per preparare la modifica con authorization.permissions.propose. La conferma resta nella THS."
	return next
}
