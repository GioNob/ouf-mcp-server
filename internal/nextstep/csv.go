package nextstep

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

const CSVReviewWait = "CSV_REVIEW_WAIT"
const CSVProgress = AnalysisRunning

var csvMessages = map[string]string{
	analysis.CSVPrepared:         "Ho salvato la proposta. Completo la verifica delle pubblicazioni prima dell’invio.",
	analysis.CSVUncertain:        "Controllo che la proposta sia stata ricevuta.",
	analysis.CSVRefused:          "Rileggo la bozza per correggere la proposta.",
	analysis.CSVExecutionBlocked: "Il caricamento è bloccato. Chiedi al responsabile della fonte di verificare la pratica nella THS.",
	"VERIFYING":                  "È in corso la verifica del significato delle righe e delle colonne.",
	"PASS":                       "La verifica è riuscita. Preparo la scheda." + rowExclusion,
	"IN_REVIEW":                  "La scheda nella THS è pronta per la tua decisione.",
	"CHANGES_REQUESTED":          "Hai chiesto una modifica. Verifico le scelte indicate nella scheda.",
	"BLOCKED":                    "La verifica non ha approvato la proposta e non ha indicato il motivo. Rileggo la bozza.",
	"STALE":                      "Rileggo la tabella per completare la verifica con le informazioni aggiornate.",
	"APPROVED":                   "La tabella è stata approvata nella THS. Attendo la preparazione della pubblicazione.",
	"CANDIDATE_FROZEN":           "La configurazione approvata è pronta. Attendo i controlli preliminari.",
	"RESERVED":                   "Sto verificando che la configurazione possa essere utilizzata per caricare i dati.",
	"COMPATIBLE":                 "I controlli di compatibilità sono riusciti. Attendo la pubblicazione.",
	"PUBLISHED":                  "La configurazione è pubblicata. Attendo la conferma dell’installazione.",
	"INSTALLED":                  "L’installazione è confermata. Attendo le autorizzazioni per il caricamento.",
	"AUTHORIZED":                 "Il caricamento è autorizzato e procede da solo. Da qui non vedo ancora quante righe sono state lavorate.",
	"RUNNING":                    "Il caricamento delle righe è in corso.",
	"OUTCOME_READY":              "L’elaborazione è terminata. Attendo la consegna degli esiti.",
	"DELIVERED":                  "L’elaborazione è terminata. Attendo che i nuovi dati siano consultabili.",
	"VISIBLE":                    "Verifico quanti elementi puoi leggere dopo il caricamento.",
	"HELD":                       "Il caricamento è sospeso e il lavoro è conservato. L’operatore può verificare la pratica prima della ripresa.",
	"REJECTED":                   "La proposta è stata rifiutata. Questa revisione si ferma qui.",
	"REVOKED":                    "L’autorizzazione è stata revocata. Il lavoro è fermo.",
	"CANCELLED":                  "La pratica è stata annullata.",
}

// Nobody has to act on a fault between services: the wait names it and the
// saved work goes on by itself.
const csvServiceWait = "Sono in attesa di un servizio. Il lavoro è salvato e la pratica riparte da sola appena il servizio risponde."

// Check the final arguments, including templates and compact responses, with
// the same rule as the locked store. Never trim a signed batch of decisions:
// its key and the description of the affected columns refer to the whole batch.
func csvReviewExit(scope *analysis.CSVReviewScope, next *Object, required ...int) {
	if scope == nil || *next == nil {
		return
	}
	step := *next
	code, _ := step["reasonCode"].(string)
	note := func(n int) Object {
		target := "la classe della riga"
		if n >= 0 {
			target = fmt.Sprintf("la colonna %d", n+1)
			if name := scope.Column(n); name != "" {
				target += " " + csvColumnNames([]string{name}, 1)
			}
		}
		return ManualBlock(code, "La richiesta di modifica non comprende "+target+". Mantieni la scelta del piano precedente oppure chiedi nella THS una nota di modifica specifica per questa scelta.", "HUMAN_THS")
	}
	for _, n := range required {
		if !scope.AllowsTableChanges(nil, []analysis.TableChange{{Ordinal: &n}}) {
			*next = note(n)
			return
		}
	}
	options, _ := step["alternatives"].([]Object)
	var kept []Object
	column := -1
	actionable, class := false, false
	for _, opt := range options {
		if opt["tool"] == "source.analysis.decide" {
			args, _ := opt["arguments"].(Object)
			var cmd struct {
				Choice  *analysis.TableClassChoice `json:"rowClassChoice"`
				Changes []analysis.TableChange     `json:"decisions"`
			}
			raw, err := json.Marshal(Object{"rowClassChoice": args["rowClassChoice"], "decisions": args["decisions"]})
			if err != nil || json.Unmarshal(raw, &cmd) != nil {
				*next = BatchBlock(BatchUnavailable)
				return
			}
			if !scope.AllowsTableChanges(cmd.Choice, cmd.Changes) {
				for _, change := range cmd.Changes {
					if change.Ordinal != nil && !scope.AllowsTableChanges(nil, []analysis.TableChange{change}) {
						column = *change.Ordinal
						break
					}
				}
				continue
			}
			actionable = actionable || len(cmd.Changes) > 0 || args["csvPlan"] != nil
			class = class || cmd.Choice != nil
		}
		kept = append(kept, opt)
	}
	if len(kept) == len(options) {
		return
	}
	if !actionable && (!class || column >= 0) {
		*next = note(column)
		return
	}
	step["alternatives"] = kept
	step["userMessage"] = "La THS consente solo le modifiche indicate nelle note. Scegli tra le alternative disponibili."
}

func CSVCorrection(code string) string {
	switch code {
	case "CSV_RECORD_PROPERTY_REQUIRED":
		return "Scegli almeno una proprietà pubblicata che descriva ciò che rappresenta la riga."
	case "CSV_KEY_NOT_UNIQUE":
		return "La chiave scelta non distingue le righe del file. Scegli un’altra chiave."
	case "CSV_KEY_EXCLUDED":
		return "La colonna esclusa può distinguere le righe solo come chiave locale riservata."
	case "CSV_PROPERTY_REPEATED":
		return "Ogni proprietà può comparire una volta sola per oggetto."
	case "CSV_PROPERTY_TYPE_CONFLICT":
		return "La stessa proprietà richiede lo stesso tipo di dato sui due oggetti."
	case "CSV_PROPERTY_RULE_CONFLICT":
		return "La stessa proprietà richiede la stessa regola di materializzazione sui due oggetti."
	case "CSV_PROPERTY_ACCESS_CONFLICT":
		return "Le etichette di accesso per la stessa proprietà sono diverse. Mantieni entrambe le colonne riservate."
	case "CSV_LOCAL_KEY_USAGE":
		return "Usa il codice locale solo nella chiave del gruppo. Controlla le colonne e i collegamenti del piano."
	case analysis.ErrRowNumberMixed.Error():
		return "Il piano ha gruppi con una chiave e gruppi senza. Con rowNumbers nessun gruppo ha una chiave: toglila a tutti, oppure togli rowNumbers e indica la chiave di ogni gruppo."
	case analysis.ErrRowNumberUsage.Error():
		return "Se le righe le numera ouf, nessuna colonna può fare da chiave locale e nessun oggetto collegato può indicare un’altra riga con recordGroup. Togli questi usi, oppure togli rowNumbers e indica la chiave."
	case "CSV_VOCABULARY_UNVERIFIED":
		if manifest.CodelistV2Enabled() {
			return "Verifica il significato della colonna e la data di riferimento. Puoi anche cercare una proprietà di testo o lasciare fuori la colonna."
		}
		if manifest.CodelistEnabled() {
			return "Copia la proposta in csvPlan.fields[nome].codelist e scegli un elenco offerto per la proprietà, oppure escludi la colonna. Non inserire valori, mappe, conteggi o esempi."
		}
		return "Il vocabolario non è ancora verificato. Mantieni il valore originale della colonna, senza trasformarlo."
	case "CSV_LOCAL_KEY_INVALID":
		return "Correggi la scelta della chiave locale. Usa solo colonne di testo già esaminate e lascia il codice riservato."
	default:
		message, _ := OnboardingReason(code)
		if message == "" {
			message = "Non conosco il motivo del rifiuto. Chiedi all’operatore di verificare la pratica."
		}
		return message + " Non riparto da solo."
	}
}

func csvStopMessage(code string) string {
	switch strings.TrimPrefix(code, "CSV_") {
	case "DUPLICATE":
		return "Questo file è già pubblicato. Per cambiare che cosa è pubblico o ritirare il file, apri «I tuoi dati pubblicati»."
	case "DUPLICATE_WITHDRAWN":
		return "La pubblicazione precedente è stata ritirata. Puoi ricaricare il file per aprire una nuova pratica."
	case "WITHDRAWN":
		return "La pubblicazione di questo file è stata ritirata e i dati non sono più visibili. Puoi ricaricare il file per aprire una nuova pratica."
	case "VOCABULARY":
		return "Il vocabolario è cambiato dopo l’approvazione. Ricarica il file per approvare il piano aggiornato."
	case "SUPERSEDED":
		return "Una pratica più recente ha sostituito questa. Segui la pratica più recente."
	case "SUPERSEDED_STOPPED":
		return "Anche la pratica che ha sostituito questa si è fermata. Ricarica il file per aprire una nuova pratica."
	case "REVOKED":
		return "L’autorizzazione è stata revocata o la fonte è stata disattivata. Chiedi una nuova approvazione."
	case "CONSENT_EXPIRED":
		return "Il consenso è scaduto. Chiedi di rinnovarlo prima di riprovare."
	case "CONTENT_CHANGED":
		return "Il file è diverso da quello approvato. Verifica il contenuto e chiedi una nuova approvazione."
	case "VETO_CONFIRMED", "CSV_INCOMPATIBLE", "INCOMPATIBLE":
		return "Il destinatario ha rifiutato il caricamento. Chiedi al responsabile della fonte di verificare la compatibilità del file."
	case "INVALID":
		return "Il contenuto non è valido. Chiedi al responsabile della fonte di verificare il file."
	case "CONFLICT":
		return "Un conflitto impedisce il caricamento. Chiedi al responsabile della fonte di verificare la pratica nella THS."
	case "OUTCOME_SCHEMA", "OUTCOME_HASH", "OUTCOME_COVERAGE", "OUTCOME_PENDING_SUMMARY", "OUTCOME_ROWS", "OUTCOME_INVALID":
		return "Gli esiti del caricamento non sono coerenti con le righe attese e la pratica si è fermata. Chiedi all’amministratore di verificare la ricevuta di Ingestion."
	}
	return csvMessages[analysis.CSVExecutionBlocked]
}

// csvRefusal names what the verification refused. The choices are kept.
func csvRefusal(r analysis.CSVRevision) string {
	if r.State == "BLOCKED" && len(r.Reasons) > 0 {
		if r.Reasons[0] == orchestration.CodelistInvalid {
			return "La verifica di un vocabolario è illeggibile. Rivedo la proposta interessata."
		}
		if message, known := OnboardingReason(r.Reasons[0]); known {
			return message + " Rileggo la bozza."
		}
		return "La verifica ha fermato la proposta perché " + csvRefusalTopic(r.Reasons[0]) + ". Rileggo la bozza."
	}
	if r.State == analysis.CSVRefused && len(r.Reasons) == 1 && r.Reasons[0] == "IDENTICAL_ROWS" {
		return "La proposta non è stata accettata. Rileggo la bozza per correggere come distinguere le righe identiche."
	}
	if r.StaleProof() {
		return csvProofRecheck
	}
	if r.State != analysis.CSVRefused && r.State != "STALE" || len(r.Reasons) != 1 || !analysis.CSVCorrectable(r.Reasons[0]) {
		if r.State == analysis.CSVRefused {
			return csvMessages[r.State]
		}
		return ""
	}
	if r.Continuation != nil {
		return "La verifica ha fermato la proposta perché " + csvRefusalTopic(r.Reasons[0]) + ". Rileggo la bozza. Le tue scelte sono conservate."
	}
	if message, known := OnboardingReason(r.Reasons[0]); known {
		// The draft can be read automatically. The refusal alone does not
		// prove which numeric or size limit was reached.
		return message + " Rileggo la bozza (" + r.Reasons[0] + "). Le tue scelte sono conservate."
	}
	return "La verifica ha respinto la proposta: " + strings.ToLower(csvRefusalTopic(r.Reasons[0])) + " (" + r.Reasons[0] + "). Le tue scelte sono conservate: rileggo la bozza e la correggo."
}

func csvRefusalTopic(code string) string {
	switch code {
	case "NODE_KEY", "NODE_SCOPE", "NODE_PORTION", "NODE_CYCLE", "UNKNOWN_PARENT", "ROOT_SHADOW":
		return "vanno rivisti gli oggetti collegati alla riga"
	case "ROW_SIZE":
		return "è troppo grande per essere verificata"
	case "CODELIST_REVERIFY_REQUIRED":
		return "i valori collegati ai vocabolari vanno verificati di nuovo"
	}
	for _, key := range []string{"GROUP", "KEY", "RECORD", "DUPLICATE_DEFAULT"} {
		if strings.Contains(code, key) {
			return "va rivisto come si raggruppano e si distinguono le righe"
		}
	}
	return "va rivisto il significato o la trasformazione di alcune colonne"
}

// The person has nothing to do on this file and polling would never end. The
// same call goes on by itself once the earlier publication is withdrawn.
func (e Engine) csvDuplicate(tool string, args Object) Object {
	code := analysis.ErrCSVDuplicate.Error()
	msg := csvStopMessage(code)
	if e.Valid == nil || !e.Valid(tool, args) {
		return ManualBlock(code, msg, "HUMAN_THS")
	}
	label := "Solo se la pubblicazione precedente è stata ritirata, ricontrolla e prosegui con questo file."
	if tool == "source.onboarding.read" {
		label = "Dopo il ritiro, ricontrolla lo stato della pubblicazione."
	}
	return Block(code, "", msg, manualOption{tool: tool, args: args, reason: code, message: label})
}

// CSVOpeningDuplicate offers the original command, which has saved nothing.
func (e Engine) CSVOpeningDuplicate(args Object) Object {
	return e.csvDuplicate("source.analysis.plan", args)
}

// Only the checkpoint bound to this batch supplies the final selectors.
func (e Engine) CSVNext(id string, p analysis.CSVPin, r analysis.CSVRevision, end time.Time) (station string, next Object) {
	// A continuation predating a denial cannot authorize another poll.
	if (r.State == "HELD" || r.TargetHeld) && len(r.Reasons) > 0 && orchestration.OwnerDenial(r.Reasons[0]) {
		return "BLOCKED", BatchBlock(r.Reasons[0])
	}
	if r.TargetStop != "" && (r.TargetHeld || r.State == "IN_REVIEW" && !r.Due.After(e.clock()) && !r.ChallengeRenewable) {
		msg := "Non ho potuto verificare i significati. Controlla la pratica e i permessi nella pagina delle colonne."
		switch r.TargetStop {
		case "INCOMPATIBLE":
			msg = "Il significato scelto non è compatibile. Scegli un altro significato nella pagina delle colonne."
		case "CATALOG_CHANGED":
			msg = "Il catalogo è cambiato. Ricontrolla le scelte nella pagina delle colonne."
		}
		if r.TargetHeld || r.ReviewURL == "" || !e.clock().Before(r.ReviewEnd) {
			return "BLOCKED", ManualBlock(r.TargetStop, msg, "HUMAN_THS")
		}
		defer func() {
			if station == "THS" && next["action"] == "WAIT_FOR_HUMAN" {
				setWaitMessage(next, need(msg))
			}
		}()
	}
	if r.State == "CHANGES_REQUESTED" && r.MeaningTargets != nil {
		obs := Object{"deadline": end.UTC().Format(time.RFC3339Nano)}
		if r.Due.After(e.clock()) {
			obs["notBefore"] = r.Due.UTC().Format(time.RFC3339Nano)
		}
		step := e.ownerPoll(CSVProgress, "source.analysis.read", Object{"analysisId": id, "view": "ROW_MODEL"}, obs, []string{"IN_REVIEW", "CANCELLED", "REVOKED"})
		if step["action"] != "BLOCKED" {
			setWaitMessage(step, need("Sto verificando i significati richiesti. Le scelte ancora valide restano disponibili."))
		}
		return "VERIFY", step
	}
	defer func() {
		if station == "THS" && next["action"] == "WAIT_FOR_HUMAN" && r.State == "IN_REVIEW" && r.ReviewURL != "" && e.clock().Before(r.ReviewEnd) && r.MeaningOffers != nil && !r.ChallengeRenewable {
			if msg := meaningPageMessage(r); msg != "" {
				setWaitMessage(next, need(msg))
			}
		}
	}()
	if c := r.Continuation; c != nil {
		if !c.For(p.SourceID, p.PracticeRef, p.ProfileHash) {
			return "BLOCKED", BatchBlock(BatchUnavailable)
		}
		if c.Terminal {
			if c.Next.Action == "DONE" {
				if c.Next.Reason == "CSV_REJECTED" {
					return "DONE", e.CSVDeclared(nil, nil, c)
				}
				msg := "La pratica è conclusa."
				if c.State == "VISIBLE" {
					msg = csvLoadMessage(r.LoadOutcome)
				}
				return "DONE", e.CSVPublished(Object{"state": c.State, "workflowState": c.WorkflowState, "sourceId": p.SourceID, "canonicalType": r.CanonicalType, "publicationRef": r.PublicationRef, "onboardingVersionId": p.PracticeRef}, apiDone(c.Next.Reason, msg, c.Next.Outcome))
			}
			return "BLOCKED", e.CSVDeclared(nil, Object{"visibilityUrl": r.DuplicateLink}, c)
		}
	}
	// A paused local operation cannot act on a previous owner observation.
	localStop := r.State == "HELD" && (len(r.Reasons) > 0 || r.Terms != nil && r.Terms.RecoveryKey() != "")
	if c := r.Continuation; c != nil && !localStop {
		read := Object{"analysisId": id, "view": "ROW_MODEL"}
		bounds := Object{"deadline": end.UTC().Format(time.RFC3339Nano)}
		delayed := r.Due.After(e.clock())
		if delayed {
			bounds["notBefore"] = r.Due.UTC().Format(time.RFC3339Nano)
		}
		if c.WaitingForTerms() {
			return "VERIFY", e.csvHuman(c, bounds, "source.analysis.read", read, end)
		}
		if delayed && !analysis.CSVWithdrawal(c) {
			return "VERIFY", e.ownerPoll(CSVProgress, "source.analysis.read", read, bounds, []string{"DONE", "BLOCKED", "THS"})
		}
		if c.Next.Actor == "HUMAN_THS" || c.Next.Action == "WAIT_FOR_HUMAN" {
			link := r.ReviewURL
			if r.AllRowsQuarantined() {
				link = r.ReasonsURL
			}
			obs := Object{"reviewUrl": link, "publicationRef": r.PublicationRef}
			if !r.ReviewEnd.IsZero() {
				obs["expiresAt"] = r.ReviewEnd.UTC().Format(time.RFC3339Nano)
			}
			return "THS", e.csvHuman(c, obs, "source.analysis.read", read, end)
		}
		if c.Next.Reason == "CSV_FILE_CHANGED" {
			return "BLOCKED", CSVFileChanged()
		}
		// Keep the batch selector: ROW_MODEL rereads the pinned owner practice
		// and saves the observation under the same draft fence.
		if c.IsPracticeRead(c.Next) {
			return "VERIFY", e.ownerCall(c.Next.Reason, "source.analysis.read", read, bounds)
		}
		if c.Next.Action == "POLL" {
			e.PollIntervalSeconds = max(e.PollIntervalSeconds, c.Next.PollAfterSeconds)
			wait := e.ownerPoll(CSVProgress, "source.analysis.read", read, bounds, c.Next.TerminalStates)
			if analysis.CSVWithdrawal(c) && wait["action"] == "POLL" {
				setWaitMessage(wait, need(csvHoldMessage("WITHDRAWAL")))
			}
			return "VERIFY", wait
		}
		if c.Next.Action == "BLOCKED" && (r.State == "VISIBLE" || r.State == "CURRENT" || r.State == "PASS" || c.Next.Reason == "CSV_COMMAND_UNKNOWN" || c.Next.Actor != "AGENT") {
			return "BLOCKED", e.CSVDeclared(nil, nil, c)
		}
	}
	if r.State == "CURRENT" {
		return "DONE", CSVCurrent()
	}
	if r.State == "IN_REVIEW" {
		defer func() { csvHeldReview(next, r.ReviewRows) }()
	}
	defer csvReviewExit(r.TableScope(), &next)
	if r.State == "HELD" && r.Terms != nil && r.Terms.RecoveryKey() != "" {
		return "BLOCKED", e.CSVTermAlternatives(analysis.TableDraft{AnalysisID: id, Revision: r.Revision, Terms: r.Terms})
	}
	if r.State == "CSV_TERMS" && r.Terms != nil {
		step := e.csvTermsNext(id, r, end)
		if len(r.Terms.Provisional) > 0 && !r.Terms.Rechecking() && !(r.Terms.Waiting() && !r.Due.IsZero()) && step["action"] != "WAIT_FOR_HUMAN" && step["action"] != "BLOCKED" {
			step["userMessage"] = meaningPreparation
		}
		return "TERMS", step
	}
	msg := csvMessages[r.State]
	if msg == "" {
		return "BLOCKED", BatchBlock(BatchUnavailable)
	}
	read := Object{"analysisId": id, "view": "ROW_MODEL"}
	station = "ATTESA_LOTTO"
	switch {
	case r.State == analysis.CSVRefused && r.KeyReturn != nil && r.KeyReturn.Page && !r.Due.After(e.clock()) && len(r.Reasons) == 1:
		return "PROPOSE", e.csvKeyReturn(id, p, r)
	case r.AllRowsQuarantined():
		if r.RowOutcome != nil && r.RowOutcome.Status == "ALL" && analysis.CSVReasonsLink(p.PracticeRef, r.ReasonsURL) {
			return "BLOCKED", ManualBlock(analysis.CSVAllRowsQuarantined, "Nessuna riga è entrata. Controlla la quarantena e le eventuali copie da confermare nella scheda THS "+r.ReasonsURL, "HUMAN_THS")
		}
		if r.ReviewURL != "" {
			return "BLOCKED", csvAllHeld(p.PracticeRef, r.ReviewURL, r.Outcome)
		}
		return "BLOCKED", csvAllHeld(p.PracticeRef, r.ReasonsURL, r.Outcome)
	case r.Duplicate() || strings.TrimPrefix(r.ExecutionStop, "CSV_") == "DUPLICATE":
		next = e.csvDuplicate("source.analysis.read", read)
		AddDuplicatePage(next, r.DuplicateLink)
		return "BLOCKED", next
	case manifest.CSVVersionEnabled() && r.ExecutionStop != "CSV_BLOCKED" && orchestration.CSVVersionCode(r.ExecutionStop):
		return "BLOCKED", CSVVersionBlock(r.ExecutionStop)
	case r.ExecutionStop == analysis.CSVComparisonEnded:
		return "BLOCKED", CSVVersionBlock(r.ExecutionStop)
	case r.OwnerStopped():
		return "BLOCKED", e.csvOwnerStop(id, r.ExecutionStop)
	case r.State == analysis.CSVExecutionBlocked || r.State == "HELD" && len(r.Reasons) > 0 || r.State == "REJECTED" || r.State == "CANCELLED" || r.State == "REVOKED":
		reason := r.State
		if r.State == analysis.CSVExecutionBlocked && r.ExecutionStop != "" {
			msg = csvStopMessage(r.ExecutionStop)
		}
		if r.State == "HELD" && len(r.Reasons) > 0 {
			switch r.Reasons[0] {
			case analysis.ErrServiceCredential.Error(), analysis.ErrUnavailable.Error():
				return "BLOCKED", BatchBlock(r.Reasons[0])
			}
		}
		if r.State == "HELD" && len(r.Reasons) > 0 && r.Reasons[0] == orchestration.AttemptBudgetCode {
			reason = r.Reasons[0]
			msg = "Il tempo o i tentativi disponibili sono esauriti. Una persona autorizzata può verificare la pratica nella THS."
			if next := e.csvResume(id, p, r, reason); next != nil {
				return "BLOCKED", next
			}
		}
		return "BLOCKED", ManualBlock(reason, msg, "HUMAN_THS")
	case !e.clock().Before(end):
		return "BLOCKED", ManualBlock("WAIT_DEADLINE_EXPIRED", "Il tempo disponibile è scaduto. Verifica la pratica nella THS.", "HUMAN_THS")
	case r.State == "HELD":
		msg = csvHoldMessage(r.OwnerCause)
	case r.Comparing():
		// The owner deadline limits this poll. A fresh read after a chat
		// restart still has the original operation budget.
		if r.ComparisonEnd.Before(end) {
			end = r.ComparisonEnd
		}
		msg = comparisonMessage(r.Comparison)
	case (r.Access != nil || r.Meaning != nil) && (r.State == "VERIFYING" || r.State == "PASS"):
		station = "VERIFY"
		msg = "La THS sta verificando gli accessi scelti. Attendo la nuova scheda."
	case r.Due.After(e.clock()) || r.State == "VERIFYING" || r.State == analysis.CSVPrepared || r.State == analysis.CSVUncertain:
		if r.State == "IN_REVIEW" {
			msg = "Attendo di poter verificare lo stato della revisione."
		}
		if r.State == "VISIBLE" {
			msg = "Il caricamento è terminato. Verifico quando i dati diventano consultabili."
		}
		station = "VERIFY"
		if r.State != "VERIFYING" && r.State != analysis.CSVPrepared && r.State != analysis.CSVUncertain {
			station = "ATTESA_LOTTO"
		}
		if r.State == analysis.CSVPrepared && slices.Contains(r.Reasons, orchestration.ErrCSVConfiguration.Error()) {
			msg = "Chi gestisce il servizio deve correggere la configurazione. La pratica riprenderà da sola appena il problema sarà risolto."
		} else if r.Waiting() {
			msg = csvWaitMessage(r)
		} else if r.State == analysis.CSVPrepared && len(r.Verified) > 0 {
			msg = fmt.Sprintf("Prima dell’invio ricontrollo le definizioni pubblicate: %d già fatte. Ogni rilettura ne controlla altre.", len(r.Verified))
		}
	case r.State == "STALE" && r.ReplacementPin != nil:
		msg = "Il catalogo è cambiato. Riprendo la verifica della tabella con la nuova versione."
		next = e.BatchStatusNext(id, AnalysisRunning, r.Started)
	case r.State == "BLOCKED" && slices.Contains(r.Reasons, analysis.CSVNodeKeyRepeated):
		return "PROPOSE", e.repeatedNodeDecision(id, p, r)
	case r.State == analysis.CSVRefused && r.RowOutcome == nil && r.KeyAgain && r.KeyReturn != nil && len(r.KeyReturn.Keys) == 1:
		station = "PROPOSE"
		k := r.KeyReturn.Keys[0]
		msg = fmt.Sprintf("Hai già confermato la chiave: per ora entrano %d righe su %d%s. Ripresento io la stessa proposta.", k.Entered, k.Rows, copyCondition(r.KeyReturn.Groups))
		next = e.batchCall("ANALYSIS_CONTINUE", "source.analysis.read", read, nil)
	case r.State == analysis.CSVRefused && len(r.Reasons) == 1 && r.Reasons[0] == analysis.CSVUnexplained:
		return "PROPOSE", e.csvUnexplained(id, p, r)
	case r.State == analysis.CSVRefused && r.KeyReturn != nil && len(r.Reasons) == 1:
		return "PROPOSE", e.csvKeyReturn(id, p, r)
	case analysis.CSVEditable(r.State):
		station = "PROPOSE"
		if r.State == analysis.CSVRefused && len(r.Reasons) == 1 {
			switch r.Reasons[0] {
			case "CSV_LOCAL_KEY_USAGE", "CSV_LOCAL_KEY_INVALID", "CSV_RECORD_PROPERTY_REQUIRED", analysis.ErrRowNumberMixed.Error(), analysis.ErrRowNumberUsage.Error():
				msg = CSVCorrection(r.Reasons[0])
			default:
				msg = csvRefusal(r)
			}
		} else if refusal := csvRefusal(r); refusal != "" {
			msg = refusal
		}
		next = e.BatchPageNext(Object{"analysisId": id, "view": "TABLE_DRAFT"}, false)
	case r.State == "PASS" || r.State == "IN_REVIEW" && r.ChallengeRenewable:
		station = "THS"
		if r.State == "IN_REVIEW" {
			msg = "La scheda è scaduta. Preparo una nuova scheda." + rowExclusion
		}
		next = e.CSVReview(id, p, r.OwnerVersion, r.Releases)
	case r.State == "IN_REVIEW":
		station = "THS"
		if fault := reviewLinkFault(r.ReviewURL); fault != "" {
			msg = fault
		} else if e.Issue != nil && r.ReviewURL != "" && e.clock().Before(r.ReviewEnd) {
			next = e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: CSVReviewWait, Decision: "APPROVE_OR_REJECT", Actor: "HUMAN_THS", Tool: "source.analysis.read"}, read, Object{"reviewUrl": r.ReviewURL, "expiresAt": r.ReviewEnd.UTC().Format(time.RFC3339Nano), "waitUntil": end.UTC().Format(time.RFC3339Nano), "observationVersion": r.BasisHash})
		} else {
			msg = "Attendo che la scheda di revisione sia disponibile nella THS."
		}
	case r.State == "VISIBLE":
		const tool = "urban.object.search"
		args := Object{"sourceId": p.SourceID, "canonicalType": r.CanonicalType, "publicationRef": r.PublicationRef, "practiceRef": p.PracticeRef, "limit": 1}
		if e.Valid == nil || !e.Valid(tool, args) {
			return "BLOCKED", BatchBlock(BatchUnavailable)
		}
		next = e.ownerCall("CSV_VISIBLE", tool, args, Object{"deadline": end.UTC().Format(time.RFC3339Nano)})
	}
	if next == nil {
		if e.Valid == nil || !e.Valid("source.analysis.read", read) {
			return "BLOCKED", BatchBlock(BatchUnavailable)
		}
		obs := Object{"deadline": end.UTC().Format(time.RFC3339Nano), "station": station, "data": Object{"status": r.State}}
		if !r.Due.IsZero() {
			obs["notBefore"] = r.Due.UTC().Format(time.RFC3339Nano)
		}
		next = e.ownerPoll(CSVProgress, "source.analysis.read", read, obs, []string{"VISIBLE", analysis.CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED"})
	}
	if r.AtRequestLimit() && r.Due.After(e.clock()) && next["action"] != "BLOCKED" && !slices.Contains(r.Reasons, orchestration.ErrCSVConfiguration.Error()) {
		setWaitMessage(next, need(csvRequestLimit(r.Due)))
		return station, next
	}
	if station == "PROPOSE" && r.State == "CHANGES_REQUESTED" && next["action"] != "BLOCKED" && len(r.Feedback) > 0 {
		var changes []string
		for _, f := range r.Feedback {
			switch f.Section {
			case "IDENTITY":
				changes = append(changes, "come si riconoscono le righe")
			case "FIELD":
				changes = append(changes, "la colonna "+csvColumnNames([]string{f.Target}, 1))
			case "SEMANTIC":
				changes = append(changes, "cosa rappresenta una riga")
			}
		}
		if len(changes) > 0 {
			text := "Hai chiesto di cambiare " + strings.Join(changes, ", ") + "."
			if runes(text) > messageMax {
				text = "Hai chiesto più modifiche. Leggo le voci della scheda."
			}
			setWaitMessage(next, need(text))
			return station, next
		}
	}
	if r.MeaningOffers != nil && next["action"] != "BLOCKED" {
		if message := meaningMessage(r, station, next); message != "" {
			setWaitMessage(next, need(message))
			return station, next
		}
	}
	if station == "VERIFY" && r.HasProposals() && !r.Waiting() {
		msg = "Attendo la verifica del vocabolario. Rileggo lo stato senza richiedere i valori."
	}
	if station == "PROPOSE" && len(r.CodelistSummaries) > 0 {
		for _, s := range r.CodelistSummaries {
			switch s.Status {
			case "AMBIGUOUS_SCHEME":
				const code = "CSV_PLAN_REQUIRED"
				question := fitMessage(messageMax, need("Che cosa rappresenta il campo «"+s.Field+"»? Servono chiarimenti per distinguere i vocabolari."))
				return station, draftDecision(code, question, []Object{csvReread(id, code, "Quando la persona ha risposto, rileggi la bozza e completa il piano.")})
			case "NO_MATCH", "INCOMPATIBLE":
				msg = "Rivedi il criterio o proponi un vocabolario locale governato per «" + s.Field + "»."
			case "NO_EVIDENCE", "STALE":
				msg = "Occorre una nuova verifica delle evidenze per «" + s.Field + "»."
			}
		}
	}
	partial := ""
	if station == "THS" && slices.ContainsFunc(r.CodelistSummaries, func(s analysis.CodelistSummary) bool { return s.Status == "VERIFIED_PARTIAL" }) {
		partial = "Copertura parziale. La persona decide nella scheda THS come procedere."
	}
	vocabulary := ""
	if p.CodelistV2() && (station == "THS" || station == "PROPOSE") {
		for _, s := range r.CodelistSummaries {
			if s.V2() && (station == "THS" || s.Status == "ABSTAINED" || s.Status == "UNVERIFIED") {
				// The counts have a sentence each, so the last ones can leave.
				if partial, vocabulary = "", s.VocabularyMessage(); station != "THS" {
					list := sentences(vocabulary)
					msg, vocabulary = list[0], strings.Join(list[1:], " ")
				}
				break
			}
		}
	}
	linked, links := "", ""
	if station == "THS" && r.HasLinked() {
		linked = csvLinkedNotice()
	}
	if next["action"] != "BLOCKED" {
		if p.Verification == "PROFILE_VERIFIED" {
			if r.RowOutcome != nil && r.RowOutcome.Status == "PARTIAL" {
				partial = "Alcune righe sono in quarantena. Controlla i motivi nella scheda THS."
			}
			if r.RowOutcome != nil {
				links = r.RowOutcome.LinksNotice()
			}
			if r.State == "VISIBLE" {
				msg = csvLoadMessage(r.LoadOutcome)
			}
			if r.Continuation == nil && r.State == "BLOCKED" && len(r.FailedRules) > 0 {
				msg = "Rivedi la proposta per la regola " + r.FailedRules[0].Code + ". Controlla le colonne indicate, se presenti."
			}
		}
		setWaitMessage(next, need(partial), need(links), need(msg), extra(linked), extra(vocabulary), extra(csvConfirmed(r)))
	}
	return station, next
}

func (e Engine) CSVLinkCount(input, verified Object) Object {
	const tool = "urban.object.related_search"
	args := Object{}
	for _, k := range []string{"sourceId", "canonicalType", "practiceRef", "publicationRef"} {
		args[k] = input[k]
	}
	if e.Valid == nil || !e.Valid(tool, args) {
		return verified
	}
	next := e.ownerCall("READ_VERIFIED", tool, args, nil)
	next["userMessage"] = verified["userMessage"]
	return next
}

// csvRequestLimit rounds up: the person never reads a time before the restart.
func csvRequestLimit(due time.Time) string {
	return "La proposta è salvata. Ho raggiunto il numero di richieste consentite per ora: riprendo da solo alle " + display(due.Add(time.Minute-1).Truncate(time.Minute), displayTime) + ". Non devi fare nulla."
}

func csvLinkedNotice() string {
	if manifest.CSVPublicLinksEnabled() {
		return " Solo nella scheda di approvazione della pubblicazione puoi scegliere se rendere pubblici i collegamenti."
	}
	return " I dati collegati sono pubblicati come oggetti separati e il collegamento alla riga resta riservato."
}

// Elapsed time alone is no fault. Say what is known and what to expect, so
// that a normal load is not reported as a problem.
func csvConfirmed(r analysis.CSVRevision) string {
	if !r.Publishing() || r.State == "VISIBLE" {
		return ""
	}
	when := ""
	if r.State == "APPROVED" && !r.Confirmed.IsZero() {
		when = " Ho visto la conferma alle " + display(r.Confirmed, displayTime) + "."
	}
	if r.State == "APPROVED" {
		when += " Il caricamento richiede di solito pochi minuti."
	}
	switch r.State {
	case "RUNNING", "AUTHORIZED":
		return " Continuo a seguire il caricamento."
	case "DELIVERED", "OUTCOME_READY":
		return " Continuo a verificare quando i dati saranno leggibili."
	}
	return when + " Continuo a controllare senza che tu debba scrivere."
}

func (e Engine) repeatedNodeDecision(id string, p analysis.CSVPin, r analysis.CSVRevision) Object {
	const code = analysis.CSVNodeKeyRepeated
	const tool = "source.analysis.decide"
	msg := "Più righe indicano lo stesso oggetto collegato. Per ora non possiamo creare un unico oggetto condiviso. La proposta va modificata prima della conferma."
	// At most five decimal ints (node, step, three key columns), even
	// with full-width positions and the longer manual suffix, fit in 400.
	if len(r.Repeated) == 1 && len(r.Repeated[0].Columns) <= 3 {
		loc := r.Repeated[0]
		msg += fmt.Sprintf(" Collegamento %d, passaggio %d, colonne %v.", loc.Node, loc.Step, loc.Columns)
	}
	var options []manualOption
	if c := r.NodeChoices; c != nil && e.Valid != nil && e.CommandKey != nil {
		add := func(args Object, label string) {
			args["analysisId"], args["expectedRevision"] = id, c.Revision
			args["commandKey"] = e.CommandKey(tool, args, nil, nil)
			if e.Valid(tool, args) {
				options = append(options, manualOption{tool: tool, args: args, reason: code, message: label})
			}
		}
		if c.Separate != nil {
			add(Object{"rowAction": "PROPOSE", "csvPlan": p.PlanOffer(*c.Separate)}, "Crea un oggetto separato per ogni riga. Le modifiche resteranno indipendenti.")
		}
		if c.Property != nil {
			add(Object{"rowAction": "PROPOSE", "csvPlan": p.PlanOffer(*c.Property)}, "Conserva i dati come proprietà della riga, senza creare il collegamento.")
		}
		if len(c.Exclude) > 0 {
			var changes []Object
			for _, i := range c.Exclude {
				changes = append(changes, Object{"ordinal": i, "action": "EXCLUDE", "reason": analysis.CSVNodeExclusion})
			}
			add(Object{"batchId": c.ReviewID, "decisions": changes}, "Escludi le colonne indicate dalla proposta perché il collegamento si ripete. I dati restano nel file.")
		}
	}
	if len(options) == 0 {
		return ManualBlock(code, msg+" Occorre rivedere la bozza con la persona prima di procedere.", "AGENT")
	}
	return Block(code, "", msg+" Come preferisci procedere? Aspetto la tua scelta.", options...)
}

// Wait for the recorded owner clock, then return the exact plan including
// the original commandKey through the normal mandate ingress.
func (e Engine) CSVOpening(args Object, d orchestration.Decision) Object {
	if d.Action() != orchestration.Wait {
		return BatchBlock(BatchUnavailable)
	}
	due := d.Due()
	next := e.ownerCall("CSV_OPENING_WAIT", "source.analysis.plan", args, Object{"notBefore": due.UTC().Format(time.RFC3339Nano)})
	if next["action"] != "BLOCKED" {
		next["userMessage"] = "Verifico se la pratica è già stata aperta per questo file."
	}
	return next
}

// The interpretation is not a callable command until the agent supplies it.
// Keep its bound key on the draft, never advertise incomplete tool arguments.
func (e Engine) CSVPlanKey(d analysis.TableDraft) string {
	if e.CommandKey == nil {
		return ""
	}
	var previous Object
	if j := d.Terms; j != nil && !j.Active() && manifest.CSVMissingTermsEnabled() {
		previous = Object{"commandKey": j.Command.CommandKey}
	}
	return e.CommandKey("source.analysis.decide", Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "rowAction": "PROPOSE"}, nil, previous)
}

// As in discovery, this is a decision for the agent, never an automatic
// call. The agent fills intent for the columns it chooses from the draft.
func (e Engine) csvSearchOption(id, review string, revision int64, code string, ordinals []int) Object {
	const tool = "source.analysis.decide"
	var changes []Object
	for _, ordinal := range ordinals[:min(len(ordinals), analysis.BatchMaxItems)] {
		changes = append(changes, Object{"ordinal": ordinal, "action": "REFORMULATE"})
	}
	args := Object{"analysisId": id, "batchId": review, "expectedRevision": revision, "decisions": changes}
	args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	option := csvPlanTemplate(args, code, "Scegli fino a otto colonne aperte con ricerche disponibili, anche dalle pagine precedenti. Per ciascuna inserisci in intent un nuovo termine di 1–3 parole (massimo 256 byte UTF-8) in base al nome, al profilo e alle risposte della persona.")
	option["intentHint"] = reformulationIntentHint
	return option
}

// The offered classes may all be wrong for the row. The contract allows at
// most four alternatives, and the agent adds only the missing reason.
func (e Engine) withClassSearch(allowed bool, options []Object, id, review string, revision int64, code string) []Object {
	const tool = "source.analysis.decide"
	if !allowed || len(options) >= 4 || e.Valid == nil {
		return options
	}
	args := Object{"analysisId": id, "batchId": review, "expectedRevision": revision, "rowClassChoice": Object{"action": "ABSTAIN"}}
	args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	if !e.Valid(tool, args) {
		return options
	}
	return append(options, alternative(tool, args, code, fmt.Sprintf("Se nessuna classe descrive la riga, non scegliere la meno sbagliata. Ripeti la ricerca aggiungendo reason a rowClassChoice, con una breve descrizione della riga o il nome della categoria, al massimo %d byte.", manifest.CSVClassReasonBytes)))
}

func (e Engine) draftClassSearch(d analysis.TableDraft, options []Object, code string) []Object {
	return e.withClassSearch(d.CSVClassSearch(), options, d.AnalysisID, d.ReviewID, d.Revision, code)
}

// WithoutClassSearch gives its room back to a page that cannot fit otherwise.
func WithoutClassSearch(next Object) bool {
	options, _ := next["alternatives"].([]Object)
	if len(options) < 2 {
		return false
	}
	args, _ := options[len(options)-1]["arguments"].(Object)
	choice, _ := args["rowClassChoice"].(Object)
	if choice["action"] != "ABSTAIN" {
		return false
	}
	next["alternatives"] = options[:len(options)-1]
	return true
}

const csvClassMissing = " Scegline una solo se descrive la riga. Altrimenti descrivi la riga con altre parole. OUF verifica il catalogo locale e OntoPiA."

// csvClassQuestion tells what became of the words of the person.
func csvClassQuestion(r analysis.TableRowClass, msg string) string {
	if r.Hint == "" || r.HintExact {
		return msg
	}
	return "Che cosa rappresenta una riga? Nessuna classe offerta si chiama «" + cutRunes(r.Hint, 90) + "»." + csvClassMissing
}

// csvClassRefused never blames the search words: a conflict or a missing
// reference says nothing about them. The same search can be repeated.
func csvClassRefused(r *analysis.OwnerRefusal) string {
	if r != nil && r.Status == http.StatusConflict {
		return "Il servizio semantico non ha accettato la ricerca della classe. Il nome non c’entra e il file resta caricato. Puoi ripetere la ricerca, anche con lo stesso nome. Se succede ancora, segnala il codice " + r.Code + " a chi gestisce il servizio."
	}
	code := analysis.CSVCandidateRefused
	msg := "Il servizio non ha accettato la richiesta di cercare la classe."
	if r != nil {
		if reasonPattern.MatchString(r.Code) {
			code = r.Code
		}
		switch {
		case r.Status == http.StatusForbidden || code == "AUTHORIZATION_DENIED" || code == "NO_APPLICABLE_GRANT" || code == "ANALYSIS_OPERATION_NOT_ALLOWED":
			msg = "Manca il permesso per cercare la classe."
		case code == analysis.InvalidOwner:
			msg = "Ho ricevuto una risposta non valida alla ricerca della classe."
		}
	}
	return msg + " Il nome non c’entra e il file resta caricato. Puoi ripetere la ricerca, anche con lo stesso nome. Se succede ancora, segnala il codice " + code + " a chi gestisce il servizio."
}

func cutRunes(s string, limit int) string {
	if r := []rune(s); len(r) > limit {
		return string(r[:limit]) + "…"
	}
	return s
}

// csvClassLabel adds the IRI when the definitions alone look the same.
func csvClassLabel(offered []analysis.TableClassCandidate, c analysis.TableClassCandidate) string {
	label := c.Meaning()
	if slices.ContainsFunc(offered, func(o analysis.TableClassCandidate) bool {
		return o.ClassRef != c.ClassRef && strings.EqualFold(o.Meaning(), label)
	}) {
		ref := []rune(c.ClassRef)
		label = cutRunes(label, 120) + " (" + string(ref[max(0, len(ref)-200):]) + ")"
	}
	return label
}

// CSVClassRefused keeps the practice on its current draft after a class
// outside the offered list or a reason that cannot start a search.
func (e Engine) CSVClassRefused(d analysis.TableDraft, code string) (next Object) {
	defer csvReviewExit(d.ReviewScope, &next)
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	msg := "La classe indicata non è tra quelle offerte. La bozza è rimasta invariata. Posso ripetere la ricerca con il nome o la descrizione di ciò che rappresenta la riga."
	if code == analysis.ErrCSVClassReason.Error() {
		msg = fmt.Sprintf("Per ripetere la ricerca serve una descrizione della riga, al massimo %d byte. La bozza è rimasta invariata.", manifest.CSVClassReasonBytes)
	}
	if code == analysis.ErrCSVClassRepeated.Error() {
		msg = "Ho già cercato la classe con queste parole ed è tra quelle offerte. La bozza è rimasta invariata. Rileggila per sceglierla, oppure cerca con parole diverse."
	}
	read := alternative("source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, code, "Rileggi la bozza per scegliere tra le classi offerte.")
	return draftDecision(code, msg, append(e.draftClassSearch(d, nil, code), read))
}

func (e Engine) CSVColumnRefused(d analysis.TableDraft, ordinal int, code string) (next Object) {
	defer csvReviewExit(d.ReviewScope, &next)
	msg := "Ogni colonna CSV richiede una proprietà distinta. Scegli una proprietà valida per questa colonna oppure escludila."
	if code == analysis.ErrCSVLocalTerm.Error() {
		msg = "Non posso registrare un termine nuovo per una colonna CSV. La bozza è rimasta invariata. Scegli una proprietà trovata dalla ricerca, cerca con altre parole oppure escludi la colonna."
	}
	const tool = "source.analysis.decide"
	var options []Object
	args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "decisions": []Object{{"ordinal": ordinal, "action": "EXCLUDE", "reason": "La persona ha scelto di lasciare la colonna nel file senza pubblicarla."}}}
	if e.CommandKey != nil {
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	}
	if e.Valid != nil && e.Valid(tool, args) {
		options = append(options, alternative(tool, args, code, "Escludi la colonna, se la persona conferma che non serve al modello."))
	}
	options = append(options, alternative("source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, code, "Rileggi la bozza per cercare un’altra proprietà con altre parole."))
	return draftDecision(code, msg, options)
}

func (e Engine) csvNoProperty(id, review string, revision int64, code string, search analysis.CSVSearchSummary, other string, classSearch bool) Object {
	msg := "Nessuna colonna descrive ancora la riga con una proprietà pubblicabile."
	if code == analysis.CSVKeyPropertyRequired {
		msg += " Anche per distinguere le righe serve una proprietà pubblicata."
	}
	if len(search.Open) > 0 {
		return draftDecision(code, msg+" Posso cercare ancora con altre parole.", e.withClassSearch(classSearch, []Object{e.csvSearchOption(id, review, revision, code, search.Open)}, id, review, revision, code))
	}
	if other != "" && e.Valid != nil {
		const tool = "source.analysis.decide"
		args := Object{"analysisId": id, "batchId": review, "expectedRevision": revision, "rowClassChoice": Object{"action": "SELECT", "classRef": other}}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid(tool, args) {
			option := alternative(tool, args, code, "Cambia classe solo se la persona conferma questa interpretazione.")
			return draftDecision(code, msg+" Ho finito le ricerche disponibili. L’altra interpretazione descrive meglio la riga?", e.withClassSearch(classSearch, []Object{option}, id, review, revision, code))
		}
	}
	if options := e.withClassSearch(classSearch, nil, id, review, revision, code); len(options) > 0 {
		return draftDecision(code, msg+" Forse la classe scelta non descrive la riga. Posso ripetere la ricerca della classe.", options)
	}
	msg = "Per questa pratica non c’è nulla da pubblicare. Non restano altre ricerche o classi da provare."
	if len(search.Missing) > 0 {
		names := make([]string, 0, len(search.Missing))
		for _, name := range search.Missing {
			names = append(names, strings.Join(strings.Fields(name), " "))
		}
		msg += " Mancano proprietà per «" + strings.Join(shortNames(names, 24), "», «") + "»"
		if search.OpenCount > len(names) {
			msg += " e per le altre colonne aperte della bozza"
		}
		msg += "."
	}
	// ManualBlock repeats the message. Bound both copies even when JSON
	// escapes a short header as a long sequence of Unicode escapes.
	if raw, err := json.Marshal(msg); err != nil || len(raw) > 360 {
		msg = "Non c’è nulla da pubblicare. Ho esaurito le ricerche e le classi per i concetti indicati nelle pagine della bozza."
	}
	return ManualBlock(code, msg, "AGENT")
}

// The rejected reading is not stored. Bind the confirmation to that exact
// input, the draft revision and the caller without returning the reading.
func (e Engine) CSVLocalConfirmationKey(cmd analysis.CSVCommand) string {
	return e.CommandKey("source.analysis.decide", Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": manifest.CSVProposeLocal, "csvPlan": cmd.Reading}, nil, nil)
}

func (e Engine) csvLocalOption(cmd analysis.CSVCommand, plan *analysis.CSVReading, code string, compact bool) ([]Object, string) {
	const tool = "source.analysis.decide"
	var options []Object
	var message string
	if plan != nil && manifest.CSVLocalKeyEnabled() {
		if !compact && !plan.PrivateVocabulary() {
			args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE", "csvPlan": plan}
			args["commandKey"] = e.CommandKey(tool, args, nil, nil)
			if e.Valid != nil && e.Valid(tool, args) {
				options = append(options, alternative(tool, args, code, "Usa solo come chiave locale."))
			}
		}
		if len(options) == 0 {
			args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": manifest.CSVProposeLocal, "commandKey": e.CSVLocalConfirmationKey(cmd)}
			options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": "Solo dopo la conferma della persona, aggiungi il csvPlan precedente invariato. Il server completerà la chiave locale e verificherà la proposta."})
		}
		message = "Per pubblicare la chiave serve una proprietà diretta della riga. Un percorso attraverso un altro oggetto non vale. Vuoi usare la colonna solo per distinguere le righe del file, senza pubblicarla?"
		if len(plan.Key) > 1 || len(plan.Groups) > 0 {
			message = "Per pubblicare la chiave serve una proprietà diretta della riga. Un percorso attraverso un altro oggetto non vale. Vuoi usare i codici senza proprietà verificata solo per distinguere le righe del file, senza pubblicarli?"
		}
	}
	return options, message
}

func (e Engine) CSVKeyDecision(cmd analysis.CSVCommand, key *analysis.CSVKeyPropertyError, compact bool) (next Object) {
	var required []int
	if key.Column != "" && key.LocalPlan == nil && key.OtherPlan == nil && key.Repeated == nil && key.NodePlan == nil {
		required = []int{key.Ordinal}
	}
	defer csvReviewExit(key.ReviewScope, &next, required...)
	const tool = "source.analysis.decide"
	code := key.Error()
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	if key.RowKey != nil {
		return e.csvRowKey(cmd, key)
	}
	if len(key.Repeated) == 2 || key.NodePlan != nil {
		return e.csvPlanCorrection(cmd, key)
	}
	if !key.Excluded && !key.Search.HasProperty && key.LocalPlan == nil && (code == analysis.ErrRecordPropertyRequired.Error() || code == analysis.CSVKeyPropertyRequired) {
		return e.csvNoProperty(cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code, key.Search, key.OtherClass, key.ClassSearch)
	}
	message := "Per distinguere le righe con questa colonna serve una proprietà pubblicata. Posso aiutarti a scegliere come procedere."
	var options []Object
	add := func(args Object, label string) {
		args["analysisId"], args["expectedRevision"] = cmd.AnalysisID, cmd.ExpectedRevision
		if e.Valid == nil {
			return
		}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, label))
		}
	}
	if local, question := e.csvLocalOption(cmd, key.LocalPlan, code, compact); local != nil {
		options, message = local, question
	}
	addSearch := func() {
		change := Object{"ordinal": key.Ordinal, "action": "REFORMULATE", "intent": key.Intent}
		add(Object{"batchId": key.ReviewID, "decisions": []Object{change}}, fmt.Sprintf("Cerca %q per questa colonna.", key.Intent))
	}
	if key.Excluded {
		if len(options) == 0 {
			message = "Non posso usare " + csvColumnNames([]string{key.Column}, 1) + " come chiave locale. "
			switch code {
			case analysis.ErrRecordPropertyRequired.Error():
				message += "Manca una proprietà pubblicabile che descriva la riga."
			case analysis.ErrLocalKeyUsage.Error():
				message += "Controlla che la chiave distingua le righe e che il codice serva solo a questo."
			default:
				message += "Serve una colonna di testo già esaminata, riservata, senza elenco di codici o raggruppamento."
			}
			message += " Scegli una chiave diversa o cerca una proprietà se restano tentativi."
		}
		if key.Intent != "" {
			addSearch()
		} else if key.CanSearch {
			option := e.csvSearchOption(cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code, []int{key.Ordinal})
			option["userMessage"] = "Cerca una proprietà per questa colonna. Inserisci in intent un nuovo termine di 1–3 parole."
			options = append(options, option)
		}
		options = e.withOtherPlan(cmd, key, options)
		if len(options) == 0 {
			options = append(options, alternative("source.analysis.read", Object{"analysisId": cmd.AnalysisID, "view": "TABLE_DRAFT"}, code, "Rileggi le colonne della bozza per scegliere una chiave diversa."))
		}
		return draftDecision(code, message, options)
	}
	if key.Cause != nil {
		message = CSVCorrection(code)
		if code == analysis.ErrRecordPropertyRequired.Error() {
			message = "La proposta non pubblica nessuna proprietà della riga. Verifica quali colonne descrivono la riga e quali servono solo a distinguerla."
		}
	}
	if len(key.Search.Open) > 0 {
		options = append(options, e.csvSearchOption(cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code, key.Search.Open))
	}
	if key.OtherClass != "" {
		add(Object{"batchId": key.ReviewID, "rowClassChoice": Object{"action": "SELECT", "classRef": key.OtherClass}}, "Cambia classe se questa descrive meglio la riga.")
	}
	options = e.withOtherPlan(cmd, key, options)
	// The closed contract reserves a fifth alternative for API pagination.
	if key.Intent != "" && len(options) < 4 {
		addSearch()
	}
	if len(options) == 0 {
		if key.Cause == nil {
			message = "Non posso usare questa colonna per distinguere le righe e quelle già riconosciute non bastano. Manca una chiave utilizzabile. Serve una proprietà pubblicata per il codice."
			if key.Combinable {
				message = "Non posso usare questa colonna per distinguere le righe. Chiedi alla persona se una combinazione delle colonne già riconosciute identifica ogni riga."
			}
			if manifest.CSVRowNumberEnabled() {
				message += " " + csvCanNumber
				options = withRowNumbers(options, cmd.AnalysisID, cmd.ExpectedRevision, code)
			}
		}
	}
	options = e.withClassSearch(key.ClassSearch, options, cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code)
	if len(options) == 0 {
		return ManualBlock(code, message, "AGENT")
	}
	return draftDecision(code, message, options)
}

// csvResume offers the confirmation that restarts a stopped proposal.
func (e Engine) csvResume(id string, p analysis.CSVPin, r analysis.CSVRevision, code string) Object {
	const tool = "source.analysis.decide"
	key := r.RecoveryKey()
	if key == "" {
		return nil
	}
	args := Object{"analysisId": id, "expectedRevision": r.DraftRevision, "commandKey": key, "rowAction": "PROPOSE", "csvPlan": p.PlanOffer(*r.Reading)}
	if e.Valid == nil || !e.Valid(tool, args) {
		return nil
	}
	return draftDecision(code, "Il tempo o i tentativi disponibili sono esauriti. La proposta è conservata. Puoi confermare la ripresa dal punto in cui si è fermata.", []Object{alternative(tool, args, code, "Riprendi solo su conferma esplicita della persona autorizzata.")})
}

// withOtherPlan offers the same plan with another key. MCP does not keep a
// rejected plan. When it is too wide to repeat, name the only change.
func (e Engine) withOtherPlan(cmd analysis.CSVCommand, key *analysis.CSVKeyPropertyError, options []Object) []Object {
	const tool = "source.analysis.decide"
	if key.OtherPlan == nil || e.Valid == nil {
		return options
	}
	code := key.Error()
	args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE", "csvPlan": key.OtherPlan}
	args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	if !e.Valid(tool, args) {
		return options
	}
	if !key.OmitOther && !key.OtherPlan.PrivateVocabulary() {
		return append(options, alternative(tool, args, code, "Usa la chiave alternativa se identifica la riga."))
	}
	delete(args, "csvPlan")
	return append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": "Se " + csvColumnNames(key.OtherPlan.Key, 1) + " identifica la riga, aggiungi il csvPlan precedente cambiando solo la chiave."})
}

// csvPlanCorrection names the columns that make the plan contradictory and
// offers only changes that the draft accepts.
func (e Engine) csvPlanCorrection(cmd analysis.CSVCommand, key *analysis.CSVKeyPropertyError) Object {
	const tool = "source.analysis.decide"
	code := key.Error()
	var options []Object
	add := func(args Object, label string) {
		args["analysisId"], args["expectedRevision"] = cmd.AnalysisID, cmd.ExpectedRevision
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, label))
		}
	}
	if key.NodePlan != nil {
		names := make([]string, 0, len(key.NodeColumns))
		for _, c := range key.NodeColumns {
			names = append(names, c.Name)
		}
		msg := "Un oggetto collegato usa come chiave " + csvColumnNames(names, 3) + ", ma una colonna è esclusa o riservata alla chiave locale. Posso creare un oggetto collegato separato per ogni riga."
		label := "Crea un oggetto collegato per ogni riga, se la persona conferma."
		instruction := "Se la persona conferma, riproponi il csvPlan precedente con key [] e optionalKey false nei nodi che usano queste colonne."
		if key.Cause == analysis.ErrCSVNodeEvidence {
			msg = "Un riferimento in nodes[].evidenceRefs non identifica una prova disponibile o una colonna inclusa. Posso usare il file come prova per i riferimenti mancanti."
			label = "Usa il file per i riferimenti mancanti, se la persona conferma."
			instruction = "Se la persona conferma, riproponi il csvPlan con evidenceRefs [\"file\"] nei nodi con riferimenti mancanti."
		}
		args := Object{"rowAction": "PROPOSE", "csvPlan": key.NodePlan}
		if !key.OmitOther && !key.NodePlan.PrivateVocabulary() {
			add(args, label)
		}
		if len(options) == 0 {
			delete(args, "csvPlan")
			args["analysisId"], args["expectedRevision"] = cmd.AnalysisID, cmd.ExpectedRevision
			args["commandKey"] = e.CommandKey(tool, args, nil, nil)
			options = append(options, Object{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": instruction})
		}
		return draftDecision(code, msg, options)
	}
	names := make([]string, 0, len(key.Repeated))
	for _, c := range key.Repeated {
		names = append(names, c.Name)
	}
	c := key.Repeated[1]
	if !key.ReviewScope.AllowsTableChanges(nil, []analysis.TableChange{{Ordinal: &c.Ordinal}}) {
		c = key.Repeated[0]
	}
	add(Object{"batchId": key.ReviewID, "decisions": []Object{{"ordinal": c.Ordinal, "action": "EXCLUDE", "reason": "Un’altra colonna ha la stessa proprietà. I dati restano nel file."}}}, "Se la persona conferma, lascia "+csvColumnNames([]string{c.Name}, 1)+" nel file senza pubblicarla.")
	search := e.csvSearchOption(cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code, []int{c.Ordinal})
	search["userMessage"] = "Cerca un’altra proprietà per questa colonna. Indica un nuovo termine in intent e il motivo in reason."
	if key.ReviewScope == nil && !c.SearchExhausted {
		options = append(options, search)
	}
	objects := make([]string, 2)
	for i, ref := range key.Repeated {
		objects[i] = "la riga"
		if ref.Node != "" && ref.Node != "record" {
			objects[i] = "il nodo " + csvColumnNames([]string{ref.Node}, 1)
		}
	}
	detail := "Le colonne " + csvColumnNames(names, 2) + " descrivono " + objects[0] + " e " + objects[1] + ", rispettivamente."
	if objects[0] == objects[1] {
		detail = "Le colonne " + csvColumnNames(names, 2) + " descrivono entrambe " + objects[0] + "."
	}
	remedy := "Per " + csvColumnNames([]string{c.Name}, 1) + " scegli un’altra proprietà oppure lascia la colonna nel file senza pubblicarla."
	if c.SearchExhausted || key.ReviewScope != nil {
		remedy = "Puoi lasciare " + csvColumnNames([]string{c.Name}, 1) + " nel file senza pubblicarla."
	}
	msg := fitMessage(messageMax, need(detail), extra(CSVCorrection(code)), need(remedy))
	options = e.withClassSearch(key.ClassSearch && !c.SearchExhausted, options, cmd.AnalysisID, key.ReviewID, cmd.ExpectedRevision, code)
	if len(options) == 0 {
		return ManualBlock(code, msg, "AGENT")
	}
	return draftDecision(code, msg, options)
}

func csvPlanTemplate(args Object, code, message string) Object {
	return Object{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.decide", "arguments": args, "reasonCode": code, "userMessage": message}
}

func vocabularyInstruction(offers []analysis.CSVVocabularyOffer) string {
	if !manifest.CodelistEnabled() {
		return ""
	}
	var messages []string
	for _, item := range offers {
		names := make([]string, 0, len(item.Schemes))
		for _, s := range item.Schemes {
			names = append(names, "«"+s.Label+"»")
		}
		msg := "La colonna " + item.Name + " contiene voci di un elenco ufficiale. "
		if len(names) > 1 || item.Truncated {
			msg += "Chiedi alla persona quale elenco usare tra " + strings.Join(names, ", ") + ". Copia preferred.codelist.proposal in csvPlan.fields[" + item.Name + "].codelist e imposta rangeIri e schemeIri della scelta."
		} else {
			msg += "Copia la proposta di " + names[0] + " da preferred.codelist.proposal in csvPlan.fields[" + item.Name + "].codelist."
		}
		messages = append(messages, msg)
	}
	if len(messages) == 0 {
		return ""
	}
	msg := strings.Join(messages, " ") + " Non inserire valori. Attendi la verifica in ROW_MODEL."
	if len([]rune(msg)) > 400 {
		return "Per ogni colonna con un elenco ufficiale, leggi gli elenchi in preferred.codelist.schemes. Se sono più di uno chiedi alla persona quale usare. Copia preferred.codelist.proposal in csvPlan.fields[nome].codelist con rangeIri e schemeIri scelti. Non inserire valori. Attendi la verifica in ROW_MODEL."
	}
	return msg
}

func (e Engine) CSVDecision(d analysis.TableDraft) (next Object) {
	if retry := d.RowClass.ClassRetry; retry != nil && d.Phase == "CLASS_CHOICE" {
		if retry.Stopped() {
			return ManualBlock(retry.Stop, "La ricerca della categoria è sospesa. Verifica le autorizzazioni e il catalogo.", "AGENT")
		}
		next = e.batchCall(analysis.CSVMeaningLookup, "source.analysis.read", Object{"analysisId": d.AnalysisID, "view": "TABLE_DRAFT"}, Object{"notBefore": retry.Due.UTC().Format(time.RFC3339Nano), "deadline": retry.Deadline.UTC().Format(time.RFC3339Nano)})
		next["userMessage"] = "Attendo il catalogo per verificare le categorie della riga."
		if retry.Waiting() {
			next["userMessage"] = csvServiceWait
		}
		return next
	}
	defer csvReviewExit(d.ReviewScope, &next)
	if e.CommandKey == nil {
		return BatchBlock(BatchUnavailable)
	}
	if d.Phase != "CLASS_CHOICE" && d.RowClass.ClassRef != "" {
		if step := e.CSVMeaningDecision(d); step != nil {
			return step
		}
		planArgs := func() Object {
			key := d.ProposalKey
			if key == "" {
				key = e.CSVPlanKey(d)
			}
			return Object{"analysisId": d.AnalysisID, "expectedRevision": d.Revision, "commandKey": key, "rowAction": "PROPOSE"}
		}
		if d.Start.CSV.ReviewMeanings() {
			return e.meaningPlan(d, planArgs())
		}
		search := d.CSVSearchOptions()
		// A plan that already names the vocabulary is replayed as it is.
		instruction := ""
		if d.Start.CSV != nil && d.Start.CSV.Pin.CodelistV2() {
			instruction = automaticInstruction(d, search.VocabularyOffers)
		} else if d.RowClass.Pipeline == nil {
			instruction = vocabularyInstruction(slices.DeleteFunc(slices.Clone(search.VocabularyOffers), func(o analysis.CSVVocabularyOffer) bool {
				return d.CSVPlan != nil && len(d.CSVPlan.Fields[o.Name].Codelist) > 0
			}))
		}
		if len(d.CSVReviewColumns) > 0 {
			var ordinals []int
			var names []string
			for _, column := range d.CSVReviewColumns {
				ordinals = append(ordinals, column.Ordinal)
				names = append(names, column.Name)
			}
			const code = "CSV_REVIEW_COLUMNS"
			option := e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, ordinals)
			option["userMessage"] = "Tieni in decisions solo le colonne per cui serve un’altra definizione e completa intent per ciascuna."
			if !search.HasProperty {
				// The server refuses a plan without a publishable property.
				msg := "Note su " + csvColumnNames(names, 3) + ". Ora nessuna colonna ha una proprietà pubblicabile: serve almeno una definizione prima di ripresentare il piano."
				return draftDecision(code, msg, []Object{option})
			}
			plan := csvPlanTemplate(planArgs(), code, "Invia il csvPlan completo e aggiornato con la risposta a tutte le note in answer.")
			msg := "Note su " + csvColumnNames(names, 3) + ". Se il significato è sbagliato, cerca un’altra definizione. Se è giusto, aggiorna solo il dettaglio richiesto (lettore, trasformazioni, dipendenze, motivo o chiave) e ripresenta il piano."
			if instruction != "" {
				plan["userMessage"] = instruction
			}
			return draftDecision(code, msg, []Object{option, plan})
		}
		if !search.HasProperty {
			return e.csvNoProperty(d.AnalysisID, d.ReviewID, d.Revision, analysis.ErrRecordPropertyRequired.Error(), search, d.CSVAlternativeClass(), d.CSVClassSearch())
		}
		msg := "Preparo la proposta in base alla bozza. Se resta un dubbio, ti chiederò che cosa rappresenta una riga e come distinguerla dalle altre."
		if manifest.CSVLocalKeyEnabled() && d.Start.CSV != nil && d.Start.CSV.Pin.HasColumnAccess() {
			msg = "Cerco prima una proprietà pubblicata per il codice. Poi ti chiederò come usarlo."
		}
		if d.CSVState == "CHANGES_REQUESTED" {
			msg = "Rivedo le scelte segnalate e preparo una risposta per la nuova proposta."
		}
		// What the agent has to do stays. The rest gives way.
		parts := []messagePart{extra(msg)}
		if slices.ContainsFunc(d.Items, func(i analysis.TableItem) bool { return i.Disposition.ReasonCode == analysis.CSVCandidateRefused }) {
			parts = append(parts, need("Il servizio non ha accettato la ricerca o la proprietà di una colonna. Il file resta caricato. Scegli un’altra proprietà o escludi la colonna."),
				extra("Se succede ancora, segnala il codice "+analysis.CSVCandidateRefused+" a chi gestisce il servizio."))
		}
		if d.RowClass.Pipeline != nil && len(search.VocabularyOffers) > 0 {
			parts = append(parts, extra("La copertura del vocabolario è da verificare. La controllerò dopo la proposta."))
		} else if manifest.CodelistEnabled() && d.RowClass.Pipeline == nil && (d.Start.CSV == nil || !d.Start.CSV.Pin.CodelistV2()) {
			parts = append(parts, need("Per ogni campo codificato proponi in csvPlan.fields[nome].codelist la proprietà, la classe, il vocabolario e il criterio di ouf.codelist.proposal.v1. Non inserire esempi. Attendi la verifica in ROW_MODEL."))
		}
		const code = "CSV_PLAN_REQUIRED"
		args := planArgs()
		if d.CSVPlan != nil && instruction == "" {
			const tool = "source.analysis.decide"
			args["csvPlan"] = d.PlanOffer(*d.CSVPlan)
			if e.Valid != nil && e.Valid(tool, args) {
				return draftDecision(code, "Le colonne da chiarire sono risolte. Posso riprendere la stessa proposta con le scelte aggiornate.", e.draftClassSearch(d, []Object{alternative(tool, args, code, "Riprendi la proposta con la stessa chiave e le stesse scelte.")}, code))
			}
			delete(args, "csvPlan")
		}
		// As for local confirmation, expose the bound command without
		// claiming it is callable before the interpretation is supplied.
		options := []Object{csvPlanTemplate(args, code, "Completa csvPlan con il significato della riga e la chiave. Chiedi chiarimenti solo se necessario. "+csvKeyRule())}
		if len(search.Open) > 0 {
			parts = append(parts, extra("Posso anche cercare altre corrispondenze. Nella scheda vedrai quali colonne restano fuori e perché."))
			options = append(options, e.csvSearchOption(d.AnalysisID, d.ReviewID, d.Revision, code, search.Open))
		}
		msg = fitMessage(messageMax, parts...)
		if instruction != "" {
			msg = instruction
			if d.Start.CSV != nil && d.Start.CSV.Pin.CodelistV2() {
				options[0]["userMessage"] = "Completa il piano. In codelist indica solo il significato confermato, le eventuali colonne dello stesso oggetto e i segnaposto dichiarati. Usa dateField per la colonna della data, date per una data precisa o sourceCurrent solo dopo conferma."
			}
		}
		return draftDecision(code, readingMessage(d.Start.CSV.CSVReadings(d.Items), msg), e.draftClassSearch(d, options, code))
	}
	const tool = "source.analysis.decide"
	const code = "TABLE_ROW_CLASS_REQUIRED"
	var options []Object
	add := func(choice Object, msg string) {
		args := Object{"analysisId": d.AnalysisID, "batchId": d.ReviewID, "expectedRevision": d.Revision, "rowClassChoice": choice}
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
		if e.Valid != nil && e.Valid(tool, args) {
			options = append(options, alternative(tool, args, code, msg))
		}
	}
	more := false
	for _, c := range d.RowClass.Candidates {
		if !d.Start.CSV.UsableClass(c) {
			continue
		}
		if more = len(options) == 3; more {
			break
		}
		label := "Seleziona questa interpretazione se corrisponde al significato della riga."
		if manifest.CSVMissingTermsEnabled() {
			label = csvClassLabel(d.RowClass.Candidates, c)
			if c.Publication == nil {
				label += " Questo termine richiederà approvazione nella THS."
			}
		}
		add(Object{"action": "SELECT", "classRef": c.ClassRef}, label)
		if c.Publication != nil && len(options) == 1 && d.RowClass.HintExact && c.ClassRef == d.RowClass.Hint && analysis.ValidCSVClassIRI(c.ClassRef) {
			options[0]["userMessage"] = "Continua usando la classe già indicata e verificata."
			return draftDecision(code, "La classe indicata è pubblicata e verificata.", options)
		}
	}
	if len(options) == 0 {
		if manifest.CSVMissingTermsEnabled() {
			msg := "Non ho trovato una definizione adatta. Che cosa rappresenta una riga? Indica il nome dell’oggetto o dell’evento."
			if d.RowClass.Reason == analysis.CSVCandidateRefused {
				msg = csvClassRefused(d.RowClass.Refusal)
			} else {
				msg = csvClassQuestion(d.RowClass, msg)
			}
			return draftDecision(code, msg, e.draftClassSearch(d, nil, code))
		}
		return ManualBlock("CSV_CLASS_UNAVAILABLE", "Non ho trovato una classe pubblicata adatta. Chiedi al responsabile del catalogo di verificare la definizione della riga.", "HUMAN_THS")
	}
	msg := "Che cosa rappresenta una riga della tabella? Confronto la risposta con le interpretazioni disponibili."
	if manifest.CSVMissingTermsEnabled() {
		msg = csvClassQuestion(d.RowClass, msg)
	}
	if more {
		msg += " La bozza ne elenca altre."
	}
	if manifest.CSVMissingTermsEnabled() {
		options = e.draftClassSearch(d, options, code)
	} else {
		// ABSTAIN cannot search here and would return the same classes.
		msg += " Con questa configurazione posso usare solo le classi già offerte, senza cercarne altre."
		options = append(options, Object{"action": "WAIT_FOR_HUMAN", "reasonCode": code, "userMessage": "Se nessuna classe descrive la riga, non scegliere la meno sbagliata. Fermati e chiedi al responsabile della fonte di gestire la chiusura della pratica nella THS."})
	}
	return draftDecision(code, msg, options)
}

const CSVTermsWait = "CSV_TERMS_WAIT"

func (e Engine) csvTermsNext(id string, r analysis.CSVRevision, end time.Time) Object {
	j := r.Terms
	read := Object{"analysisId": id, "view": "ROW_MODEL"}
	if !j.Active() && r.Due.IsZero() {
		if analysis.CSVPropertyError(j.Reason) != nil && len(j.Repeated) == 2 {
			return e.CSVKeyDecision(analysis.CSVCommand{AnalysisID: id, ExpectedRevision: r.Revision}, &analysis.CSVKeyPropertyError{ReviewID: r.TableReviewID, Repeated: j.Repeated, Cause: analysis.CSVPropertyError(j.Reason), ReviewScope: j.ReviewScope}, false)
		}
		step := e.BatchPageNext(Object{"analysisId": id, "view": "TABLE_DRAFT"}, false)
		step["userMessage"] = "Il termine non è disponibile. Rileggo la bozza per scegliere un’altra definizione o motivare l’esclusione."
		if j.Reason == "NO_FIT_CANDIDATE" {
			step["userMessage"] = "Alcune colonne non hanno una proprietà adatta. Le rileggo per decidere in una volta sola."
		}
		if j.Reason == analysis.ErrCSVRowKey.Error() {
			step["userMessage"] = "La chiave scelta non distingue le righe del file. Rileggo la bozza per scegliere un’altra chiave."
		}
		if j.Reason == analysis.CSVMeaningLookup {
			step["userMessage"] = "Rileggo le definizioni delle colonne prima di proporre il piano."
		}
		if j.Reason == analysis.CSVLinkedChoice {
			step["userMessage"] = "Ho verificato più interpretazioni. Rileggo le definizioni per chiarire il significato della colonna."
		}
		if j.Reason == analysis.CSVSearchIncomplete {
			step["userMessage"] = "La ricerca è incompleta. Rileggo la colonna per capire come restringerla."
		}
		if j.SearchExhausted() {
			step["userMessage"] = exhaustedSearchMessage(*j, j.CatalogChoiceColumn())
		}
		if j.Reason == analysis.CSVTermUnverifiable {
			step["userMessage"] = "Una definizione non ha un nome italiano verificabile. Rileggo la bozza per trovare un’alternativa."
		}
		if j.Reason == "CSV_TERMS_EXPIRED" {
			step["userMessage"] = "La scheda THS è scaduta senza una decisione. Rileggo il piano per la ripresentazione."
		}
		if j.Reason == "CSV_TERMS_REJECTED" {
			step["userMessage"] = "La scheda non è stata approvata per intero. Rileggo le alternative senza ripresentare il lotto."
		}
		if detail := j.RelationMessage(); detail != "" {
			step["userMessage"] = detail
		}
		return step
	}
	msg := "Verifico i termini scelti nel catalogo della pratica."
	if j.Rechecking() {
		msg = csvProofRecheck
	}
	if len(j.Missing) > 0 {
		msg = fmt.Sprintf("Termini da approvare nella THS %d. Lotti previsti %d. Dopo la pubblicazione verificherò la pratica.", len(j.Missing), j.Batches())
		if j.Batches() == 1 {
			msg = "Raccolgo i termini mancanti in un’unica scheda THS. Dopo la pubblicazione verificherò la pratica."
		}
	}
	if j.Stage == "REVIEW" && e.Issue != nil && e.clock().Before(j.ChallengeEnd) {
		step := e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: CSVTermsWait, Decision: "APPROVE_EACH_ROW", Actor: "HUMAN_THS", Tool: "source.analysis.read"}, read, Object{"challengeId": j.BatchID, "expiresAt": j.ChallengeEnd.UTC().Format(time.RFC3339Nano), "waitUntil": end.UTC().Format(time.RFC3339Nano), "observationVersion": r.BasisHash})
		if step["action"] == "WAIT_FOR_HUMAN" {
			msg := fmt.Sprintf("Apri nella THS la scheda %d di %d per decidere sui termini mancanti. La pratica CSV avrà una conferma separata.", j.BatchNumber, j.Batches())
			linked := ""
			if j.Command.Reading.HasLinked() {
				linked = csvLinkedNotice()
			}
			setWaitMessage(step, need(msg), extra(linked))
		}
		return step
	}
	if j.Submitted == len(j.Missing) && j.Submitted > 0 {
		msg = "I termini sono stati approvati. Controllo il nuovo catalogo e verifico di nuovo le scelte salvate."
	}
	var step Object
	var progress []messagePart
	more := func(format string, args ...any) { progress = append(progress, extra(fmt.Sprintf(format, args...))) }
	paused := !r.Due.IsZero()
	if !paused && !j.Background {
		// ROW_MODEL resumes saved work within the same draft revision.
		step = e.batchCall("ANALYSIS_CONTINUE", "source.analysis.read", read, nil)
		if j.Serial > 0 {
			more("Avanzamento salvato al passaggio %d.", j.Serial)
		}
	} else {
		step = e.ownerPoll(CSVProgress, "source.analysis.read", read, Object{"deadline": end.UTC().Format(time.RFC3339Nano), "notBefore": r.Due.UTC().Format(time.RFC3339Nano)}, []string{"PASS", "HELD", "REJECTED"})
	}
	if waiting := j.Waiting(); waiting && paused {
		msg = csvServiceWait
	} else if j.StaleAgain() && paused {
		msg = csvProofAgain
	} else if j.LinkWork() && paused {
		msg, progress = fmt.Sprintf("Ricerca sospesa fino al prossimo tentativo. Passaggio salvato %d.", j.Serial), nil
	} else if j.LinkWork() && !j.Background {
		msg, progress = fmt.Sprintf("Passaggio salvato %d. La prossima lettura continuerà la ricerca.", j.Serial), nil
	} else if j.LinkWork() {
		more("Passaggio salvato %d. %s", j.Serial, j.LinkProgress())
	}
	if j.ColumnsReady+j.ColumnsLeft > 0 && !paused && (!j.LinkWork() || j.Background) {
		more("Colonne verificate %d, ancora da verificare %d. La pratica non è ferma. Le verifiche concluse sono salvate.", j.ColumnsReady, j.ColumnsLeft)
	}
	switch j.Stage {
	case "ADOPT", "VALIDATE", "ADD":
		more("Termini preparati %d su %d. La pratica non è ferma: ogni rilettura fa avanzare la raccolta.", j.Added, len(j.Missing))
	}
	if step["action"] != "BLOCKED" {
		if detail := j.RelationMessage(); detail != "" && !(j.Waiting() && paused) {
			msg, progress = detail, nil
		}
		step["userMessage"] = fitMessage(messageMax, append([]messagePart{need(msg)}, progress...)...)
	}
	return step
}

// rightNames says in plain words what a right allows. The code of the right
// stays in the alternatives, for who administers the permissions.
var rightNames = map[string]string{
	"ouf.managed-source.preview":                   "leggere i file caricati",
	"ouf.managed-source.onboarding.read":           "leggere lo stato della pratica",
	"ouf.managed-source.onboarding.review.prepare": "inviare la proposta da confermare",
	"ouf.source.api.read":                          "leggere la fonte collegata",
	"ouf.source.api.prepare":                       "preparare la proposta per la fonte collegata",
	"ouf.semantic.search":                          "cercare i significati pubblicati e verificarli sulle colonne",
	"ouf.semantic.discovery":                       "cercare i significati delle colonne",
	"ouf.semantic.discovery.status":                "seguire la ricerca dei significati",
	"ouf.semantic.discovery.candidates":            "leggere i significati trovati",
	"ouf.semantic.propose":                         "proporre termini nuovi",
	"ouf.semantic.review.prepare":                  "inviare i termini nuovi alla conferma",
}

// RightsHeld stops an open analysis on a right that the person has lost. The
// next read decides again, so nothing has to be reopened by hand.
func (e Engine) RightsHeld(id, capability, reason string) Object {
	name := rightNames[capability]
	if name == "" {
		name = "usare " + capability
	}
	next := PermissionDenied(capability, reason)
	next["userMessage"] = "Ora manca il permesso di " + name + ", quindi mi fermo qui. Il file, le scelte e la proposta sono salvi: l’analisi riprende da sola dallo stesso punto quando il permesso torna. Chi amministra i permessi può verificarlo nella THS."
	args := Object{"analysisId": id}
	if e.Valid != nil && e.Valid("source.analysis.read", args) {
		reread := Block(reason, "source.analysis.read", "Quando il permesso è tornato, rileggi l’analisi: riprende da sola.")["alternatives"].([]Object)
		reread[0]["arguments"] = args
		next["alternatives"] = append(reread, next["alternatives"].([]Object)...)
	}
	return next
}

// CSVResumed says that a plan found the analysis already open on the file.
func CSVResumed(next any) {
	if step, ok := next.(Object); ok {
		msg, _ := step["userMessage"].(string)
		step["userMessage"] = withPremise("Questo file ha già un’analisi aperta: la riprendo dal punto in cui era.", msg)
	}
}

// CSVReopen reads the saved file again. Its own next opens a new analysis, so
// the owner checks every permission and no earlier choice is carried over.
func (e Engine) CSVReopen(start analysis.BatchStart) Object {
	p := start.Profile
	next := e.ownerCall(analysis.ErrEpochChanged.Error(), "source.file.preview", Object{"view": "UNIT", "profileId": p.ProfileID, "unitRef": p.UnitRef}, nil)
	next["userMessage"] = CSVStopReason(start) + "Il file è salvo: riapro l’analisi e ti richiedo le scelte."
	return next
}

// A blocked first round can cause early retirement of a valid mandate.
func CSVStopReason(s analysis.BatchStart) string {
	m := s.Mandate
	expiry := m.BoundView().ExpiresAtMs
	switch {
	case m.State == "REVOKED" || s.TableBlock == "MANDATE_REVOKED" || s.TableBlock == "ANALYSIS_MANDATE_REVOKED":
		return "L’autorizzazione è stata revocata. "
	case analysis.RightsStop(s.TableBlock) || analysis.RightsStop(m.Reason):
		return "I permessi sono cambiati mentre lavoravi. "
	case s.TableBlock == "MANDATE_EXPIRED" || s.TableBlock == "ANALYSIS_MANDATE_EXPIRED":
		return "L’autorizzazione è scaduta. "
	case s.TableBlock == orchestration.AttemptBudgetCode:
		return "Il tempo o i tentativi disponibili sono esauriti. "
	case s.TableBlock == "TABLE_CATALOG_CHANGED" || s.TableBlock == "CSV_READER_CONTEXT_MISMATCH":
		return "Il contesto della verifica non corrisponde più al file o al catalogo. "
	case s.TableBlock != "":
		return "Un rifiuto tecnico ha fermato l’analisi. "
	case m.State == "EXPIRED" || m.State == "ACTIVE" && expiry > 0 && time.Now().UnixMilli() >= expiry:
		return "L’autorizzazione è scaduta. "
	}
	return "I permessi sono cambiati mentre lavoravi. "
}

// CSVSentRead leads to the practice when a proposal may have reached it. A
// new analysis of the same file would only conflict with it.
func (e Engine) CSVSentRead(start analysis.BatchStart) Object {
	id := start.ID
	next := e.ownerCall(analysis.ErrEpochChanged.Error(), "source.analysis.read", Object{"analysisId": id, "view": "ROW_MODEL"}, nil)
	next["userMessage"] = CSVStopReason(start) + "Verifico nella pratica se la proposta è arrivata."
	return next
}

// CSVSentWait repeats a read that the practice could not answer yet.
func (e Engine) CSVSentWait(id string, due, end time.Time) Object {
	if !e.clock().Before(end) {
		return CSVSentStop("")
	}
	next := e.ownerPoll(CSVProgress, "source.analysis.read", Object{"analysisId": id, "view": "ROW_MODEL"}, Object{"notBefore": due.UTC().Format(time.RFC3339Nano), "deadline": end.UTC().Format(time.RFC3339Nano)}, []string{"VISIBLE", analysis.CSVExecutionBlocked, "REJECTED", "REVOKED", "CANCELLED"})
	next["userMessage"] = "Lo stato della pratica non è leggibile in questo momento. Ricontrollo appena possibile."
	return next
}

// CSVSentStop ends the chat's part. An empty state was not readable.
func CSVSentStop(state string, starts ...analysis.BatchStart) Object {
	msg := ""
	if len(starts) > 0 {
		msg = CSVStopReason(starts[0])
	}
	switch state {
	case "":
		msg += "Non riesco a leggere lo stato della pratica né a confermare l’invio."
	case analysis.CSVUncertain:
		msg += "L’invio della proposta non ha una conferma e nella pratica non risulta ancora."
	default:
		msg += "La pratica richiede un passaggio che questa analisi non può più fare."
	}
	return ManualBlock(analysis.ErrEpochChanged.Error(), msg+" Da qui non posso proseguire né riaprire l’analisi: il responsabile della fonte può verificare la pratica nella THS.", "HUMAN_THS")
}

func (e Engine) CSVAssetPage(after string) Object {
	args := Object{"view": "ASSETS"}
	if after != "" {
		args["afterAssetId"] = after
	}
	if e.Valid == nil || !e.Valid("source.file.preview", args) {
		return BatchBlock(BatchUnavailable)
	}
	next := e.ownerCall("ANALYSIS_NEXT_PAGE", "source.file.preview", args, nil)
	next["userMessage"] = "Controllo anche gli altri file che hai caricato."
	return next
}

// A search by type never returns CSV rows and carries no reference to an
// upload, so it can only name the read that leads to the count.
const csvEmptySearch = "Nessun oggetto consultabile con questa ricerca. I dati caricati da file CSV non compaiono qui: il loro conteggio si verifica dalla pratica del caricamento, con source.analysis.read e vista ROW_MODEL."
