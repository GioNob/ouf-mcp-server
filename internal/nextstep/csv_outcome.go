package nextstep

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// csvHeldReview adds the rows left out to the invitation to decide. With a very
// long link they give way: the decision and its link come first.
func csvHeldReview(next Object, rows analysis.CSVReviewRows) {
	if rows.HeldRows < 0 || rows.HeldRows == 0 && rows.Told.Rows == 0 || rows.HeldRows > rows.RowCount || next["action"] != "WAIT_FOR_HUMAN" {
		return
	}
	human, _ := next["human"].(Object)
	link, _ := human["reviewUrl"].(string)
	held := csvHeldRows(rows) + " Le trovi raccolte per motivo nella pagina di approvazione."
	if rows.HeldRows == 1 && rows.Told.Rows-rows.Told.Entered <= 1 {
		held = csvHeldRows(rows) + " La trovi con il motivo nella pagina di approvazione."
	}
	msg, _ := next["userMessage"].(string)
	invite, told := msg, false
	if link != "" {
		if invite, told = strings.CutSuffix(msg, "\nLink: "+link); !told && strings.Contains(msg, link) {
			return // The link alone already fills the message.
		}
	}
	if link == "" || reviewLinkFault(link) != "" {
		next["userMessage"] = fitMessage(messageMax, need(invite), extra(held), extra(csvCountsOpen))
		return
	}
	setWaitMessage(next, need(invite), extra(held), extra(csvCountsOpen))
}

// The answers on the card can still move rows in or out.
const csvCountsOpen = "I numeri possono cambiare con le tue risposte nella pagina."

// A key question alone does not establish how many copies could enter.
func copyCondition(groups int64) string {
	switch groups {
	case 0:
		return ". Se ci sono copie identiche, con la tua conferma entra una riga per gruppo"
	case 1:
		return ", più una se confermi le copie identiche"
	}
	return fmt.Sprintf(", più %d se confermi le copie identiche", groups)
}

func csvHeldRows(rows analysis.CSVReviewRows) string {
	told := rows.Told
	held, enter, also := fmt.Sprintf("%d righe su %d restano in quarantena", rows.HeldRows, rows.RowCount), "", " Restano fuori anche: "
	switch rows.HeldRows {
	case 0:
		held, also = countedRows(told.Entered, fmt.Sprintf("riga su %d entra", told.Rows), fmt.Sprintf("righe su %d entrano", told.Rows)), " Restano fuori: "
		if held == "" {
			held = fmt.Sprintf("Nessuna delle %d righe entra", told.Rows)
		}
	case 1:
		held = fmt.Sprintf("1 riga su %d resta in quarantena", rows.RowCount)
		fallthrough
	default:
		if told.Rows > 0 {
			enter = ", nessuna entra"
		}
		if told.Entered > 0 {
			enter = ", " + countedRows(told.Entered, "entra", "entrano")
		}
	}
	left := []string{}
	for _, part := range []string{
		countedRows(told.IdenticalCopies, "copia identica", "copie identiche"),
		countedRows(told.NotRecords, "riga che non è un dato", "righe che non sono dati"),
		countedRows(told.Excluded, "riga esclusa da una regola", "righe escluse da una regola"),
	} {
		if part != "" {
			left = append(left, part)
		}
	}
	if rows.PendingCopies > 0 {
		enter += copyCondition(rows.PendingCopies)
	}
	enter += heldDetail(rows.Reasons[:])
	if len(left) == 0 {
		return held + enter + "."
	}
	return held + enter + "." + also + strings.Join(left, ", ") + "."
}

// countedRows is empty when there is nothing to tell.
func countedRows(n int64, one, many string) string {
	switch n {
	case 0:
		return ""
	case 1:
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func csvAllHeld(practice, link string, outcome *analysis.CSVOutcome) Object {
	var why piece
	if outcome != nil && outcome.Entered == 0 {
		why = heldPiece(outcome.Reasons)
	}
	page := says(rankPage, "Trovi i motivi nella pagina di approvazione della pratica.")
	if analysis.CSVReasonsLink(practice, link) {
		full := pageForms(link, "I motivi sono qui: ")
		page = piece{rankPage, append(full.forms, page.forms...), len(full.forms)}
	}
	msg, _ := compose(messageMax, says(rankDo, "Nessuna riga può entrare, quindi non è stato pubblicato nulla. Guarda il motivo di ogni riga, correggi il file alla fonte e caricalo di nuovo.",
		"Non è stato pubblicato nulla: correggi il file alla fonte e caricalo di nuovo."), why, page)
	return ManualBlock(analysis.CSVAllRowsQuarantined, msg, "HUMAN_THS")
}

// The sentences of the other messages that change with the room, or that the
// summary of the practice replaces.
const (
	csvLinksAdvice  = " Puoi cambiare quali collegamenti restano riservati in «I tuoi dati pubblicati»."
	csvReloadAdvice = " Non ricaricare il file corretto: i dati comparirebbero due volte."
	csvAskLater     = " Non ho ancora il riepilogo di internet. Per averlo, chiedimi più tardi di rileggere la pratica."
	csvReadable     = "Con le tue autorizzazioni puoi leggere "
	csvLinksPlace   = "In «I tuoi dati pubblicati» trovi le righe e gli elementi collegati che puoi vedere. "
	publishedBrief  = "I dati sono pubblicati in ouf."
)

// csvOutcomePieces tells only what is missing from the published data. The
// counts are those of the end of the load and never change: the doubts that
// are still open are told by source.values.doubts.read.
func csvOutcomePieces(o *analysis.CSVOutcome) []piece {
	if o == nil {
		return nil
	}
	out := []piece{csvRowsPiece(*o), csvCellsPiece(*o)}
	if len(o.Reasons) > 0 {
		out = append(out, heldPiece(o.Reasons))
	}
	return out
}

// csvRowsPiece tells where every row went. A count that is missing looks like
// a lost row: the words become fewer, the counts never do.
func csvRowsPiece(o analysis.CSVOutcome) piece {
	if o.Entered == 0 {
		// The owner did not say where every row went: there is nothing to guess.
		var msg []string
		left := "Righe escluse"
		if o.Held > 0 {
			msg = append(msg, fmt.Sprintf("Righe in quarantena: %d.", o.Held))
			left = "Altre righe non caricate"
		}
		if o.Excluded > 0 {
			msg = append(msg, fmt.Sprintf("%s: %d.", left, o.Excluded))
		}
		if len(msg) == 0 {
			return piece{}
		}
		return says(rankRows, strings.Join(msg, " "))
	}
	var long, short []string
	for _, part := range []struct {
		n                              int64
		one, many, oneShort, manyShort string
	}{{o.Entered, "caricata", "caricate", "caricata", "caricate"}, {o.Held, "ferma", "ferme", "ferma", "ferme"},
		{o.Copies, "copia identica di una riga caricata", "copie identiche di righe caricate", "copia identica", "copie identiche"},
		{o.NotRecords, "che non è un dato", "che non sono dati", "non è un dato", "non sono dati"},
		{o.Excluded, "esclusa da una regola", "escluse da una regola", "esclusa", "escluse"}} {
		if part.n > 0 {
			long = append(long, countedRows(part.n, part.one, part.many))
			short = append(short, countedRows(part.n, part.oneShort, part.manyShort))
		}
	}
	return says(rankRows, "Righe del file: "+strings.Join(long, ", ")+".", "Righe: "+strings.Join(short, ", ")+".")
}

// csvCellsPiece names the columns of the values left empty when there is room.
func csvCellsPiece(o analysis.CSVOutcome) piece {
	var named, long, short []string
	if o.Unreadable > 0 {
		told := countedRows(o.Unreadable, "cella illeggibile lasciata vuota", "celle illeggibili lasciate vuote")
		long, short = append(long, told+"."), append(short, countedRows(o.Unreadable, "cella illeggibile", "celle illeggibili")+".")
		names := make([]string, len(o.Columns))
		for n, c := range o.Columns {
			names[n] = c.Name
		}
		names = shortNames(names, 40)
		if len(names) == 1 && o.Columns[0].Cells == o.Unreadable {
			told += " nella colonna «" + names[0] + "»"
		} else if len(names) > 0 {
			for n, c := range o.Columns {
				names[n] = fmt.Sprintf("%d in «%s»", c.Cells, names[n])
			}
			told += " (" + strings.Join(names, ", ") + ")"
		}
		named = append(named, told+".")
	}
	if o.Pending > 0 {
		told := fmt.Sprintf("Valori dubbi al caricamento: %d.", o.Pending)
		named, long, short = append(named, told), append(long, told), append(short, countedRows(o.Pending, "valore dubbio", "valori dubbi")+".")
	}
	if len(long) == 0 {
		return piece{}
	}
	detail := strings.Join(named, " ")
	if len(o.Columns) == 1 {
		detail += " Se si tratta di una data, cerca nel file un formato diverso o un giorno che non esiste, come il 30 febbraio."
	} else if o.Unreadable > 0 {
		detail += " Controlla i formati nel file originale."
	}
	forms := []string{detail}
	if len(o.Columns) > 0 {
		forms = append(forms, strings.Join(named, " "))
		if len(o.Columns) == 1 && o.Columns[0].Cells == o.Unreadable {
			compact := strings.Replace(forms[1], " lasciata vuota nella colonna ", " in ", 1)
			forms = append(forms, strings.Replace(compact, " lasciate vuote nella colonna ", " in ", 1))
		}
	}
	return says(rankCells, append(forms, strings.Join(long, " "), strings.Join(short, " "))...)
}

// The owner decides that a card has expired. A small difference between the
// clocks of two machines must not turn its valid answer into a refusal.
const ownerClockSlack = time.Minute

// csvPrepareCard follows a verified practice, with or without a comparison.
// Only the analysis can recover the current preparation key.
func (e Engine) csvPrepareCard(id string) Object {
	step := e.BatchPageNext(Object{"analysisId": id, "view": "ROW_MODEL"}, false)
	if step["action"] == "CALL_TOOL" {
		step["userMessage"] = "La verifica è riuscita. Riprendo la pratica per preparare la scheda."
	}
	return step
}

// CSVProposal leads back to the analysis that can compile the proposal.
func (e Engine) CSVProposal(id string) Object {
	step := e.BatchPageNext(Object{"analysisId": id, "view": "ROW_MODEL"}, false)
	if step["action"] == "CALL_TOOL" {
		step["userMessage"] = "Rileggo la proposta e le osservazioni per continuare la pratica."
	}
	return step
}

// CSVPublished counts the published rows. That read also carries the link to
// the data, which the practice alone does not give.
func (e Engine) CSVPublished(obs, done Object) Object {
	const tool = "urban.object.search"
	if done["action"] != "DONE" || done["reasonCode"] != "CSV_VISIBLE" || obs["state"] != "VISIBLE" || obs["workflowState"] != "ACTIVE" {
		return done
	}
	args := Object{"sourceId": obs["sourceId"], "canonicalType": obs["canonicalType"], "publicationRef": obs["publicationRef"], "practiceRef": obs["onboardingVersionId"], "limit": 1}
	if e.Valid == nil || !e.Valid(tool, args) {
		return done
	}
	next := e.ownerCall("CSV_VISIBLE", tool, args, Object{})
	next["userMessage"] = done["userMessage"]
	return next
}

// CSVPracticeRetry repeats the read while our own store does not answer.
func (e Engine) CSVPracticeRetry(source, practice string) Object {
	return e.ownerPoll("TRANSIENT_OWNER_WAIT", "source.onboarding.read", Object{"sourceId": source, "onboardingVersionId": practice}, Object{}, []string{"IN_REVIEW", "CHANGES_REQUESTED"})
}

// CSVPracticeNext replaces the step of the generic policy when the owner
// declares how the CSV practice ended, or that its card is waiting. The policy
// would look for an acquisition that a CSV does not have, or close a wait.
func (e Engine) CSVPracticeNext(input, obs Object, state analysis.CSVPracticeState, next Object) Object {
	if state.Current {
		return CSVCurrent()
	}
	id, _ := input["analysisId"].(string)
	if analysis.ValidateID(id) != nil {
		id = ""
	}
	practice, _ := obs["onboardingVersionId"].(string)
	if state.Comparison != "" {
		switch state.Comparison {
		case analysis.CSVComparisonEnded:
			return CSVVersionBlock(analysis.CSVComparisonEnded)
		case "READY":
			return e.csvPrepareCard(state.AnalysisID)
		default:
			wait := Object{"notBefore": state.ComparisonDue.UTC().Format(time.RFC3339Nano), "deadline": state.ComparisonEnd.UTC().Format(time.RFC3339Nano)}
			step := e.ownerPoll("TRANSIENT_OWNER_WAIT", "source.onboarding.read", input, wait, []string{"IN_REVIEW", "BLOCKED", "STALE"})
			step["userMessage"] = comparisonMessage(state.Comparison)
			return step
		}
	}
	switch {
	case state.AwaitSummary:
		wait := CSVSummaryExpired()
		if publishedDataLink(practice, state.Link) {
			// What is known is told now, with the page and the rows.
			wait = apiDone("CSV_VISIBLE", publishedBrief+csvAskLater, "SUCCEEDED")
			v := state.Visibility
			v.OpenData, v.OpenDataOff, v.VisibilityURL = nil, false, state.Link
			AddCSVSummary(wait, practice, analysis.CSVSummary{CSVVisibility: v, Outcome: state.Outcome, Numbered: state.Numbered})
		}
		if poll := e.practicePoll(input, obs, state, "I dati sono pubblicati in ouf. Aspetto il riepilogo internet e riprovo da solo."); poll != nil {
			return poll
		}
		return wait
	case state.Published:
		if !publishedDataLink(practice, state.Link) {
			return next
		}
		done := apiDone("CSV_VISIBLE", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
		v := state.Visibility
		v.Link = state.Link
		AddCSVSummary(done, practice, analysis.CSVSummary{CSVVisibility: v, Outcome: state.Outcome, Numbered: state.Numbered})
		return done
	case state.Stop == analysis.CSVAllRowsQuarantined:
		return csvAllHeld(practice, state.Link, state.Outcome)
	case state.Stop != "":
		stop := e.csvOwnerStop(id, state.Stop)
		if strings.TrimPrefix(state.Stop, "CSV_") == "DUPLICATE" {
			AddDuplicatePage(stop, state.Link)
		}
		return stop
	case state.Recheck:
		const tool = "source.onboarding.read"
		args := Object{"sourceId": obs["sourceId"], "onboardingVersionId": practice}
		if id != "" {
			args["analysisId"] = id
		}
		if e.Valid == nil || !e.Valid(tool, args) {
			return next
		}
		message, fault := "Aggiorna la scheda nella THS quando il registro risponde.", reviewLinkFault(state.Link)
		if fault != "" {
			message = fault
		}
		card := maps.Clone(obs)
		var wait Object
		end, err := time.Parse(time.RFC3339Nano, fmt.Sprint(obs["expiresAt"]))
		if err == nil && e.clock().Before(end) && e.Issue != nil && state.Link != "" && fault == "" {
			card["reviewUrl"] = state.Link
			wait = e.Issue(manifest.Rule{Action: "WAIT_FOR_HUMAN", Reason: "DEPENDENCY_RECHECK", Decision: "RECHECK", Actor: "HUMAN_THS", Tool: tool}, args, card)
		} else {
			// The card expired, but its check is still open at the owner.
			delete(card, "expiresAt")
			wait = e.ownerPoll(CSVProgress, tool, args, card, []string{"ACTIVE", "REVOKED", "SUPERSEDED"})
		}
		if wait["action"] != "BLOCKED" {
			setWaitMessage(wait, need("La verifica dei termini è in attesa. "+message))
		}
		return wait
	}
	csvHeldReview(next, state.ReviewRows)
	return next
}

// CSVPlanWait repeats the read of a published practice when only our own copy
// of its plan was not read, because the store did not answer. It returns nil
// when nothing is to wait for: then what is known is told.
func (e Engine) CSVPlanWait(input, obs Object, state analysis.CSVPracticeState) Object {
	if !state.Published || state.AwaitSummary {
		return nil
	}
	return e.practicePoll(input, obs, state, "I dati sono pubblicati in ouf. Completo il riepilogo e riprovo da solo.")
}

// practicePoll reads the practice again within the window of the summary.
func (e Engine) practicePoll(input, obs Object, state analysis.CSVPracticeState, said string) Object {
	e.summaryBudget()
	// Once the publication and its management link are confirmed, only
	// optional details are missing. Bound the chat, not the underlying job.
	e.Summary.Optional = state.Published
	poll := e.ownerPoll("TRANSIENT_OWNER_WAIT", "source.onboarding.read", input, obs, []string{"REVOKED", "SUPERSEDED", "WITHDRAWN"})
	if poll["action"] != "POLL" {
		return nil
	}
	pieces := []piece{says(rankDo, said, "I dati sono in ouf. Riprovo da solo.")}
	if practice, _ := obs["onboardingVersionId"].(string); publishedDataLink(practice, state.Link) {
		pieces = append(pieces, pageForms(state.Link))
	}
	poll["userMessage"], _ = compose(messageMax, pieces...)
	return poll
}

func AddDuplicatePage(next Object, link string) {
	if link == "" {
		return
	}
	msg, shown := compose(messageMax, says(rankDo, "Questo file è già pubblicato."), pageForms(link, "Per cambiare che cosa è pubblico apri questa pagina: "))
	if shown[1] {
		next["userMessage"] = msg
	}
}

func csvClosurePiece(at time.Time) piece {
	if at.IsZero() {
		return piece{}
	}
	return says(rankDo, csvClosure(at), "Il "+display(at, displayDay)+" un collega autorizzato ha chiuso delle colonne.")
}

// csvVisibilityPage leads to the page where the person changes what is public.
func csvVisibilityPage(v analysis.CSVVisibility) piece {
	if !v.ClosedByOther.IsZero() {
		return pageForms(v.VisibilityURL, "Per vedere le colonne chiuse o riaprirle: ")
	}
	return pageForms(v.VisibilityURL, "Per cambiare che cosa è pubblico o ritirare il file, apri questa pagina: ", "Per cambiarli o ritirarli: ")
}

func csvClosure(at time.Time) string {
	return "Il " + display(at, displayDay) + " un collega autorizzato ha chiuso delle colonne di questo file."
}

func csvPublicColumns(n *int) string {
	switch {
	case n == nil:
		return ""
	case *n == 0:
		return "Nessuna colonna è pubblica."
	case *n == 1:
		return "Una colonna è pubblica."
	}
	return fmt.Sprintf("Le colonne pubbliche sono %d.", *n)
}

// SummaryRetry travels inside the signed wait, even across a failed UDP search.
type SummaryRetry struct {
	Until    time.Time
	Failures int
	Waiting  bool // This poll was issued for the summary, not the underlying search.
	Optional bool `json:",omitempty"`
}

// The summary window bounds one signed observation.
const summaryWindow = 15 * time.Minute

func (e *Engine) summaryBudget() {
	retry := SummaryRetry{Until: e.clock().Add(summaryWindow)}
	if e.Summary != nil {
		retry = *e.Summary
	}
	e.RetryAttempt, e.RetryDeadline = retry.Failures, retry.Until
	retry.Failures++
	retry.Waiting = true
	e.Summary = &retry
}

func CSVPublicationRead(tool string, args Object) bool {
	return (tool == "urban.object.search" || tool == "urban.object.related_search") && args["practiceRef"] != nil || tool == "source.onboarding.read" && args["onboardingVersionId"] != nil
}

const csvLinkMissing = "Non ho ancora il link per gestirli. Per averlo, chiedimi più tardi di rileggere la pratica."

func CSVReadExpired() Object {
	return ManualBlock(orchestration.AttemptBudgetCode, "Non ho potuto leggere lo stato della pubblicazione. Chiedimi di rileggere la pratica più tardi.", "OPERATOR")
}

func CSVSummaryExpired() Object {
	return apiDone("CSV_VISIBLE", publishedBrief+" Non ho ancora il riepilogo e il link per gestirli. Per averli, chiedimi più tardi di rileggere la pratica.", "SUCCEEDED")
}

// CSVLinkWait repeats the same search when only the page of the data was not
// read, because its service did not answer. It returns nil when nothing is
// to wait for.
func (e Engine) CSVLinkWait(tool string, args Object, s analysis.CSVSummary) Object {
	if !s.Passing || e.Valid == nil || !e.Valid(tool, args) {
		return nil
	}
	e.summaryBudget()
	obs := Object{}
	if !s.RetryAt.IsZero() {
		obs["notBefore"] = s.RetryAt.UTC().Format(time.RFC3339Nano)
	}
	next := e.ownerPoll("TRANSIENT_OWNER_WAIT", tool, args, obs, []string{"VISIBLE", "BLOCKED"})
	if next["action"] != "POLL" {
		return nil
	}
	next["userMessage"] = "I dati sono pubblicati in ouf. Aspetto la pagina per gestirli e riprovo da solo. Non devi fare nulla."
	return next
}

// AddCSVSummary completes the message on published data with all that is known
// about them. See compose for what gives way when the message is full.
func AddCSVSummary(next Object, practice string, s analysis.CSVSummary) {
	msg, _ := next["userMessage"].(string)
	done := next["action"] == "DONE"
	d := s.OpenData
	switch {
	case d != nil && done && publishedDataLink(practice, d.ReviewURL):
	case publishedDataLink(practice, s.VisibilityURL):
		d = nil
	default:
		d, s.VisibilityURL = nil, ""
	}
	if !done || next["reasonCode"] != "READ_VERIFIED" && next["reasonCode"] != "CSV_VISIBLE" || !publishedDataLink(practice, s.Link) {
		s.Link = ""
	}
	if !done {
		s.Outcome = nil
		s.VersionCounts = nil
	}

	// The intro holds sentences with a place of their own.
	begin := csvIntro(msg, done, s)
	if len(s.RestrictedNames) > 0 {
		begin = slices.Insert(begin, 1, restrictedColumns(s.CSVVisibility))
	}
	if s.Numbered {
		begin = append(begin, says(rankMore, csvNumbered))
	}
	begin = append(begin, columnSummary(s.CSVVisibility))
	outcome := s.Outcome
	if c := s.VersionCounts; c != nil {
		begin = slices.Concat(csvVersionPieces(c), begin)
		if outcome != nil && outcome.Held == c.HeldRows {
			// Keep the original counts for the comparison with the public file.
			other := *outcome
			other.Held = 0
			outcome = &other
		}
	}
	room := messageMax
	if done {
		room -= runes(doneLine)
	}
	rows, end, address := csvOutcomePieces(outcome), []piece{}, ""
	switch {
	case d != nil:
		begin = append(begin, csvClosurePiece(s.ClosedByOther))
		msg, shown := compose(room, slices.Concat(begin, rows, internetPieces(loadedRows(*d, s.Outcome), s.Offered))...)
		if len(rows) > 0 && !shown[len(begin)] && (s.VersionCounts == nil || s.VersionCounts.HeldRows == 0) {
			// Nobody has told the rows held at the load: they are among the others.
			msg, _ = compose(room, slices.Concat(begin, rows[1:], internetPieces(*d, s.Offered))...)
		}
		next["userMessage"], address = msg, d.ReviewURL
	case s.VisibilityURL != "":
		end, address = []piece{csvClosurePiece(s.ClosedByOther), csvVisibilityPage(s.CSVVisibility)}, s.VisibilityURL
	case s.Link != "":
		end, address = []piece{pageForms(s.Link, "Puoi vedere i dati qui: ")}, s.Link
	case s.Passing && done:
		end = []piece{says(csvAdviceRank(s), csvLinkMissing, "Per il link, chiedimi più tardi di rileggere la pratica.")}
	}
	if d == nil {
		if s.OpenDataOff && done && address != "" {
			begin = append(begin, says(rankMore, openDataOff))
		}
		next["userMessage"], _ = compose(room, slices.Concat(begin, rows, end)...)
	}
	if told, _ := next["userMessage"].(string); !strings.Contains(told, address) {
		slog.Warn("CSV_PUBLISHED_LINK_LOST", "cause", "MESSAGE_TOO_LONG")
	}
}

// csvIntro divides the message that the summary completes. Before the end of
// the work the message says what to do next, and nothing replaces it.
func csvIntro(msg string, done bool, s analysis.CSVSummary) []piece {
	if !done {
		return []piece{says(rankPage, msg)}
	}
	var after []piece
	if start, ok := strings.CutSuffix(msg, csvLinksAdvice); ok {
		msg = start
		if s.VisibilityURL == "" && s.OpenData == nil && s.Outcome == nil {
			after = append(after, says(rankLeast, csvLinksAdvice))
		}
	}
	for _, advice := range [][2]string{{csvReloadAdvice, "Non ricaricare il file corretto."}, {csvAdviceUpdate, "Se lo ricarichi, scegli di aggiornarlo."}, {csvAskLater, "Per il riepilogo di internet, chiedimi più tardi di rileggere la pratica."}} {
		if start, ok := strings.CutSuffix(msg, advice[0]); ok {
			msg, after = start, append(after, says(csvAdviceRank(s), advice[0], advice[1]))
		}
	}
	intro, brief := piece{rank: rankIntro}, []string{publishedBrief, "Dati in ouf."}
	if c := s.VersionCounts; c != nil {
		brief = nil
		if c.HeldRows > 0 {
			msg = strings.Replace(msg, heldReceipt(c.HeldRows), ".", 1)
		}
	}
	if held := heldReceiptText.FindString(msg); held != "" {
		if o := s.Outcome; o != nil && o.Held > 0 && o.Entered > 0 {
			// The rows of the file are told below, with the reason of each.
			msg = strings.Replace(msg, held, ".", 1)
		} else {
			intro.rank = rankRows
			brief = []string{strings.TrimSuffix(publishedBrief, ".") + held, strings.TrimPrefix(held, "; ")}
		}
	}
	add := func(form string) {
		if n := len(intro.forms); n == 0 || runes(form) < runes(intro.forms[n-1]) {
			intro.forms = append(intro.forms, form)
		}
	}
	add(msg)
	if n := strings.Index(msg, csvReadable); n >= 0 {
		// How much this person can read is a number: fewer words still tell it.
		add(msg[n:])
		add("Puoi leggere " + msg[n+len(csvReadable):])
	} else if links, ok := strings.CutPrefix(msg, csvLinksPlace); ok {
		add(links)
	}
	if len(intro.forms) > 1 {
		if intro.rank == rankIntro {
			intro.full = len(intro.forms)
		}
	}
	for _, form := range brief {
		add(form)
	}
	return append([]piece{intro}, after...)
}

var heldReceiptText = regexp.MustCompile(`; (1 riga è|\d+ righe sono) in attesa di correzione\.`)

func heldReceipt(n int64) string {
	if n == 1 {
		return "; 1 riga è in attesa di correzione."
	}
	return fmt.Sprintf("; %d righe sono in attesa di correzione.", n)
}

// The owner counts among the rows left out by a rule also those that never
// entered ouf. The message already tells them as held: take them away only
// when all the counts of this same load agree.
func loadedRows(d analysis.CSVOpenData, o *analysis.CSVOutcome) analysis.CSVOpenData {
	if o == nil || o.Held < 1 || d.ExcludedByPerson == nil || d.ExcludedByRule == nil || d.ToDecide == nil || *d.ExcludedByRule < o.Held {
		return d
	}
	outside := []int64{*d.ExcludedByPerson, *d.ExcludedByRule, *d.ToDecide}
	left := o.Entered + o.Held - d.Rows // Subtract: a sum of counts could overflow.
	for _, n := range outside {
		left -= n
	}
	if o.Entered > 0 && left == 0 {
		rule := *d.ExcludedByRule - o.Held
		d.ExcludedByRule = &rule
	}
	return d
}

// Only the local installation setting establishes this state.
const openDataOff = "La pubblicazione su internet non è attiva in questa installazione."

// internetPieces tells what the public file has, and ends with its page.
func internetPieces(d analysis.CSVOpenData, offered bool) []piece {
	page := pageForms(d.ReviewURL, "Gestione dati aperti: ")
	switch d.Status {
	case "OFF":
		if !offered {
			page = pageForms(d.ReviewURL, "I dati sono in ouf. Se vuoi, puoi anche pubblicarli su internet: ", "Se vuoi, puoi pubblicarli su internet: ")
		}
		return []piece{page}
	case "STOPPED":
		return []piece{says(rankInternet, "Il file non è più su internet."), page}
	case "ACTIVE", "HELD":
	default:
		return []piece{page}
	}
	var out []piece
	if d.URL != "" {
		file, unit := internetFile(d), countedRows(d.Rows, "riga", "righe")
		if unit == "" {
			unit = "0 righe"
		}
		out = append(out, piece{rankPublic, []string{file, "Su internet, " + unit + ": " + d.URL + ".", "Su internet: " + d.URL + ".", strings.Replace(file, ": "+d.URL, "", 1)}, 3})
	}
	rows := pageForms(d.ReviewURL, "Vedi le righe: ")
	if d.Status == "ACTIVE" {
		if d.URL != "" && d.ExcludedByPerson != nil && d.ExcludedByRule != nil && d.ToDecide != nil {
			if outside := outsideRows(*d.ExcludedByPerson, *d.ExcludedByRule, *d.ToDecide); len(outside.forms) > 0 {
				out, page = append(out, outside), rows
			}
			return append(out, says(rankLeast, "Si aggiorna da solo."), page)
		}
		if d.URL == "" && d.ExcludedByPerson == nil && d.ToDecide == nil {
			return []piece{page}
		}
	} else if d.URL != "" {
		out = append(out, says(rankInternet, "Gli aggiornamenti sono sospesi.", "Aggiornamenti sospesi."))
	}
	if n := d.ExcludedByPerson; n != nil {
		out = append(out, says(rankInternet, fmt.Sprintf("Escluse per scelta di una persona: %d.", *n), fmt.Sprintf("%d per scelta.", *n)))
	}
	if n := d.ToDecide; n != nil {
		out = append(out, says(rankInternet, fmt.Sprintf("In attesa di una decisione: %d.", *n), fmt.Sprintf("%d da decidere.", *n)))
	}
	return append(out, says(rankInternet, "Il conteggio completo non è ancora disponibile.", "Conteggio parziale."), rows)
}

func internetFile(d analysis.CSVOpenData) string {
	unit := "righe"
	if d.Rows == 1 {
		unit = "riga"
	}
	return fmt.Sprintf("Il file è su internet con %d %s: %s.", d.Rows, unit, d.URL)
}

func outsideRows(person, rule, pending int64) piece {
	var long, short []string
	var last int64
	for _, item := range []struct {
		n             int64
		reason, brief string
	}{{person, "per scelta di una persona", "per scelta"}, {rule, "per le regole del file", "per regola"}, {pending, "in attesa di una decisione", "da decidere"}} {
		if item.n > 0 {
			last = item.n
			long = append(long, fmt.Sprintf("%d %s", item.n, item.reason))
			short = append(short, fmt.Sprintf("%d %s", item.n, item.brief))
		}
	}
	brief := "Fuori: " + strings.Join(short, ", ") + "."
	switch end := len(long) - 1; {
	case end < 0:
		return piece{}
	case end > 0:
		return says(rankInternet, "Restano fuori "+strings.Join(long[:end], ", ")+" e "+long[end]+".", brief)
	case last == 1:
		return says(rankInternet, "Resta fuori 1 riga "+strings.TrimPrefix(long[0], "1 ")+".", brief)
	}
	reason := strings.TrimPrefix(long[0], fmt.Sprint(last, " "))
	return says(rankInternet, fmt.Sprintf("Restano fuori %d righe %s.", last, reason), brief)
}

func heldPiece(reasons []analysis.HeldReason) piece {
	detail := heldDetail(reasons)
	if detail == "" {
		return piece{}
	}
	return says(rankColumns, "Righe ferme"+detail+".")
}

func heldDetail(reasons []analysis.HeldReason) string {
	var parts []string
	for _, r := range reasons {
		label := r.Label()
		if label != "" {
			parts = append(parts, fmt.Sprintf("%d %s", r.Count, label))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

func restrictedColumns(v analysis.CSVVisibility) piece {
	if len(v.RestrictedNames) == 0 {
		return piece{}
	}
	names := csvColumnNames(shortNames(v.RestrictedNames, 40), 8)
	return piece{rank: rankVersion, full: 1, forms: []string{"Riservate: " + names + ". Puoi renderle pubbliche dalla pagina dei dati.",
		fmt.Sprintf("Colonne riservate: %d. Puoi renderle pubbliche dalla pagina dei dati.", len(v.RestrictedNames))}}
}

func columnSummary(v analysis.CSVVisibility) piece {
	count := csvPublicColumns(v.PublicColumns)
	parts := []string{}
	if count != "" {
		parts = append(parts, count)
	}
	for _, g := range []struct {
		label string
		names []string
	}{{"Pubbliche", v.PublicNames}, {"Escluse", v.ExcludedNames}} {
		if len(g.names) > 0 {
			parts = append(parts, g.label+": "+csvColumnNames(shortNames(g.names, 40), 8)+".")
		}
	}
	full := strings.Join(parts, " ")
	if full == count || count == "" {
		return says(rankColumns, full)
	}
	// Excluded names alone say nothing about how many columns are public.
	if len(v.PublicNames) == 0 {
		return piece{rank: rankCells, full: 1, forms: []string{full, count}}
	}
	return piece{rank: rankCells, full: 2, forms: []string{full, strings.Join(parts[1:], " "), count}}
}
func csvLoadMessage(d *orchestration.LoadDecision) string {
	if d == nil {
		return "La pubblicazione è visibile. L’esito delle colonne non è disponibile."
	}
	msg := "La pubblicazione è visibile."
	if d.HasAnomalies || d.HasUnreadable || d.HasExcluded || d.HasBlocks || d.HasPending != nil && *d.HasPending {
		msg += " Controlla le segnalazioni di caricamento nella scheda THS."
	}
	if d.HasPending == nil {
		msg += " Le decisioni pendenti non sono note."
	}
	return msg
}

// A direct read may have a terminal public receipt without a model binding.
// It describes that read only and cannot advance a local model revision.
func (e Engine) PublicPractice(input, obs, next Object) Object {
	step, _ := obs["next"].(Object)
	if step["contract"] != Contract && obs["challengeStatus"] != "EXPIRED" {
		return next
	}
	for _, key := range []string{"sourceId", "onboardingVersionId", "analysisId"} {
		if obs[key] != nil && input[key] != nil && obs[key] != input[key] {
			return ManualBlock("OWNER_STATE_UNKNOWN", "Rileggi la pratica richiesta prima di continuare.", "AGENT")
		}
	}
	if step["action"] == "WAIT_FOR_HUMAN" && next["action"] == "WAIT_FOR_HUMAN" && obs["rowOutcome"] != nil {
		raw, _ := json.Marshal(obs["rowOutcome"])
		if d := orchestration.PublicRows(raw, analysis.CSVMaxColumns); d != nil && (d.Status == "PARTIAL" || d.LinksNotice() != "") {
			rows := "Controlla la proposta nella scheda THS."
			if d.Status == "PARTIAL" {
				rows = "Alcune righe sono in quarantena. Controlla i motivi e le eventuali copie nella scheda THS."
			}
			setWaitMessage(next, need(rows), need(d.LinksNotice()))
		}
	}
	if step["action"] == "DONE" && step["outcome"] == "SUCCEEDED" {
		switch {
		case obs["state"] == "VISIBLE" && obs["workflowState"] == "ACTIVE" && obs["reasonCode"] == "PUBLICATION_ACTIVE" && step["reasonCode"] == "CSV_VISIBLE":
			pub, _ := obs["publicationRef"].(string)
			typ, _ := obs["canonicalType"].(string)
			if !analysis.CSVPublicationRef(pub) || typ == "" {
				return next
			}
			raw, _ := json.Marshal(obs["loadOutcome"])
			return apiDone("CSV_VISIBLE", csvLoadMessage(orchestration.PublicLoad(raw, analysis.CSVMaxColumns)), "SUCCEEDED")
		case obs["state"] == "PINNED" && obs["workflowState"] == "DRAFT" && step["reasonCode"] == "ROW_MODEL_RECORDED" && input["analysisId"] == nil:
			return apiDone("ROW_MODEL_RECORDED", "Pratica aperta. Riprendi l’analisi del file per preparare la proposta.", "SUCCEEDED")
		}
	}
	if (obs["challengeStatus"] == "EXPIRED" || obs["challengeStatus"] == "CREATED" && obs["challengeExpired"] == true) && obs["state"] == "IN_REVIEW" {
		expires, _ := obs["expiresAt"].(string)
		expiry, err := time.Parse(time.RFC3339Nano, expires)
		const tool = "source.onboarding.review.prepare"
		args, _ := step["arguments"].(Object)
		id, _ := args["analysisId"].(string)
		key, _ := args["commandKey"].(string)
		actions, _ := obs["allowedActions"].([]any)
		ref, _ := args["unitProfileRef"].(Object)
		raw, _ := json.Marshal(ref)
		var unit analysis.UnitProfileRef
		if err == nil && !e.clock().Add(ownerClockSlack).Before(expiry) && obs["humanReviewPending"] != true && (obs["analysisId"] == nil || obs["analysisId"] == id) &&
			step["contract"] == Contract && step["action"] == "CALL_TOOL" && step["tool"] == tool && step["reasonCode"] == "PREPARE_SOURCE_REVIEW" && obs["challengeExpired"] == true && obs["challengeRenewable"] == true && len(actions) == 1 && actions[0] == "RENEW_REVIEW" &&
			len(args) == 6 && len(ref) == 4 && json.Unmarshal(raw, &unit) == nil && unit.Valid() && unit.UnitRef == "table:0" && analysis.ValidateID(id) == nil && (input["analysisId"] == nil || input["analysisId"] == id) && analysis.CanonicalUUID(key) &&
			args["sourceId"] == obs["sourceId"] && args["onboardingVersionId"] == obs["onboardingVersionId"] && args["expectedVersion"] == obs["lockVersion"] && e.Valid != nil && e.Valid(tool, args) {
			// ExpiresAt belongs to the old card, not to the renewal command.
			bounds := maps.Clone(obs)
			delete(bounds, "expiresAt")
			n := e.ownerCall("PREPARE_SOURCE_REVIEW", tool, args, bounds)
			if n["action"] == "CALL_TOOL" {
				n["userMessage"] = "La scheda è scaduta. Richiedo una nuova scheda per la stessa proposta."
			}
			return n
		}
		return ManualBlock("CHALLENGE_EXPIRED", "La scheda è scaduta. Rileggi la pratica per verificare se il rinnovo è disponibile.", "AGENT")
	}
	return next
}
