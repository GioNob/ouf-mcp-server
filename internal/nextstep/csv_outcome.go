package nextstep

import (
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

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

// csvHeldRows tells the counts of the card. The rows that are not held can still
// be left out for other reasons: how many enter is told only when the owner
// says it, and never worked out from the others.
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

func csvAllHeld(practice, link string) Object {
	const msg = "Nessuna riga può entrare, quindi non è stato pubblicato nulla. Guarda il motivo di ogni riga, correggi il file alla fonte e caricalo di nuovo."
	detail := " I motivi sono qui: " + link
	if !analysis.CSVReasonsLink(practice, link) || runes(msg+detail) > csvMessageMax {
		detail = " Trovi i motivi nella pagina di approvazione della pratica."
	}
	return ManualBlock(analysis.CSVAllRowsQuarantined, msg+detail, "HUMAN_THS")
}

const csvLinksAdvice = " Puoi cambiare quali collegamenti restano riservati in «I tuoi dati pubblicati»."

const (
	csvReloadAdvice       = " Non ricaricare il file corretto: i dati comparirebbero due volte."
	csvMessageMax         = messageMax
	publishedDataSentence = " Puoi vedere i dati qui: "
)

func csvRowsTold(o analysis.CSVOutcome) string {
	parts := []string{}
	for _, part := range []struct {
		count     int64
		one, many string
	}{{o.Entered, "caricata", "caricate"}, {o.Held, "ferma", "ferme"},
		{o.Copies, "copia identica di una riga caricata", "copie identiche di righe caricate"},
		{o.NotRecords, "che non è un dato", "che non sono dati"}, {o.Excluded, "esclusa da una regola", "escluse da una regola"}} {
		if part.count == 1 {
			parts = append(parts, "1 "+part.one)
		} else if part.count > 1 {
			parts = append(parts, fmt.Sprintf("%d %s", part.count, part.many))
		}
	}
	return " Righe del file: " + strings.Join(parts, ", ") + "."
}

// csvOutcomeMessage tells only what is missing from the published data. The
// names of the columns are told when they fit in the space that is left.
// The counts are those of the end of the load and never change: the doubts that
// are still open are told by source.values.doubts.read.
func csvOutcomeMessage(o *analysis.CSVOutcome, space int) string {
	if o == nil {
		return ""
	}
	var msg strings.Builder
	held, excluded := o.Held, o.Excluded
	if o.Entered > 0 {
		// The owner says where every row went: one sentence, nothing to guess.
		msg.WriteString(csvRowsTold(*o))
		held, excluded = 0, 0
	}
	left := "Righe escluse"
	if held > 0 {
		left = "Altre righe non caricate" // Not part of the ones above, and nobody said why.
	}
	for _, part := range []struct {
		label string
		count int64
	}{{"Righe in quarantena", held}, {left, excluded}, {"Celle illeggibili lasciate vuote", o.Unreadable}, {"Valori dubbi al caricamento", o.Pending}} {
		if part.count > 0 {
			fmt.Fprintf(&msg, " %s: %d.", part.label, part.count)
		}
	}
	counts := msg.String()
	if o.Unreadable == 0 || len(o.Columns) == 0 {
		return counts
	}
	names := make([]string, len(o.Columns))
	for n, c := range o.Columns {
		names[n] = c.Name
	}
	names = shortNames(names, names, 40)
	for n, c := range o.Columns {
		names[n] = fmt.Sprintf("«%s» %d", names[n], c.Cells)
	}
	told := fmt.Sprintf("Celle illeggibili lasciate vuote: %d", o.Unreadable)
	if named := strings.Replace(counts, told, told+" ("+strings.Join(names, ", ")+")", 1); utf8.RuneCountInString(named) <= space {
		return named
	}
	return counts
}

// AddCSVOutcome completes the message on a finished load. The general advice
// on links gives way to the counts, so that the link to the data still fits.
func AddCSVOutcome(next Object, o *analysis.CSVOutcome, link string) {
	message, ok := next["userMessage"].(string)
	message = strings.Replace(message, csvLinksAdvice, "", 1)
	told := csvOutcomeMessage(o, csvMessageMax-utf8.RuneCountInString(message+publishedDataSentence+link))
	if !ok || told == "" || next["action"] != "DONE" {
		return
	}
	next["userMessage"] = message + told
}

// CSVPracticeNext replaces the step of the generic policy when the owner
// declares how the CSV practice ended, or that its card is waiting. The policy
// would look for an acquisition that a CSV does not have, or close a wait.
func (e Engine) CSVPracticeNext(input, obs Object, state analysis.CSVPracticeState, next Object) Object {
	id, _ := input["analysisId"].(string)
	if analysis.ValidateID(id) != nil {
		id = ""
	}
	practice, _ := obs["onboardingVersionId"].(string)
	switch {
	case state.AwaitSummary:
		wait := CSVSummaryExpired()
		if publishedDataLink(practice, state.Link) {
			// What is known is told now, with the page and the rows.
			wait = apiDone("CSV_VISIBLE", publishedBrief+" Non ho ancora il riepilogo di internet. Per averlo, chiedimi più tardi di rileggere la pratica.", "SUCCEEDED")
			v := state.Visibility
			v.OpenData, v.OpenDataOff, v.VisibilityURL = nil, false, state.Link
			AddCSVSummary(wait, practice, analysis.CSVSummary{CSVVisibility: v, Outcome: state.Outcome, Numbered: state.Numbered})
		}
		if e.summaryBudget() {
			if poll := e.ownerPoll("TRANSIENT_OWNER_WAIT", "source.onboarding.read", input, obs, []string{"REVOKED", "SUPERSEDED", "WITHDRAWN"}); poll["action"] == "POLL" {
				wait = poll
				wait["userMessage"] = "I dati sono pubblicati in ouf. Aspetto il riepilogo internet e riprovo da solo."
			}
		}
		if wait["action"] == "POLL" && publishedDataLink(practice, state.Link) {
			msg := wait["userMessage"].(string) + " Gestione: " + state.Link
			if runes(msg) <= csvMessageMax {
				wait["userMessage"] = msg
			}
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
		return csvAllHeld(practice, state.Link)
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

func AddDuplicatePage(next Object, link string) {
	if link == "" {
		return
	}
	msg := "Questo file è già pubblicato. Per cambiare che cosa è pubblico apri questa pagina: " + link
	if runes(msg) <= csvMessageMax {
		next["userMessage"] = msg
	}
}

func csvVisibilityAdvice(v analysis.CSVVisibility) string {
	if !v.ClosedByOther.IsZero() {
		return csvClosure(v.ClosedByOther) + " Per vedere quali o riaprirle: " + v.VisibilityURL
	}
	return "Per cambiare che cosa è pubblico o ritirare il file, apri questa pagina: " + v.VisibilityURL
}

func csvClosure(at time.Time) string {
	return "Il " + display(at, displayDay) + " un collega autorizzato ha chiuso delle colonne di questo file."
}

func csvPublicColumns(n *int) string {
	switch {
	case n == nil:
		return ""
	case *n == 0:
		return " Nessuna colonna è pubblica."
	case *n == 1:
		return " Una colonna è pubblica."
	}
	return fmt.Sprintf(" Le colonne pubbliche sono %d.", *n)
}

// SummaryRetry travels inside the signed wait, even across a failed UDP search.
type SummaryRetry struct {
	Until    time.Time
	Failures int
	Waiting  bool // This poll was issued for the summary, not the underlying search.
}

// summaryWindow is how long the chat waits for the summary after its first
// failure. The data are already published: later the person can ask again.
const summaryWindow = 15 * time.Minute

// The longest pause of our own, so that the last read falls inside the window.
const summaryLastPause = 3

func (e *Engine) summaryBudget() bool {
	retry := SummaryRetry{Until: e.clock().Add(summaryWindow)}
	if e.Summary != nil {
		retry = *e.Summary
	}
	e.RetryAttempt, e.RetryDeadline = min(retry.Failures, summaryLastPause), retry.Until
	number := retry.Failures
	retry.Failures++
	retry.Waiting = true
	e.Summary = &retry
	return e.readBudget(number)
}

func CSVPublicationRead(tool string, args Object) bool {
	return (tool == "urban.object.search" || tool == "urban.object.related_search") && args["practiceRef"] != nil || tool == "source.onboarding.read" && args["onboardingVersionId"] != nil
}

func (e Engine) readBudget(number int) bool {
	gate := orchestration.DecideAttempt(orchestration.AttemptEvent{Operation: orchestration.Budget, Clock: e.clock, Number: number + 1, Limit: analysis.MaxRetryAttempts, Deadline: e.RetryDeadline, Timeout: RetryWait(e.RetryAttempt)})
	return gate.Action() != orchestration.Stop
}

const csvLinkMissing = " Non ho ancora il link per gestirli. Per averlo, chiedimi più tardi di rileggere la pratica."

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
	if !s.Passing || !e.summaryBudget() || e.Valid == nil || !e.Valid(tool, args) {
		return nil
	}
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

// csvRowsBrief is the same account in fewer words. Every row that was loaded or
// left out stays in it: a count that is missing looks like a lost row.
func csvRowsBrief(o *analysis.CSVOutcome) string {
	if o == nil || o.Entered == 0 {
		return csvOutcomeMessage(o, 0)
	}
	cells := ""
	for _, part := range []string{countedRows(o.Unreadable, "cella illeggibile", "celle illeggibili"), countedRows(o.Pending, "valore dubbio", "valori dubbi")} {
		if part != "" {
			cells += " " + part + "."
		}
	}
	return csvRowsOnly(o) + cells
}

// csvRowsOnly gives up the cells, which the page tells, and never a row.
func csvRowsOnly(o *analysis.CSVOutcome) string {
	if o == nil || o.Entered == 0 {
		return csvOutcomeMessage(o, 0)
	}
	var parts []string
	for _, part := range []struct {
		n         int64
		one, many string
	}{{o.Entered, "caricata", "caricate"}, {o.Held, "ferma", "ferme"}, {o.Copies, "copia identica", "copie identiche"},
		{o.NotRecords, "non è un dato", "non sono dati"}, {o.Excluded, "esclusa", "escluse"}} {
		if told := countedRows(part.n, part.one, part.many); told != "" {
			parts = append(parts, told)
		}
	}
	return " Righe: " + strings.Join(parts, ", ") + "."
}

const publishedBrief = "I dati sono pubblicati in ouf."

// csvFit chooses what gives way when the message is full. The page and the
// rows of the file always come first. The number of the columns goes first,
// then the advice that was already given, a longer invitation, the answer on
// open data and the longer words for the rows.
func csvFit(msg, end string, s analysis.CSVSummary) string {
	short, off := end, ""
	if s.ClosedByOther.IsZero() {
		short = " Per cambiarli o ritirarli: " + s.VisibilityURL
	}
	if s.OpenDataOff {
		off = openDataOff
	}
	brief := strings.Replace(msg, csvPublicColumns(s.PublicColumns), "", 1)
	start := strings.Replace(brief, csvReloadAdvice, "", 1)
	if rows := csvOutcomeMessage(s.Outcome, 0); rows != "" || off != "" {
		for _, answer := range []string{off, ""} {
			for _, option := range [][2]string{{msg, end}, {msg, short}, {brief, short}, {start, short}} {
				room := csvMessageMax - runes(option[0]+answer+option[1])
				if runes(rows) <= room {
					return option[0] + answer + csvOutcomeMessage(s.Outcome, room) + option[1]
				}
			}
		}
	}
	for _, rows := range []string{csvRowsBrief(s.Outcome), csvRowsOnly(s.Outcome), ""} {
		for _, option := range []string{msg + rows + end, brief + rows + short, start + rows + short, publishedBrief + rows + short} {
			if runes(option) <= csvMessageMax {
				return option
			}
		}
	}
	if runes(short) <= csvMessageMax {
		return strings.TrimSpace(short)
	}
	return ""
}

// Reserve space for the whole URL and the current count before adding detail.
func AddCSVSummary(next Object, practice string, s analysis.CSVSummary) {
	msg, _ := next["userMessage"].(string)
	if s.Numbered {
		msg += csvNumbered
	}
	msg += csvPublicColumns(s.PublicColumns)
	next["userMessage"] = msg
	msg = strings.Replace(msg, csvLinksAdvice, "", 1)
	if o := s.Outcome; o != nil && o.Held > 0 && o.Entered > 0 {
		// The rows of the file are told below, with the reason of each.
		msg = strings.Replace(msg, heldReceipt(o.Held), ".", 1)
		next["userMessage"] = msg
	}
	if d := s.OpenData; d != nil && next["action"] == "DONE" && publishedDataLink(practice, d.ReviewURL) {
		if !s.ClosedByOther.IsZero() {
			msg += " " + csvClosure(s.ClosedByOther)
		}
		next["userMessage"] = internetFit(msg, *d, s)
		return
	}
	if publishedDataLink(practice, s.VisibilityURL) {
		end := " " + csvVisibilityAdvice(s.CSVVisibility)
		if next["action"] == "DONE" {
			if told := csvFit(msg, end, s); told != "" {
				next["userMessage"] = told
				return
			}
		}
		if space := csvMessageMax - runes(msg+end); space >= 0 {
			next["userMessage"] = msg + end
			return
		}
		// The address alone may still fit.
		AddPublishedDataLink(next, practice, s.VisibilityURL)
		return
	}
	if s.OpenDataOff && next["action"] == "DONE" && publishedDataLink(practice, s.Link) &&
		runes(msg+openDataOff+csvOutcomeMessage(s.Outcome, 0)+publishedDataSentence+s.Link) <= csvMessageMax {
		next["userMessage"] = msg + openDataOff
	}
	if s.Numbered && publishedDataLink(practice, s.Link) {
		// The rows and the page come before who numbers them.
		if msg, _ := next["userMessage"].(string); runes(msg+csvOutcomeMessage(s.Outcome, 0)+publishedDataSentence+s.Link) > csvMessageMax {
			next["userMessage"] = strings.Replace(msg, csvNumbered, "", 1)
		}
	}
	if told := csvLinkFit(next, msg, practice, s); told != "" {
		next["userMessage"] = told
		return
	}
	AddCSVOutcome(next, s.Outcome, s.Link)
	AddPublishedDataLink(next, practice, s.Link)
	if msg, _ := next["userMessage"].(string); s.Passing && next["action"] == "DONE" {
		if runes(msg+csvLinkMissing) > csvMessageMax {
			msg = publishedBrief + csvRowsBrief(s.Outcome)
		}
		next["userMessage"] = msg + csvLinkMissing
	}
}

// csvLinkFit is for a page that is only a link. When the whole account and the
// link do not fit, the words become fewer: the link and every count stay.
func csvLinkFit(next Object, msg, practice string, s analysis.CSVSummary) string {
	if s.Outcome == nil || next["action"] != "DONE" || !publishedDataLink(practice, s.Link) {
		return ""
	}
	whole, _ := next["userMessage"].(string)
	end := publishedDataSentence + s.Link
	if runes(whole+csvOutcomeMessage(s.Outcome, 0)+end) <= csvMessageMax {
		return ""
	}
	brief := strings.Replace(msg, csvPublicColumns(s.PublicColumns), "", 1)
	start := strings.Replace(brief, csvReloadAdvice, "", 1)
	for _, rows := range []string{csvOutcomeMessage(s.Outcome, 0), csvRowsBrief(s.Outcome), csvRowsOnly(s.Outcome)} {
		for _, intro := range []string{msg, brief, start, publishedBrief} {
			if told := intro + rows + end; runes(told) <= csvMessageMax {
				return told
			}
		}
	}
	return ""
}

func heldReceipt(n int64) string {
	if n == 1 {
		return "; 1 riga è in attesa di correzione."
	}
	return fmt.Sprintf("; %d righe sono in attesa di correzione.", n)
}

// Build complete candidates. Only candidates that actually include the load
// counts may subtract held rows from the owner's rule count.
func internetFit(msg string, d analysis.CSVOpenData, s analysis.CSVSummary) string {
	brief := strings.Replace(msg, csvPublicColumns(s.PublicColumns), "", 1)
	start := strings.Replace(brief, csvReloadAdvice, "", 1)
	for _, form := range []func(*analysis.CSVOutcome) string{func(o *analysis.CSVOutcome) string { return csvOutcomeMessage(o, 0) }, csvRowsBrief, csvRowsOnly, nil} {
		outcome, rows, full := s.Outcome, "", form != nil
		if full {
			rows = form(outcome)
		} else {
			outcome = nil
		}
		data := loadedRows(d, outcome)
		end := " " + openDataMessage(data, s.Offered)
		short := strings.Replace(end, internetUpdates, "", 1)
		compact := shortInternet(data, short)
		options := [][2]string{{msg, end}, {brief, end}, {brief, short}, {start, short}, {start, compact}, {publishedBrief, compact}}
		if !full && s.Outcome != nil {
			options = options[len(options)-2:]
		}
		for _, pair := range options {
			if space := csvMessageMax - runes(pair[0]+pair[1]); runes(rows) <= space {
				if named := csvOutcomeMessage(outcome, space); len(named) > len(rows) && runes(named) <= space {
					rows = named // The names of the columns, when there is room.
				}
				return pair[0] + rows + pair[1]
			}
		}
	}
	// Keep both addresses even when the introduction itself is too long.
	end := " " + openDataMessage(d, s.Offered)
	if d.URL != "" {
		compact := shortInternet(d, strings.Replace(end, internetUpdates, "", 1))
		for _, candidate := range []string{"Dati in ouf." + compact, d.URL + " " + d.ReviewURL, start + strings.Replace(end, ": "+d.URL, "", 1)} {
			if runes(candidate) <= csvMessageMax {
				return candidate
			}
		}
	}
	for _, candidate := range []string{strings.TrimSpace(end), "Gestione dati aperti: " + d.ReviewURL, d.ReviewURL} {
		if runes(candidate) <= csvMessageMax {
			return candidate
		}
	}
	return "I dati sono in ouf. Apri la pagina dei dati pubblicati per gestirli."
}

func shortInternet(d analysis.CSVOpenData, short string) string {
	if d.Status == "ACTIVE" && d.ExcludedByPerson != nil && d.ExcludedByRule != nil && d.ToDecide != nil {
		person, rule, pending := *d.ExcludedByPerson, *d.ExcludedByRule, *d.ToDecide
		var reasons []string
		for _, item := range []struct {
			n      int64
			reason string
		}{{person, "per scelta"}, {rule, "per regola"}, {pending, "da decidere"}} {
			if item.n > 0 {
				reasons = append(reasons, fmt.Sprintf("%d %s", item.n, item.reason))
			}
		}
		if len(reasons) > 0 {
			return strings.Replace(short, outsideRows(person, rule, pending), " Fuori: "+strings.Join(reasons, ", ")+".", 1)
		}
	} else if d.URL != "" {
		msg := " " + internetFile(d)
		if d.Status == "HELD" {
			msg += " Aggiornamenti sospesi."
		}
		if d.ExcludedByPerson != nil {
			msg += fmt.Sprintf(" %d per scelta.", *d.ExcludedByPerson)
		}
		if d.ToDecide != nil {
			msg += fmt.Sprintf(" %d da decidere.", *d.ToDecide)
		}
		return msg + " Conteggio parziale. Gestione: " + d.ReviewURL
	}
	return short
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

const internetUpdates = " Si aggiorna da solo."

// Only the local installation setting establishes this state.
const openDataOff = " La pubblicazione su internet non è attiva in questa installazione."

func openDataMessage(d analysis.CSVOpenData, offered bool) string {
	page := "Gestione dati aperti: " + d.ReviewURL
	switch d.Status {
	case "OFF":
		if !offered {
			return "I dati sono in ouf. Se vuoi, puoi anche pubblicarli su internet: " + d.ReviewURL
		}
	case "ACTIVE":
		if d.URL != "" && d.ExcludedByPerson != nil && d.ExcludedByRule != nil && d.ToDecide != nil {
			person, rule, pending := *d.ExcludedByPerson, *d.ExcludedByRule, *d.ToDecide
			if outside := outsideRows(person, rule, pending); outside != "" {
				page = "Vedi le righe: " + d.ReviewURL
				return internetFile(d) + outside + internetUpdates + " " + page
			}
			return internetFile(d) + internetUpdates + " " + page
		}
		if d.URL == "" && d.ExcludedByPerson == nil && d.ToDecide == nil {
			return page
		}
		return partialOpenData(d)
	case "HELD":
		return partialOpenData(d)
	case "STOPPED":
		return "Il file non è più su internet. " + page
	}
	return page
}

func internetFile(d analysis.CSVOpenData) string {
	unit := "righe"
	if d.Rows == 1 {
		unit = "riga"
	}
	return fmt.Sprintf("Il file è su internet con %d %s: %s.", d.Rows, unit, d.URL)
}

func outsideRows(person, rule, pending int64) string {
	type group struct {
		n      int64
		reason string
	}
	var outside []group
	for _, item := range []group{{person, "per scelta di una persona"}, {rule, "per le regole del file"}, {pending, "in attesa di una decisione"}} {
		if item.n > 0 {
			outside = append(outside, item)
		}
	}
	switch len(outside) {
	case 0:
		return ""
	case 1:
		item := outside[0]
		if item.n == 1 {
			return " Resta fuori 1 riga " + item.reason + "."
		}
		return fmt.Sprintf(" Restano fuori %d righe %s.", item.n, item.reason)
	}
	var reasons []string
	for _, item := range outside {
		reasons = append(reasons, fmt.Sprintf("%d %s", item.n, item.reason))
	}
	last := len(reasons) - 1
	return " Restano fuori " + strings.Join(reasons[:last], ", ") + " e " + reasons[last] + "."
}

func partialOpenData(d analysis.CSVOpenData) string {
	var msg string
	if d.URL != "" && d.Status == "HELD" {
		msg = internetFile(d) + " Gli aggiornamenti sono sospesi. "
	} else if d.URL != "" {
		msg = internetFile(d) + " "
	}
	if d.ExcludedByPerson != nil {
		msg += fmt.Sprintf("Escluse per scelta di una persona: %d. ", *d.ExcludedByPerson)
	}
	if d.ToDecide != nil {
		msg += fmt.Sprintf("In attesa di una decisione: %d. ", *d.ToDecide)
	}
	return msg + "Il conteggio completo non è ancora disponibile. Vedi le righe: " + d.ReviewURL
}
