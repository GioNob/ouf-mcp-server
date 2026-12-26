package nextstep

import (
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// csvHeldReview adds the rows left out to the invitation to decide. With a very
// long link they give way: the decision and its link come first.
func csvHeldReview(next Object, rows analysis.CSVReviewRows) {
	if rows.HeldRows <= 0 || rows.HeldRows > rows.RowCount || next["action"] != "WAIT_FOR_HUMAN" {
		return
	}
	human, _ := next["human"].(Object)
	link, _ := human["reviewUrl"].(string)
	held := csvHeldRows(rows) + " Le trovi raccolte per motivo nella pagina di approvazione."
	if rows.HeldRows == 1 {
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
		next["userMessage"] = fitMessage(messageMax, need(invite), extra(held))
		return
	}
	setWaitMessage(next, need(invite), extra(held))
}

// csvHeldRows tells the two counts of the owner. The rows that are not held can
// still be left out by the plan or by the person, so they are a maximum.
func csvHeldRows(rows analysis.CSVReviewRows) string {
	held, enter := fmt.Sprintf("%d righe su %d restano in quarantena", rows.HeldRows, rows.RowCount), ""
	if rows.HeldRows == 1 {
		held = fmt.Sprintf("1 riga su %d resta in quarantena", rows.RowCount)
	}
	switch left := rows.RowCount - rows.HeldRows; {
	case left == 1:
		enter = ", al massimo 1 entra"
	case left > 1:
		enter = fmt.Sprintf(", al massimo %d entrano", left)
	}
	return held + enter + "."
}

func csvAllHeld(link string) Object {
	const msg = "Nessuna riga può entrare, quindi non è stato pubblicato nulla. Guarda il motivo di ogni riga, correggi il file alla fonte e caricalo di nuovo."
	detail := " I motivi sono qui: " + link
	if link == "" || reviewLinkFault(link) != "" || runes(msg+detail) > csvMessageMax {
		detail = " Trovi i motivi nella pagina di approvazione della pratica."
	}
	return ManualBlock(analysis.CSVAllRowsQuarantined, msg+detail, "HUMAN_THS")
}

const csvLinksAdvice = " Puoi cambiare quali collegamenti restano riservati in «I tuoi dati pubblicati»."

const (
	csvMessageMax         = messageMax
	publishedDataSentence = " Puoi vedere i dati qui: "
)

// csvOutcomeMessage tells only what is missing from the published data. The
// names of the columns are told when they fit in the space that is left.
// The counts are those of the end of the load and never change: the doubts that
// are still open are told by source.values.doubts.read.
func csvOutcomeMessage(o *analysis.CSVOutcome, space int) string {
	if o == nil {
		return ""
	}
	var msg strings.Builder
	for _, part := range []struct {
		label string
		count int64
	}{{"Righe in quarantena", o.Held}, {"Righe escluse", o.Excluded}, {"Celle illeggibili lasciate vuote", o.Unreadable}, {"Valori dubbi al caricamento", o.Pending}} {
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
	case state.Published:
		if !publishedDataLink(practice, state.Link) {
			return next
		}
		done := apiDone("CSV_VISIBLE", "Il caricamento è concluso e i dati sono pubblicati.", "SUCCEEDED")
		v := state.Visibility
		v.Link = state.Link
		AddCSVSummary(done, practice, analysis.CSVSummary{CSVVisibility: v, Outcome: state.Outcome})
		return done
	case state.Stop == analysis.CSVAllRowsQuarantined:
		return csvAllHeld(state.Link)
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

// Reserve space for the whole URL and the current count before adding detail.
func AddCSVSummary(next Object, practice string, s analysis.CSVSummary) {
	msg, _ := next["userMessage"].(string)
	msg += csvPublicColumns(s.PublicColumns)
	next["userMessage"] = msg
	msg = strings.Replace(msg, csvLinksAdvice, "", 1)
	var end string
	if d := s.OpenData; d != nil && next["action"] == "DONE" && publishedDataLink(practice, d.ReviewURL) {
		if !s.ClosedByOther.IsZero() {
			msg += " " + csvClosure(s.ClosedByOther)
		}
		end = " " + openDataMessage(*d, s.Offered)
		if runes(msg+end) > csvMessageMax && d.Status == "ACTIVE" && d.ToDecide == 0 {
			end = strings.Replace(end, ": "+d.URL+". Si aggiorna", ". Si aggiorna", 1)
		}
		if runes(msg+end) > csvMessageMax {
			// Keep the management page intact even with a long public URL.
			end = " Gestione dati aperti: " + d.ReviewURL
		}
	} else if publishedDataLink(practice, s.VisibilityURL) {
		end = " " + csvVisibilityAdvice(s.CSVVisibility)
	} else {
		AddCSVOutcome(next, s.Outcome, s.Link)
		AddPublishedDataLink(next, practice, s.Link)
		return
	}
	space := csvMessageMax - runes(msg+end)
	if space < 0 {
		return
	}
	detail := csvOutcomeMessage(s.Outcome, space)
	if runes(detail) > space {
		detail = ""
	}
	next["userMessage"] = msg + detail + end
}

func openDataMessage(d analysis.CSVOpenData, offered bool) string {
	page := "Gestione dati aperti: " + d.ReviewURL
	switch d.Status {
	case "OFF":
		if !offered {
			return "I dati sono in ouf. Se vuoi, puoi anche pubblicarli su internet: " + d.ReviewURL
		}
	case "ACTIVE":
		if d.ToDecide == 1 {
			return "1 riga aspetta una tua scelta prima di uscire: " + d.ReviewURL
		}
		if d.ToDecide > 1 {
			return fmt.Sprintf("%d righe aspettano una tua scelta prima di uscire: %s", d.ToDecide, d.ReviewURL)
		}
		if d.URL == "" {
			return page // The file is being prepared: it is not on the internet.
		}
		unit := "righe"
		if d.Rows == 1 {
			unit = "riga"
		}
		return fmt.Sprintf("Il file è su internet con %d %s: %s. Si aggiorna da solo. %s", d.Rows, unit, d.URL, page)
	case "HELD":
		if d.URL == "" {
			return page
		}
		return "Il file su internet è fermo all'ultima versione buona. Per farlo ripartire: " + d.ReviewURL
	case "STOPPED":
		return "Il file non è più su internet. " + page
	}
	return page
}
