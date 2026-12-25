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

const csvLinksAdvice = " Per rendere pubblici quelli riservati, avvia una nuova pubblicazione e sceglili nella scheda di approvazione."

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
	}{{"Righe escluse", o.Excluded}, {"Celle illeggibili lasciate vuote", o.Unreadable}, {"Valori dubbi al caricamento", o.Pending}} {
		if part.count > 0 {
			fmt.Fprintf(&msg, " %s: %d.", part.label, part.count)
		}
	}
	counts := msg.String()
	if o.Unreadable == 0 || len(o.Columns) == 0 {
		return counts
	}
	var names strings.Builder
	for n, c := range o.Columns {
		if n > 0 {
			names.WriteString(", ")
		}
		name := []rune(c.Name)
		if len(name) > 40 {
			name = append(name[:39:39], '…')
		}
		fmt.Fprintf(&names, "«%s» %d", string(name), c.Cells)
	}
	told := fmt.Sprintf("Celle illeggibili lasciate vuote: %d", o.Unreadable)
	if named := strings.Replace(counts, told, told+" ("+names.String()+")", 1); utf8.RuneCountInString(named) <= space {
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
		AddCSVOutcome(done, state.Outcome, state.Link)
		AddPublishedDataLink(done, practice, state.Link)
		return done
	case state.Stop != "":
		return e.csvOwnerStop(id, state.Stop)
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
	return next
}
