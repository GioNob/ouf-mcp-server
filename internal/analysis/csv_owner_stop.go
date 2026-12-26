package analysis

import (
	"encoding/json"
	"slices"
	"strings"
)

// A held practice either waits or has stopped, and only the owner knows which.
//
//	next POLL -------------> HELD, OwnerWait: goes on by itself, with a growing wait
//	next BLOCKED ----------> HELD, ExecutionStop: a stop from the first read
//	stop, owner resumes ---> the state that the next read finds
//
// A stop spends no attempt and has no clock: nobody polls it, and a read that
// a person asks for always reaches the owner.

// csvStopUnnamed is a declared stop whose reason has no name here.
const csvStopUnnamed = "CSV_BLOCKED"

// OwnerStopped reports a held practice that does not go on by itself.
func (r CSVRevision) OwnerStopped() bool {
	return r.State == "HELD" && len(r.Reasons) == 0 && r.ExecutionStop != ""
}

func (r *CSVRevision) observeHold(raw json.RawMessage, message string) {
	r.ExecutionStop, r.OwnerCause = csvExecutionReason(raw, message), ""
	var step struct{ Action, UserMessage string }
	if json.Unmarshal(raw, &step) != nil {
		return
	}
	switch step.Action {
	case "BLOCKED":
		if r.ExecutionStop == "" {
			r.ExecutionStop = csvStopUnnamed
		}
	case "POLL":
		// The hold lasts as long as its cause: only the mandate ends it.
		r.OwnerWait, r.ServiceWait = true, true
		if message == "" {
			message = step.UserMessage
		}
		r.OwnerCause = csvWaitCause(message)
	}
}

// endedUntold reports a practice whose publication, or whose authorization, was
// withdrawn. The owner then tells nothing of the analysis, not even the plan
// that the person changed on the card, so there is no plan to compare: the
// reply only stops the practice. Any other reply still has to match.
func (r CSVRevision) endedUntold(state string, told ...json.RawMessage) bool {
	return r.MeaningOffers != nil && (state == "HELD" || state == "REJECTED") &&
		!slices.ContainsFunc(told, func(raw json.RawMessage) bool { return raw != nil })
}

// csvWaitCause recognizes the fixed phrases of the owner. The text itself is
// never saved or forwarded.
func csvWaitCause(message string) string {
	if strings.HasPrefix(message, "Ritiro in corso.") {
		return "WITHDRAWAL"
	}
	rest, ok := strings.CutPrefix(message, "Un servizio è temporaneamente indisponibile. Il controllo riprenderà automaticamente.")
	if !ok {
		return ""
	}
	for phrase, cause := range map[string]string{
		" La base dati non risponde.":                     "DATABASE",
		" Il permesso per questo passaggio non è attivo.": "ACCESS",
		" Manca ancora una conferma.":                     "PENDING",
		" Il collegamento tra i servizi è in verifica.":   "CONFIGURATION",
	} {
		if strings.HasPrefix(rest, phrase) {
			return cause
		}
	}
	return "SERVICE"
}
