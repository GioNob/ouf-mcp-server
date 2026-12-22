package nextstep

import (
	"fmt"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

type updateState int

const (
	updateBlocked updateState = iota
	updateReadNow
	updateReadLater
)

func (e Engine) updateRecovery(input Object, failed bool) (updateState, int, Object) {
	const read = "ouf.operations.updates.read"
	args := Object{"noticeId": input["noticeId"]}
	if e.Valid == nil || !e.Valid(read, args) {
		return updateBlocked, 0, ManualBlock("UPDATE_READ_UNAVAILABLE", "Verifica la disponibilità della scheda e i permessi di lettura.", "OPERATOR")
	}
	var saved orchestration.OwnerObservation
	if e.SavedObservation != nil {
		var err error
		saved, err = e.SavedObservation(orchestration.UpdatePrepare, input)
		if err != nil {
			return updateBlocked, 0, ManualBlock("UPDATE_HISTORY_UNAVAILABLE", "Verifica il registro dei tentativi prima di riprendere.", "OPERATOR")
		}
	}
	o := saved
	if failed {
		o = e.Observed
	}
	switch {
	case o.Status == 409:
		return updateReadNow, 0, nil
	case o.Status >= 400 && o.Status < 500 && !o.UpdateTransient():
		return updateBlocked, 0, ManualBlock("UPDATE_REFUSED", fmt.Sprintf("Onboarding ha rifiutato la preparazione (HTTP %d). Verifica i permessi, la configurazione THS e i dati della scheda.", o.Status), "OPERATOR")
	case o.UpdateTransient():
		if saved.Failures >= orchestration.UpdateAttemptLimit {
			return updateBlocked, 0, ManualBlock("UPDATE_RETRIES_EXHAUSTED", "Tentativi esauriti per questa revisione. Verifica la disponibilità di Onboarding e lo stato della scheda.", "OPERATOR")
		}
		if left := saved.Due.Sub(e.clock()); failed || left > 0 {
			return updateReadLater, int((max(left, 0) + time.Second - 1) / time.Second), nil
		}
	case failed:
		return updateBlocked, 0, ManualBlock("UPDATE_OUTCOME_UNKNOWN", "Verifica su Onboarding l’esito della preparazione.", "OPERATOR")
	}
	return updateReadNow, 0, nil
}
