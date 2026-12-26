package nextstep

import (
	"fmt"
	"strings"
	"testing"
)

func TestAPIQuarantineMessages(t *testing.T) {
	e := Engine{Valid: func(string, Object) bool { return true }}
	const one = " 1 riga è in quarantena perché contiene errori. Se quell’oggetto era già pubblicato, resta visibile la sua ultima versione valida. Quando la fonte la manderà corretta entrerà da sola."
	const two = " 2 righe sono in quarantena perché contengono errori. Se quegli oggetti erano già pubblicati, resta visibile la loro ultima versione valida. Quando la fonte le manderà corrette entreranno da sole."
	const brief = " 2 righe sono in quarantena perché contengono errori: resta visibile l’ultima versione valida e, quando la fonte le corregge, entrano da sole."
	const caution = " Per prudenza restano visibili anche gli oggetti che oggi non sono arrivati: alcuni potrebbero non esistere più."
	for state, base := range map[string]string{"TIME_ZERO_COMPLETE": "Prosegui con la capability indicata.", "DELTA_COMPLETE": "L’acquisizione periodica ha un esito definitivo."} {
		for _, c := range []struct {
			q, u  any
			extra string
		}{
			{1.0, 0.0, one}, {2.0, 0.0, two}, {2.0, 1.0, two + " Di 1 riga non si capisce a quale oggetto si riferisce." + caution},
			{2.0, 2.0, two + " Di 2 righe non si capisce a quali oggetti si riferiscono." + caution},
			{0.0, 0.0, ""}, {1.0, 2.0, ""}, {1.0, nil, ""}, {nil, nil, ""}, {2.0, "1", ""},
		} {
			obs := Object{"schema": apiConversation, "state": state, "sourceId": "s", "publicationRef": "p", "runId": "r", "positionConfirmed": true, "udpHandoffConfirmed": true, "definitive": true, "quarantinedRows": c.q, "unidentifiedRows": c.u, "message": "private"}
			if runes(base+c.extra) > messageMax {
				c.extra = strings.Replace(c.extra, two, brief, 1)
			}
			if got := e.apiConversationResult("ouf.ingestion.status", nil, obs)["userMessage"]; got != base+c.extra {
				t.Errorf("%s %v/%v: %v", state, c.q, c.u, got)
			}
		}
	}
}

// The person reads both numbers after the last check of the length.
func TestAPIQuarantineNumbersAreNeverCut(t *testing.T) {
	e := Engine{Valid: func(string, Object) bool { return true }}
	for state := range map[string]bool{"TIME_ZERO_COMPLETE": true, "DELTA_COMPLETE": true} {
		for _, c := range [][2]int64{{1, 1}, {2, 1}, {2, 2}, {12345, 4321}, {1<<53 - 1, 1<<53 - 2}} {
			next := e.apiConversationResult("ouf.ingestion.status", nil, Object{"schema": apiConversation, "state": state, "sourceId": "s", "publicationRef": "p", "runId": "r", "positionConfirmed": true, "udpHandoffConfirmed": true, "definitive": true, "quarantinedRows": c[0], "unidentifiedRows": c[1]})
			before := next["userMessage"].(string)
			FitMessages(next)
			msg := next["userMessage"].(string)
			if msg != before || runes(msg) > messageMax || !strings.Contains(msg, fmt.Sprintf("%d rig", c[0])) || !strings.Contains(msg, fmt.Sprintf("i %d rig", c[1])) || !strings.Contains(msg, "potrebbero non esistere più") {
				t.Errorf("%s %v, %d: %s", state, c, runes(before), msg)
			}
		}
	}
}
