package nextstep

import "testing"

func TestAPIQuarantineMessages(t *testing.T) {
	e := Engine{Valid: func(string, Object) bool { return true }}
	const one = " 1 riga è in quarantena perché contiene errori. Se quell’oggetto era già pubblicato, resta visibile la sua ultima versione valida. Quando la fonte la manderà corretta entrerà da sola."
	const two = " 2 righe sono in quarantena perché contengono errori. Se quegli oggetti erano già pubblicati, resta visibile la loro ultima versione valida. Quando la fonte le manderà corrette entreranno da sole."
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
			if got := e.apiConversationResult("ouf.ingestion.status", nil, obs)["userMessage"]; got != base+c.extra {
				t.Errorf("%s %v/%v: %v", state, c.q, c.u, got)
			}
		}
	}
}
