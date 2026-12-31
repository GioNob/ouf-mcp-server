package nextstep

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

func TestCSVOutcomeMessages(t *testing.T) {

	few := &analysis.CSVOutcome{Unreadable: 7, Columns: []analysis.CSVUnreadable{{Name: "data", Cells: 5}, {Name: strings.Repeat("è", 90), Cells: 2}}}
	named := " 7 celle illeggibili lasciate vuote (5 in «data», 2 in «" + strings.Repeat("è", 20) + "…" + strings.Repeat("è", 19) + "»)."
	for size, want := range map[int]string{0: named + " Controlla i formati nel file originale.", 200: named + " Controlla i formati nel file originale.", 290: named, 325: " 7 celle illeggibili lasciate vuote."} {
		if msg, _ := compose(messageMax-size, append([]piece{says(rankIntro, "Dati.")}, csvOutcomePieces(few)...)...); msg != "Dati."+want {
			t.Error(size, msg)
		}
	}

	for _, base := range []string{"Dati.", "Dati." + csvLinksAdvice} {
		for want, o := range map[string]*analysis.CSVOutcome{
			base: nil,
			"Dati. 1 cella illeggibile lasciata vuota nella colonna «data». Se si tratta di una data, cerca nel file un formato diverso o un giorno che non esiste, come il 30 febbraio.": {Unreadable: 1, Columns: []analysis.CSVUnreadable{{Name: "data", Cells: 1}}},
			"Dati. 1 cella illeggibile lasciata vuota. Controlla i formati nel file originale.":                                                                                           {Unreadable: 1},
			"Dati. Righe escluse: 2.":               {Excluded: 2},
			"Dati. Righe in quarantena: 8.":         {Held: 8},
			"Dati. Valori dubbi al caricamento: 3.": {Pending: 3},
		} {
			next := apiDone("READ_VERIFIED", base, "SUCCEEDED")
			AddCSVSummary(next, "", analysis.CSVSummary{Outcome: o})
			if next["userMessage"] != want {
				t.Error(next["userMessage"], want)
			}
		}
	}
}

func TestCSVHeldReview(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const practice = "12345678-1234-4234-8234-123456789abc"
	const link = "https://review.invalid/trusted-human/onboarding/?practice=" + practice
	const plain = "Apri la scheda nella THS per decidere."
	outcome := func(rows, entered, held, copies, notRecords, excluded int) string {
		return fmt.Sprintf(`"rowOutcome":{"contract":"ouf.csv-row-outcome.v1","rows":%d,"entered":%d,"held":%d,"identicalCopies":%d,"notRecords":%d,"excluded":%d,"reasons":[],"questionCount":0,"questions":[]}`, rows, entered, held, copies, notRecords, excluded)
	}
	for fields, want := range map[string]string{
		`"heldRows":1,"rowCount":301`: plain + " 1 riga su 301 resta in quarantena. La trovi con il motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":8,"rowCount":301`: plain + " 8 righe su 301 restano in quarantena. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		// The numbers of the card, when the owner sends them.
		`"heldRows":3,"rowCount":96,` + outcome(96, 91, 3, 1, 1, 0):    plain + " 3 righe su 96 restano in quarantena, 91 entrano. Restano fuori anche: 1 copia identica, 1 riga che non è un dato. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":1,"rowCount":2,` + outcome(2, 1, 1, 0, 0, 0):       plain + " 1 riga su 2 resta in quarantena, 1 entra. La trovi con il motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":0,"rowCount":9,` + outcome(9, 2, 0, 2, 2, 3):       plain + " 2 righe su 9 entrano. Restano fuori: 2 copie identiche, 2 righe che non sono dati, 3 righe escluse da una regola. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":2,"rowCount":9,` + outcome(9, 0, 2, 0, 0, 7):       plain + " 2 righe su 9 restano in quarantena, nessuna entra. Restano fuori anche: 7 righe escluse da una regola. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":0,"rowCount":9,` + outcome(9, 9, 0, 0, 0, 0):       plain,
		`"heldRows":8,"rowCount":301,` + outcome(301, 300, 8, 0, 0, 0): plain + " 8 righe su 301 restano in quarantena. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":8,"rowCount":301,"rowOutcome":"PRIVATE"`:           plain + " 8 righe su 301 restano in quarantena. Le trovi raccolte per motivo nella pagina di approvazione. I numeri possono cambiare con le tue risposte nella pagina.\nLink: " + link,
		`"heldRows":0,"rowCount":301`:                                  plain,
		`"heldRows":1`:                                                 plain,
		`"rowCount":301`:                                               plain,
		`"heldRows":-1,"rowCount":301`:                                 plain,
		`"heldRows":1,"rowCount":-1`:                                   plain,
		`"heldRows":2,"rowCount":1`:                                    plain,
		`"heldRows":1.5,"rowCount":301`:                                plain,
		`"heldRows":"PRIVATE","rowCount":301`:                          plain,
		`"heldRows":1,"rowCount":null`:                                 plain,
	} {
		state := analysis.ReadCSVPracticeState([]byte(`{"workflowState":"IN_REVIEW",` + fields + `}`))
		wait := Object{"action": "WAIT_FOR_HUMAN", "userMessage": plain, "human": Object{"reviewUrl": link}}
		got := (Engine{}).CSVPracticeNext(nil, nil, state, wait)
		if got["action"] != "WAIT_FOR_HUMAN" || got["userMessage"] != want {
			t.Error(fields, got)
		}
	}
	for _, url := range []string{"", "https://other.invalid/card", link + strings.Repeat("x", 400)} {
		wait := Object{"action": "WAIT_FOR_HUMAN", "userMessage": plain, "human": Object{"reviewUrl": url}}
		csvHeldReview(wait, analysis.CSVReviewRows{HeldRows: 1, RowCount: 1})
		if msg := wait["userMessage"].(string); strings.Contains(msg, "https") || runes(msg) > 400 || !strings.HasPrefix(msg, plain+" 1 riga su 1") {
			t.Error(msg)
		}
	}
	// The invitation and its link stay whole at every length of the link. The
	// detail leaves first, then the count.
	for size := len(link); size <= 400; size++ {
		url := link + strings.Repeat("x", size-len(link))
		wait := Object{"action": "WAIT_FOR_HUMAN", "human": Object{"reviewUrl": url}}
		setWaitMessage(wait, need(csvMessages["IN_REVIEW"]))
		before := wait["userMessage"].(string)
		csvHeldReview(wait, analysis.CSVReviewRows{HeldRows: 999_999_998, RowCount: 999_999_999})
		msg := wait["userMessage"].(string)
		if runes(msg) > 400 || strings.Count(msg, url) != strings.Count(before, url) || strings.HasPrefix(before, csvMessages["IN_REVIEW"]) && !strings.HasPrefix(msg, csvMessages["IN_REVIEW"]) {
			t.Fatal(size, msg)
		}
		if size <= 150 && !strings.Contains(msg, "nella pagina di approvazione.") || size <= 200 && !strings.Contains(msg, "999999998 righe su 999999999 restano in quarantena") {
			t.Fatal(size, msg)
		}
	}
}

func TestCSVAllHeldStopsAtReview(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const practice = "12345678-1234-4234-8234-123456789abc"
	link := analysis.TableReviewOrigin() + "/trusted-human/onboarding/?practice=" + practice
	for _, url := range []string{link, "", "invalid", "https://other.invalid/card", link + strings.Repeat("x", 400)} {
		r := analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{analysis.CSVAllRowsQuarantined}, ReviewURL: url}
		station, next := (Engine{}).CSVNext("", analysis.CSVPin{PracticeRef: practice}, r, time.Now().Add(time.Hour))
		msg := next["userMessage"].(string)
		if station != "BLOCKED" || next["action"] != "BLOCKED" || next["reasonCode"] != analysis.CSVAllRowsQuarantined || !strings.Contains(msg, "non è stato pubblicato nulla") || !strings.Contains(msg, "correggi il file alla fonte") || strings.Contains(msg, "https") != (url == link) || url == link && msg != "Nessuna riga può entrare, quindi non è stato pubblicato nulla. Guarda il motivo di ogni riga, correggi il file alla fonte e caricalo di nuovo. I motivi sono qui: "+link || runes(msg) > 400 {
			t.Fatal(next)
		}
	}
}

func TestCSVAllHeldRestart(t *testing.T) {
	const practice = "12345678-1234-4234-8234-123456789abc"
	const link = "https://review.invalid/trusted-human/onboarding/?practice=" + practice
	for _, r := range []analysis.CSVRevision{
		{State: analysis.CSVRefused, Reasons: []string{analysis.CSVAllRowsQuarantined}, ReasonsURL: link},
		{State: analysis.CSVExecutionBlocked, ExecutionStop: analysis.CSVAllRowsQuarantined, ReasonsURL: link},
	} {
		raw, err := json.Marshal(r)
		var saved analysis.CSVRevision
		if err != nil || json.Unmarshal(raw, &saved) != nil {
			t.Fatal("checkpoint")
		}
		for _, origin := range []string{"https://review.invalid", "https://other.invalid"} {
			t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
			_, next := (Engine{}).CSVNext("", analysis.CSVPin{PracticeRef: practice}, saved, time.Now().Add(time.Hour))
			if strings.Contains(next["userMessage"].(string), link) != (origin == "https://review.invalid") {
				t.Fatal(next)
			}
		}
	}
}

func TestCSVVisibilityMessage(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id := "12345678-1234-4234-8234-123456789abc"
	link := "https://review.invalid/trusted-human/published-data/?practice=" + id
	for n, want := range []string{"Nessuna colonna è pubblica", "Una colonna è pubblica", "Le colonne pubbliche sono 2"} {
		next := apiDone("READ_VERIFIED", "Lettura completata.", "SUCCEEDED")
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: &n, VisibilityURL: link, ClosedByOther: time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)}})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, want) || !strings.Contains(msg, "Il 25/12 un collega autorizzato") || !strings.HasSuffix(msg, link) || runes(msg) > 400 {
			t.Fatal(msg)
		}
	}
}

// The link and counts survive a prolonged outage.
func TestCSVMissingMessages(t *testing.T) {
	origin := "https://" + strings.Repeat("o", 60) + ".invalid"
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", origin)
	id, zero, two := "12345678-1234-4234-8234-123456789abc", 0, 2
	link := origin + "/trusted-human/published-data/?practice=" + id
	largest := &analysis.CSVOutcome{Excluded: 999_999_999, Unreadable: 999_999_999, Pending: 999_999_999}
	input := Object{"practiceRef": id}
	for _, closed := range []time.Time{{}, time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)} {
		v := analysis.CSVVisibility{PublicColumns: &zero, VisibilityURL: link, ClosedByOther: closed}
		next := (Engine{}).CSVMissingNext(input, analysis.CSVMissing{Step: analysis.CSVMissingReserved, Summary: analysis.CSVSummary{CSVVisibility: v, Outcome: largest}}, nil)
		msg := next["userMessage"].(string)
		if next["reasonCode"] != "CSV_DATA_RESERVED" || !strings.Contains(msg, "Nessuna colonna è pubblica") || strings.Contains(msg, "un collega") == closed.IsZero() || !strings.HasSuffix(msg, link) || runes(msg) > messageMax {
			t.Error(next)
		}
	}
	// Pending doubts on the links stay visible when no column is public.
	t.Run("references", func(t *testing.T) {
		v := analysis.CSVVisibility{PublicColumns: &zero, VisibilityURL: link, RestrictedNames: []string{strings.Repeat("n", 40), strings.Repeat("m", 40)}}
		next := csvReserved(id, analysis.CSVSummary{CSVVisibility: v, Outcome: largest, ReferenceReview: true})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, origin+referenceReviewPath+id) || !strings.Contains(msg, link) || runes(msg) > messageMax {
			t.Error(msg)
		}
	})
	v := analysis.CSVVisibility{PublicColumns: &two, VisibilityURL: link}
	for attempt, action := range map[int]string{0: "POLL", 4: "POLL", 40: "POLL"} {
		poll := call("POLL", CSVGenerationNotVisible, "urban.object.search", input)
		next := (Engine{RetryAttempt: attempt}).CSVMissingNext(input, analysis.CSVMissing{Summary: analysis.CSVSummary{CSVVisibility: v}}, poll)
		msg := next["userMessage"].(string)
		if next["action"] != action || next["reasonCode"] != CSVGenerationNotVisible || strings.Contains(msg, "iprovo da solo") != (action == "POLL") || !strings.Contains(msg, "Le colonne pubbliche sono 2") || !strings.HasSuffix(msg, link) || runes(msg) > messageMax {
			t.Error(attempt, next)
		}
	}
}

// Dates are told in the zone of the installation, never in the clock of the owner.
func TestDisplayZone(t *testing.T) {
	const page = "https://review.invalid/page"
	v := analysis.CSVVisibility{VisibilityURL: page, ClosedByOther: time.Date(2026, 12, 25, 23, 30, 0, 0, time.UTC)}
	r := analysis.CSVRevision{State: "APPROVED", Confirmed: v.ClosedByOther}
	for zone, want := range map[string][2]string{"": {"Il 26/12 ", "alle 00:30 del 26/12."}, "Europe/Rome": {"Il 26/12 ", "alle 00:30 del 26/12."}, "America/New_York": {"Il 25/12 ", "alle 18:30 del 25/12."}} {
		t.Setenv("OUF_DISPLAY_TIME_ZONE", zone)
		if closed, confirmed := csvClosurePiece(v.ClosedByOther).forms[0], csvConfirmed(r); !strings.HasPrefix(closed, want[0]) || !strings.Contains(confirmed, want[1]) || strings.Contains(confirmed, "italiana") {
			t.Error(zone, closed, confirmed)
		}
	}
}

// Only a saved pause of our own window tells the limit and the time.
func TestCSVRequestLimitIsTold(t *testing.T) {
	t.Setenv("OUF_DISPLAY_TIME_ZONE", "Europe/Rome")
	due := time.Date(2026, 12, 26, 14, 3, 20, 0, time.UTC)
	const limit = "La proposta è salvata. Ho raggiunto il numero di richieste consentite per ora: riprendo da solo alle 15:04 del 26/12. Non devi fare nulla."
	held := analysis.CSVRevision{State: analysis.CSVPrepared, Due: due, WindowEnd: due}
	for name, c := range map[string]struct {
		change func(*analysis.CSVRevision)
		now    time.Time
		told   bool
	}{
		"limit":              {func(*analysis.CSVRevision) {}, due.Add(-time.Minute), true},
		"with offers":        {func(r *analysis.CSVRevision) { r.MeaningOffers = &analysis.CSVMeaningOffers{} }, due.Add(-time.Minute), true},
		"after a failure":    {func(r *analysis.CSVRevision) { r.ServiceWait, r.ConsecutiveFailures = true, 2 }, due.Add(-time.Minute), true},
		"another pause":      {func(r *analysis.CSVRevision) { r.WindowEnd = time.Time{} }, due.Add(-time.Minute), false},
		"a later pause":      {func(r *analysis.CSVRevision) { r.Due = due.Add(time.Minute) }, due.Add(-time.Minute), false},
		"already sent":       {func(r *analysis.CSVRevision) { r.State = analysis.CSVUncertain }, due.Add(-time.Minute), false},
		"needs the operator": {func(r *analysis.CSVRevision) { r.Reasons = []string{orchestration.ErrCSVConfiguration.Error()} }, due.Add(-time.Minute), false},
		"over":               {func(*analysis.CSVRevision) {}, due, false},
	} {
		r := held
		c.change(&r)
		e := csvTestEngine(t)
		e.Signer, _ = NewSigner(make([]byte, 32))
		e.Binding, e.Now = []byte("fixture"), func() time.Time { return c.now }
		_, next := e.CSVNext(strings.Repeat("a", 64), analysis.CSVPin{}, r, due.Add(time.Hour))
		if msg, _ := next["userMessage"].(string); (msg == limit) != c.told || next["action"] == "BLOCKED" {
			t.Error(name, next)
		}
	}
}

// Without open data in Onboarding the person gets one certain answer. An
// answer that was not understood, or a full message, claims nothing.
func TestCSVOpenDataNotActive(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	const said = "La pubblicazione su internet non è attiva in questa installazione."
	id, two := "12345678-1234-4234-8234-123456789abc", 2
	link := "https://review.invalid/trusted-human/published-data/?practice=" + id
	loaded := "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere 120 elementi."
	for name, tc := range map[string]struct {
		v       analysis.CSVVisibility
		outcome *analysis.CSVOutcome
		told    bool
		also    string
	}{
		"off":       {analysis.CSVVisibility{PublicColumns: &two, VisibilityURL: link, OpenDataOff: true}, nil, true, ""},
		"held rows": {analysis.CSVVisibility{PublicColumns: &two, VisibilityURL: link, OpenDataOff: true}, &analysis.CSVOutcome{Held: 4}, true, "Righe in quarantena: 4."},
		"old page":  {analysis.CSVVisibility{Link: link, OpenDataOff: true}, nil, true, ""},
		"unknown":   {analysis.CSVVisibility{PublicColumns: &two, VisibilityURL: link}, nil, false, ""},
		"offered":   {analysis.CSVVisibility{VisibilityURL: link, OpenData: &analysis.CSVOpenData{Status: "OFF", ReviewURL: link}}, nil, false, "pubblicarli su internet"},
	} {
		next := apiDone("READ_VERIFIED", loaded, "SUCCEEDED")
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: tc.v, Outcome: tc.outcome})
		msg := next["userMessage"].(string)
		if strings.Contains(msg, said) != tc.told || !strings.Contains(msg, tc.also) || !strings.HasSuffix(msg, link) || runes(msg) > messageMax {
			t.Error(name, runes(msg), msg)
		}
	}
	// A direct read of the practice says the same.
	next := (Engine{}).CSVPracticeNext(Object{}, Object{"onboardingVersionId": id}, analysis.CSVPracticeState{Published: true, Link: link, Visibility: analysis.CSVVisibility{VisibilityURL: link, OpenDataOff: true}}, nil)
	if msg := next["userMessage"].(string); !strings.Contains(msg, said) || !strings.HasSuffix(msg, link) {
		t.Error(msg)
	}
}

// The receipt of the data warns not to load the corrected file again. The rows
// still fit next to it: they win over the invitation and the open data.
func TestCSVRowsWinWhenTheMessageIsFull(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id, five := "12345678-1234-4234-8234-123456789abc", 5
	link := "https://review.invalid/trusted-human/published-data/?practice=" + id
	next := apiDone("READ_VERIFIED", "Con le tue autorizzazioni puoi leggere 81 oggetti; 4 righe sono in attesa di correzione. Non ricaricare il file corretto: i dati comparirebbero due volte.", "SUCCEEDED")
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: &five, VisibilityURL: link, OpenDataOff: true}, Outcome: &analysis.CSVOutcome{Entered: 81, Held: 4, Copies: 1}})
	msg := next["userMessage"].(string)
	if !strings.Contains(msg, "1 copia identica di una riga caricata") || !strings.HasSuffix(msg, link) || runes(msg) > messageMax {
		t.Fatal(runes(msg), msg)
	}
}

// The numbers of the owner tell where every row went. The older counts keep
// the older words, with no explanation of ours.
func TestCSVRowsAreTold(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review-with-a-long-name.invalid:59443")
	id, five := "12345678-1234-4234-8234-123456789abc", 5
	link := "https://review-with-a-long-name.invalid:59443/trusted-human/published-data/?practice=" + id
	for want, o := range map[string]analysis.CSVOutcome{
		"Righe del file: 81 caricate, 4 ferme, 1 copia identica di una riga caricata.": {Entered: 81, Held: 4, Copies: 1},
		"Righe del file: 1 caricata, 1 ferma, 2 copie identiche di righe caricate.":    {Entered: 1, Held: 1, Copies: 2},
		"Righe del file: 9 caricate, 1 che non è un dato, 3 escluse da una regola.":    {Entered: 9, NotRecords: 1, Excluded: 3},
		"Righe in quarantena: 4. Altre righe non caricate: 1.":                         {Held: 4, Excluded: 1},
	} {
		next := apiDone("READ_VERIFIED", "I dati appena caricati sono consultabili. Con le tue autorizzazioni puoi leggere 81 elementi.", "SUCCEEDED")
		AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: &five, VisibilityURL: link, OpenDataOff: true}, Outcome: &o})
		msg := next["userMessage"].(string)
		if !strings.Contains(msg, want) || !strings.Contains(msg, "non è attiva in questa installazione") || !strings.HasSuffix(msg, link) || runes(msg) > messageMax {
			t.Error(runes(msg), msg)
		}
	}
}

func TestCSVActiveRowsAndBoundLink(t *testing.T) {
	t.Setenv("MCP_TABLE_REVIEW_ORIGIN", "https://review.invalid")
	id, five := "12345678-1234-4234-8234-123456789abc", 5
	link := "https://review.invalid/trusted-human/published-data/?practice=" + id
	next := apiDone("READ_VERIFIED", "Con le tue autorizzazioni puoi leggere 81 oggetti; 4 righe sono in attesa di correzione. Non ricaricare il file corretto: i dati comparirebbero due volte.", "SUCCEEDED")
	AddCSVSummary(next, id, analysis.CSVSummary{CSVVisibility: analysis.CSVVisibility{PublicColumns: &five, VisibilityURL: link, OpenData: &analysis.CSVOpenData{Status: "ACTIVE", URL: "https://open.invalid/data", Rows: 81, ReviewURL: link}}, Outcome: &analysis.CSVOutcome{Entered: 81, Held: 4, Copies: 1}})
	msg := next["userMessage"].(string)
	if !strings.Contains(msg, "https://open.invalid/data") || !strings.HasSuffix(msg, link) || runes(msg) > 400 {
		t.Error(msg)
	}
	for _, bad := range []string{link, "https://review.invalid/trusted-human/onboarding/?practice=12345678-1234-4234-8234-123456789abd"} {
		_, n := (Engine{}).CSVNext("", analysis.CSVPin{PracticeRef: id}, analysis.CSVRevision{State: analysis.CSVRefused, Reasons: []string{analysis.CSVAllRowsQuarantined}, ReasonsURL: bad}, time.Now().Add(time.Hour))
		if strings.Contains(n["userMessage"].(string), bad) {
			t.Error(n)
		}
	}
}
