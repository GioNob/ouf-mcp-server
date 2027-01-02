package nextstep

import (
	"fmt"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

// csvNumbered closes the account of a list without a code. The numbers belong
// to OUF: no message names one.
const csvNumbered = "L’elenco non ha un codice, le righe le numera ouf."

// csvCanNumber tells the person about the third answer to a question on the key.
const csvCanNumber = "Se nessuna è un codice della fonte, ouf può numerare le righe."

// csvKeyRule adds the list without a code to the rule, when it is allowed.
func csvKeyRule() string {
	if manifest.CSVRowNumberEnabled() {
		return CSVKeyRule + " Se nessuna è un codice, usa rowNumbers."
	}
	return CSVKeyRule
}

// withRowNumbers offers the numbers next to the columns, so that the person who
// says that none is a code has already answered.
func withRowNumbers(options []Object, id string, revision int64, code string) []Object {
	if !manifest.CSVRowNumberEnabled() {
		return options
	}
	return append(options, csvNumberOption(id, revision, code, "Se la persona dice che nessuna colonna è un codice della fonte, aggiungi il csvPlan precedente con rowNumbers true al posto di key, anche nei gruppi."))
}

func csvNumberOption(id string, revision int64, code, label string) Object {
	cmd := analysis.CSVCommand{AnalysisID: id, ExpectedRevision: revision}
	args := Object{"analysisId": id, "expectedRevision": revision, "rowAction": "PROPOSE", "commandKey": cmd.NoCodeConfirmation()}
	return Object{"action": "WAIT_FOR_HUMAN", "tool": "source.analysis.decide", "arguments": args, "reasonCode": code, "userMessage": label}
}

// csvNoCode is the only question about a list without a code.
func (e Engine) csvNoCode(cmd analysis.CSVCommand, code string, q *analysis.CSVKeyQuestion) Object {
	const tool = "source.analysis.decide"
	args := Object{"analysisId": cmd.AnalysisID, "expectedRevision": cmd.ExpectedRevision, "rowAction": "PROPOSE"}
	msg := "Non trovo una colonna con un codice assegnato dalla fonte. "
	label := "Se la persona indica una colonna, riproponi il csvPlan precedente con quella in key al posto di rowNumbers. Le righe con il codice mancante o ripetuto restano in quarantena."
	if q.Other == "" {
		if q.Decision == "UNKNOWN" {
			msg = "La chiave è da confermare. "
		}
		msg += "L’elenco ne ha uno? Se non c’è, ouf numera le righe."
		args["commandKey"] = e.CommandKey(tool, args, nil, nil)
	} else {
		name := csvColumnNames([]string{q.Other}, 1)
		if q.Decision == "COMPLETE_UNIQUE" {
			msg = name + " è completa e univoca."
		} else if q.OtherDistinct == q.Rows {
			msg += fmt.Sprintf("La più vicina è %s: ha un valore diverso in ogni riga, ma può essere un caso.", name)
		} else {
			msg += fmt.Sprintf("La più vicina è %s: %d valori diversi su %d righe.", name, q.OtherDistinct, q.Rows)
		}
		msg += " È un codice della fonte, o l’elenco non ne ha uno? Se non c’è, ouf numera le righe."
		args["commandKey"] = cmd.KeyConfirmation([]string{q.Other})
		label = "Se la persona dice che " + name + " è il codice, riproponi il csvPlan precedente con questa sola colonna in key al posto di rowNumbers. Le righe con il codice mancante o ripetuto restano in quarantena."
	}
	return draftDecision(code, msg, []Object{
		{"action": "WAIT_FOR_HUMAN", "tool": tool, "arguments": args, "reasonCode": code, "userMessage": label},
		csvNumberOption(cmd.AnalysisID, cmd.ExpectedRevision, code, "Se la persona dice che non c’è un codice, aggiungi il csvPlan precedente invariato, con rowNumbers true."),
	})
}
